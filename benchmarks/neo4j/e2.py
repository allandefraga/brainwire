"""E2: what a permission costs. `run.py e2 --engine ... --scale tiny|S|N --out receipt.json`, then `run.py compare` and `report.py`.

For the same queries, with the same answers required:
  a  Brainwire, a restricted reader on the full graph (the engine enforces the permission)
  b  Brainwire, an unrestricted reader on a graph physically reduced to what that reader may see (the lower bound; made by the
     generator, which leaves out the hidden nodes and every relationship that touches one)
  c  an unrestricted reader on the full graph (reference; the answer differs, so it is not compared)
  d  Neo4j Community on the full graph, with the best hand-written predicate of P1 (three forms are tried, all are kept)
Visible share 100, 50, 10, 1 and 0.1 percent with one principal; then 1, 50 and 500 principals at 10 percent. The extra principals match
no node, so the share stays exact and only the cost of holding them is measured. Every repetition is kept in the receipt.
Full-text and vector search exist on Brainwire only: they are measured as a, b and c and never compared with Neo4j.
"""
from __future__ import annotations

import hashlib
import json
import platform
import random
import statistics
import subprocess
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import dataset

COMMON = ("point", "hop1", "hop2", "hop3", "hub_in", "topk", "group", "count_nodes")
BRAINWIRE_ONLY = {
    "fulltext": "CALL db.index.fulltext.queryNodes('fulltext_Doc', $w, {limit: 10}) YIELD node, score "
                "RETURN node.entity_id AS id, score ORDER BY score DESC, id LIMIT 10",
    "vector": "CALL db.index.vector.queryNodes('doc_emb', 10, $v) YIELD node, score "
              "RETURN node.entity_id AS id, score ORDER BY score DESC, id LIMIT 10",
}
SHARE_ORDER = ("s100", "s50", "s10", "s1", "s01")
SWEEP_SHARE, SWEEP_K = "s10", (50, 500)
QUERY_TIMEOUT = 120


def principals(share: str, k: int) -> list:
    return [share] + [f"z{i:04d}" for i in range(k - 1)]


def make_params(man: dict, seed: int, reads: int, heavy_reps: int) -> dict:
    """Same parameters for every variant. Start nodes are persons every reader sees (rank below the smallest share)."""
    n = man["label_counts_full"]["Person"]
    ranks = dataset.Ranks(n)
    top = dataset.visible_count(n, 1)
    seen = [i for i in range(n) if ranks(i) < top]
    r = random.Random(f"{seed}:e2")
    starts = r.sample(seen, min(reads, len(seen)))
    hubs = list(range(ranks.h))
    P = lambda i: {"k": dataset.key("Person", i)}
    return {"point": [P(i) for i in starts], "hop1": [P(i) for i in starts], "hop2": [P(i) for i in starts], "hop3": [P(i) for i in starts],
            "hub_in": [P(hubs[j % len(hubs)]) for j in range(reads)], "topk": [{"lo": r.randrange(10_000)} for _ in range(reads)],
            "group": [{}] * heavy_reps, "count_nodes": [{}] * heavy_reps,
            "fulltext": [{"w": dataset.WORDS[r.randrange(len(dataset.WORDS))]} for _ in range(heavy_reps)],
            "vector": [{"v": [round(r.gauss(0, 1), 4) for _ in range(dataset.EMB_DIM)]} for _ in range(heavy_reps)]}


def measure(R, conn, text: str, plist: list, reps: int, meta=None, extra=None, ranked: bool = False) -> dict:
    """Every repetition of every parameter, in ms, and one digest per parameter. The first pass is a warm-up and is dropped.
    An error is recorded, not raised: the caller decides whether it is a failure."""
    lat, dig, scores = [], [], []
    try:
        with conn.session() as s:
            for rep in range(reps + 1):
                for i, pr in enumerate(plist):
                    ms, rows = R.timed(lambda: conn.read_tx(s, text, {**pr, **(extra or {})}, metadata=meta, timeout=QUERY_TIMEOUT))
                    # ranked: the ids strictly above the last score (the rows tied with the last one are cut at an arbitrary point, and
                    # which of them come first depends on the engine's internal order, which differs between two graphs)
                    d = R.digest([r[:1] for r in rows if len(rows) < 10 or r[1] > rows[-1][1]] if ranked else rows)
                    sd = R.digest(rows) if ranked else None
                    if rep == 0:
                        dig.append(d)
                        scores.append(sd)
                    else:
                        lat.append(ms)
                        if dig[i] != d or scores[i] != sd:
                            return {"error": f"answer {i} changed between repetitions", "ms": lat, "digest": dig}
    except Exception as e:
        return {"error": f"{type(e).__name__}: {str(e)[:200]}", "ms": lat, "digest": dig}
    return {"ms": lat, "digest": dig, **({"score_digest": scores} if ranked else {})}


def p50(cell: dict):
    return statistics.median(cell["ms"]) if cell.get("ms") and "error" not in cell else None


class Cells:
    """raw["E2"]: cell name -> query -> {ms, digest, error?}; plus the flat metrics (median of each cell)."""

    def __init__(self, metrics, errors):
        self.raw, self.m, self.errors = {}, metrics, errors

    def put(self, cell: str, q: str, res: dict, strict: bool):
        self.raw.setdefault(cell, {})[q] = res
        if "error" in res and strict:
            self.errors.append(f"{cell} {q}: {res['error']}")

    def metric(self, name: str, v):
        if v is not None:
            self.m[name] = round(v, 4)


def run_queries(R, conn, qs: dict, params: dict, reps: int, meta=None, extra=None, names=COMMON, cell=None, cells=None, strict=True):
    for q in names:
        cells.put(cell, q, measure(R, conn, qs[q], params[q], reps, meta, extra, ranked=q in BRAINWIRE_ONLY), strict)


def start_bw(R, eng, man, data_dir):
    conn, l1 = R.l1_brainwire(eng, man, data_dir)
    conn.run("CREATE FULLTEXT INDEX fulltext_Doc IF NOT EXISTS FOR (n:Doc) ON EACH [n.name]")
    conn.run("CREATE VECTOR INDEX doc_emb IF NOT EXISTS FOR (n:Doc) ON (n.emb) OPTIONS {indexConfig: {`vector.dimensions`: %d, `vector.similarity_function`: 'cosine'}}" % dataset.EMB_DIM)
    deadline = time.monotonic() + 3600
    while time.monotonic() < deadline:
        pending = conn.run("SHOW INDEXES YIELD name, state, populationPercent WHERE populationPercent < 100 RETURN name, state")
        if not pending:
            break
        time.sleep(1)
    else:
        raise RuntimeError(f"indexes not ready: {pending}")
    R.verify_counts(conn, man)
    for q in R.WARM:
        conn.run(q)
    return conn, l1


def do_e2(R, args) -> int:
    state = R.power_state()
    if not (state["on_ac"] and not state["low_power_mode"]) and not args.allow_battery:
        print(f"refusing to run: on_ac={state['on_ac']} low_power_mode={state['low_power_mode']} (--allow-battery overrides)", file=sys.stderr)
        return 2
    R.pin_docker(args.context)
    free = int(subprocess.run(["/bin/df", "-g", "/"], capture_output=True, text=True).stdout.splitlines()[1].split()[3])
    if free < args.min_free_gb:
        print(f"refusing to run: {free} GB free, need {args.min_free_gb}", file=sys.stderr)
        return 2
    nodes = R.SCALES.get(args.scale) or int(args.scale)
    base = Path(args.data_dir)
    stem = f"n{nodes}-seed{args.seed}-shares"
    dirs = {"full": base / stem, **{s: base / f"{stem}-keep{dataset.SHARES[s]}" for s in SHARE_ORDER[1:]}}
    for v, d in dirs.items():
        if not (d / "manifest.json").exists():
            print(f"generating {v} data set in {d}", flush=True)
            dataset.write_dataset(d, nodes, args.seed, acl="shares", keep=None if v == "full" else dataset.SHARES[v])
    mans = {v: json.loads((d / "manifest.json").read_text()) for v, d in dirs.items()}
    man = {**mans["full"], "label_counts_full": mans["full"]["label_counts"]}
    reads, reps, heavy = (args.reads or (8 if args.quick else 20)), (args.passes or (2 if args.quick else 5)), (args.heavy_reps or (2 if args.quick else 5))
    params = make_params(man, args.seed, reads, heavy)
    images = {"brainwire": R.A.resolve_image(args.brainwire_image), "neo4j": R.A.resolve_image(args.neo4j_image)}
    run_id = uuid.uuid4().hex[:10]
    eng = R.Engine(args, run_id, images)
    docker_info = json.loads(R.A.docker("info", "--format", "{{json .}}"))
    report = {"schema_version": 1, "run_id": run_id, "engine": args.engine, "experiment": "E2", "started_at_utc": datetime.now(timezone.utc).isoformat(),
              "machine_state_at_start": state, "status": "running", "args": {k: str(v) for k, v in vars(args).items()},
              "runner_sha256": {f: hashlib.sha256((R.HERE / f).read_bytes()).hexdigest() for f in ("run.py", "dataset.py", "e2.py")},
              "host": {"platform": platform.platform(), "machine": platform.machine(), "python": platform.python_version()},
              "docker": {k: docker_info[k] for k in ("ServerVersion", "OperatingSystem", "Architecture", "NCPU", "MemTotal")},
              "image": images[args.engine], "client_driver": __import__("importlib.metadata").metadata.version("neo4j"),
              "dataset": {k: man[k] for k in ("nodes", "seed", "label_counts", "rel_counts", "degree", "generator_sha256", "acl")} | {
                  "shard_sha256": hashlib.sha256(json.dumps(man["sha256"], sort_keys=True).encode()).hexdigest()},
              "limits": {"cpus": args.cpus, "memory_mib": args.memory_mib}, "metrics": {}, "digests": {}, "errors": [], "raw": {
                  "R1_params_sha256": hashlib.sha256(json.dumps(params, sort_keys=True).encode()).hexdigest(),
                  "reduced_graphs": {v: {"label_counts": m["label_counts"], "rel_counts": m["rel_counts"]} for v, m in mans.items()}}}
    m, dg, errors = report["metrics"], report["digests"], report["errors"]
    cells = Cells(m, errors)
    # An unrestricted query is sent as a person writes it: an always-true condition would hide the stored total and the ordered index read.
    plain = {q: t.replace(" AND true", "").replace(" WHERE true", "") for q, t in R.p1_queries(lambda v: "true").items()}
    assert not any(" true" in t for t in plain.values()), plain
    plain_all = {**plain, **BRAINWIRE_ONLY}
    conn = None
    try:
        R.A.docker("volume", "create", *eng.label, eng.volume)
        R.A.inspect_owned("volume", eng.volume, run_id)
        if args.engine == "neo4j":
            l1 = R.l1_neo4j(eng, man, dirs["full"])
            R.neo4j_memory(eng)
            conn = eng.start()
            l1["index_seconds"] = R.neo4j_indexes(conn)
            report["raw"]["L1"] = {"full": {k: v for k, v in l1.items() if k != "tool_reported"}}
            R.verify_counts(conn, mans["full"])
            for q in R.WARM:
                conn.run(q)
            run_queries(R, conn, plain, params, reps, cell="c", cells=cells)
            for share in SHARE_ORDER:
                for k in (1, *(SWEEP_K if share == SWEEP_SHARE else ())):
                    pl = principals(share, k)
                    forms = {}
                    for form, f in R.NEO4J_FORMS.items():
                        if form == "or_chain" and k > 50:
                            continue
                        extra = {"p": pl} if form != "or_chain" else {f"p{i}": x for i, x in enumerate(pl)}
                        qs = R.p1_queries(lambda v, f=f, k=k: f(v, k))
                        for q in COMMON:
                            cells.put(f"d|{share}|k{k}|{form}", q, measure(R, conn, qs[q], params[q], reps, None, extra), False)
                        forms[form] = cells.raw[f"d|{share}|k{k}|{form}"]
                    for q in COMMON:  # a form that times out or fails is recorded; the rest must agree, and the best median is kept
                        ok = {fm: c[q]["digest"] for fm, c in forms.items() if "error" not in c[q]}
                        if not ok:
                            errors.append(f"d {share} k{k} {q}: every form of the predicate failed: {[c[q]['error'] for c in forms.values()][:1]}")
                        if len({json.dumps(v) for v in ok.values()}) > 1:
                            errors.append(f"d {share} k{k} {q}: the forms of the predicate give different answers")
                        best = min(ok, key=lambda fm: p50(forms[fm][q]), default=None)
                        if best:
                            tag = f"E2.{share}.{q}" if k == 1 else f"E2.k{k}.{q}"
                            cells.metric(f"{tag}.d_p50_ms", p50(forms[best][q]))
                            report["raw"].setdefault("d_best_form", {})[f"{share}.k{k}.{q}"] = best
                            for i, d in enumerate(forms[best][q]["digest"]):
                                dg[f"E2.{share}.k{k}.{q}.{i}"] = d
            for q in COMMON:
                cells.metric(f"E2.s100.{q}.c_p50_ms", p50(cells.raw["c"][q]))
        else:
            variants = ["full", *SHARE_ORDER[1:]]
            for v in variants:
                e = R.Engine(args, run_id, images)
                e.name, e.volume = f"{eng.name}-{v}", f"{eng.name}-{v}-data"
                R.A.docker("volume", "create", *e.label, e.volume)
                try:
                    t0 = time.perf_counter()
                    conn, l1 = start_bw(R, e, mans[v], dirs[v])
                    report["raw"].setdefault("L1", {})[v] = {k: val for k, val in l1.items() if k in ("load_seconds", "peak_cgroup_mib", "peak_anon_mib")}
                    print(f"[brainwire] {v} loaded in {time.perf_counter() - t0:.0f}s", flush=True)
                    if v == "full":
                        run_queries(R, conn, plain_all, params, reps, cell="c", cells=cells, names=(*COMMON, *BRAINWIRE_ONLY), strict=False)
                        for share in SHARE_ORDER:
                            for k in (1, *(SWEEP_K if share == SWEEP_SHARE else ())):
                                meta = {"brainwire_visibility": {"principals": principals(share, k)}}
                                run_queries(R, conn, plain_all, params, reps, meta=meta, cell=f"a|{share}|k{k}", cells=cells,
                                            names=(*COMMON, *BRAINWIRE_ONLY), strict=False)
                    else:
                        run_queries(R, conn, plain_all, params, reps, cell=f"b|{v}", cells=cells, names=(*COMMON, *BRAINWIRE_ONLY), strict=False)
                    conn.close()
                    conn = None
                finally:
                    if conn:
                        conn.close()
                        conn = None
                    R.A.cleanup_owned((e.name, e.name + "-init"), e.volume, run_id)
            raw = cells.raw
            for q in (*COMMON, *BRAINWIRE_ONLY):
                for share in SHARE_ORDER:
                    ref = raw["c"][q] if share == "s100" else raw[f"b|{share}"][q]
                    for k in (1, *(SWEEP_K if share == SWEEP_SHARE else ())):
                        a = raw[f"a|{share}|k{k}"][q]
                        tag = f"E2.{share}.{q}" if k == 1 else f"E2.k{k}.{q}"
                        if q in COMMON or ("error" not in a and "error" not in ref):
                            if "error" in a or "error" in ref:
                                errors.append(f"{q} {share} k{k}: a={a.get('error')} b={ref.get('error')}")
                            elif a.get("score_digest") != ref.get("score_digest"):
                                bad = [i for i, (x, y) in enumerate(zip(a["score_digest"], ref["score_digest"])) if x != y]
                                report["raw"].setdefault("findings", {})[f"{q}.{share}.k{k}"] = f"scores differ for {len(bad)} of {len(a['digest'])} parameters"
                            if "error" not in a and "error" not in ref and a["digest"] != ref["digest"]:
                                bad = next(i for i, (x, y) in enumerate(zip(a["digest"], ref["digest"])) if x != y)
                                errors.append(f"{q} {share} k{k}: answer {bad} of the restricted reader (a) differs from the reduced graph (b)")
                        elif "error" in a or "error" in ref:
                            report["raw"].setdefault("unsupported", {})[f"{q}.{share}.k{k}"] = a.get("error") or ref.get("error")
                        cells.metric(f"{tag}.a_p50_ms", p50(a))
                        if k == 1:
                            cells.metric(f"{tag}.b_p50_ms", p50(ref))
                            cells.metric(f"{tag}.ab_x", p50(a) / p50(ref) if p50(a) and p50(ref) else None)
                        else:
                            cells.metric(f"{tag}.ab_x", p50(a) / p50(ref) if p50(a) and p50(ref) else None)
                        if q in COMMON and k >= 1 and "error" not in a:
                            for i, d in enumerate(a["digest"]):
                                dg[f"E2.{share}.k{k}.{q}.{i}"] = d
                cells.metric(f"E2.s100.{q}.c_p50_ms", p50(raw["c"][q]))
        report["raw"]["E2"] = cells.raw
        report["status"] = "failed" if errors else "passed"
    except BaseException as e:
        report["status"] = "failed"
        report["failure"] = {"type": type(e).__name__, "message": str(e)[:4000]}
        raise
    finally:
        report["finished_at_utc"] = datetime.now(timezone.utc).isoformat()
        report["machine_state_at_end"] = R.power_state()
        report["raw"].setdefault("E2", cells.raw)
        Path(args.out).write_text(json.dumps(report, indent=1, sort_keys=True, default=str) + "\n")
        if conn:
            conn.close()
        errs = R.A.cleanup_owned((eng.name, eng.name + "-import", eng.name + "-init", eng.name + "-memrec"), eng.volume, run_id)
        if errs:
            print(f"cleanup problems: {errs}", file=sys.stderr)
    print(args.out, report["status"], errors[:10], flush=True)
    return 1 if errors else 0
