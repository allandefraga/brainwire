#!/usr/bin/env python3
"""Receipts of many runs -> ONE JSON, a Markdown table and SVG charts. Every cell is listed, the ones Neo4j wins included.

    report.py --in DIR_WITH_RECEIPTS --out DIR

Per metric and engine: median, interquartile range, and a bootstrap 95% interval of the ratio of medians
(Brainwire / Neo4j; the runs of each engine are resampled independently, 10,000 resamples, fixed seed).
"""
from __future__ import annotations

import argparse
import json
import random
import statistics
from html import escape
from pathlib import Path

import snb

LOWER_SUFFIXES = ("_ms", "_seconds", "_mib", "_x", "retries", "lost_updates", "lost_acknowledged_writes", "mismatches", "errors")
HIGHER_SUFFIXES = ("_per_s", "acknowledged_writes")
GROUPS = ("L1", "L2", "R1", "R2", "P1", "W1", "X1", "D1", "E2")
TITLES = {"L1": "L1 bulk load", "L2": "L2 online load in batches", "R1": "R1 reads (single client)", "R2": "R2 concurrent mix",
          "P1": "P1 permissions", "W1": "W1 writes", "X1": "X1 reads during writes", "D1": "D1 SIGKILL under write load", "E2": "E2 the price of a permission (every metric)", "other": "Other"}


def direction(name: str) -> str:
    """'lower' or 'higher' is better."""
    if name.endswith(HIGHER_SUFFIXES):
        return "higher"
    return "lower"


def quartiles(values: list) -> tuple:
    if len(values) < 2:
        return (values[0],) * 3 if values else (None,) * 3
    q = statistics.quantiles(values, n=4, method="inclusive")
    return q[0], q[1], q[2]


def bootstrap_ratio(num: list, den: list, resamples: int = 10_000, seed: int = 0):
    """95% interval of median(num)/median(den); None when either side has fewer than 3 runs or a zero denominator."""
    if len(num) < 3 or len(den) < 3:
        return None
    rng, ratios = random.Random(seed), []
    for _ in range(resamples):
        d = statistics.median(rng.choices(den, k=len(den)))
        if d:
            ratios.append(statistics.median(rng.choices(num, k=len(num))) / d)
    if len(ratios) < resamples * 0.9:
        return None
    ratios.sort()
    return ratios[int(0.025 * len(ratios))], ratios[int(0.975 * len(ratios)) - 1]


def verdict(name: str, ratio, ci) -> str:
    if ratio is None or ci is None:
        return "n/a (needs 3 or more runs per engine)"
    low_better = direction(name) == "lower"
    if ci[1] < 1:
        return "Brainwire" if low_better else "Neo4j"
    if ci[0] > 1:
        return "Neo4j" if low_better else "Brainwire"
    return "no clear difference"


def summarize(receipts: list) -> dict:
    by_engine = {"brainwire": [], "neo4j": []}
    for r in receipts:
        by_engine[r["engine"]].append(r)
    names = sorted({k for rs in by_engine.values() for r in rs for k in r["metrics"]})
    cells = []
    for name in names:
        vals = {e: [r["metrics"][name] for r in rs if name in r["metrics"]] for e, rs in by_engine.items()}
        cell = {"metric": name, "group": name.split(".")[0] if name.split(".")[0] in GROUPS else "other", "direction": direction(name)}
        for e, v in vals.items():
            q1, med, q3 = quartiles(v)
            cell[e] = {"n": len(v), "median": med, "q1": q1, "q3": q3, "values": v}
        b, n = vals["brainwire"], vals["neo4j"]
        ratio = statistics.median(b) / statistics.median(n) if b and n and statistics.median(n) else None
        ci = bootstrap_ratio(b, n)
        cell.update({"ratio_brainwire_over_neo4j": ratio, "ratio_ci95": ci, "better": verdict(name, ratio, ci)})
        cells.append(cell)
    return {"cells": cells}


def fmt(x) -> str:
    return "-" if x is None else (f"{x:,.0f}" if abs(x) >= 1000 else f"{x:.4g}")


def markdown(rep: dict, meta: dict) -> str:
    out = ["# Brainwire vs Neo4j Community: results", "",
           f"Runs per engine: Brainwire {meta['runs']['brainwire']}, Neo4j {meta['runs']['neo4j']}. "
           f"Order of runs: {' '.join(meta['order'])}.", ""]
    if min(meta["runs"].values()) < 5:
        out += ["> **Fewer than 5 runs per engine: this is a pilot. Do not quote these numbers.**", ""]
    if meta.get("snb"):
        out += [snb.NOTICE_MD, ""]
    out += [f"Images: {meta['images']}.", "", "Ratio = Brainwire / Neo4j (median of runs). The interval is a bootstrap 95% "
            "interval of that ratio. Lower is better for times, memory, disk and overhead; higher for throughput. "
            "Every metric is listed, including those Neo4j wins.", ""]
    if meta["excluded"]:
        out += [f"Receipts not used (failed or answers differed): {', '.join(meta['excluded'])}", ""]
    for g in (*GROUPS, "other"):
        rows = [c for c in rep["cells"] if c["group"] == g]
        if not rows:
            continue
        out += [f"## {TITLES[g]}", "", "| Metric | Better | Brainwire median (IQR) | Neo4j median (IQR) | Ratio (95% interval) | Verdict |", "|---|---|---:|---:|---:|---|"]
        for c in rows:
            ci = c["ratio_ci95"]
            ratio = "-" if c["ratio_brainwire_over_neo4j"] is None else f"{c['ratio_brainwire_over_neo4j']:.3g}" + (f" ({ci[0]:.3g} to {ci[1]:.3g})" if ci else "")
            e = lambda s: f"{fmt(s['median'])} ({fmt(s['q1'])} to {fmt(s['q3'])})" if s["n"] else "-"
            out.append(f"| {c['metric']} | {c['direction']} | {e(c['brainwire'])} | {e(c['neo4j'])} | {ratio} | {c['better']} |")
        out.append("")
    out += [f"These are measurements of two systems on one machine with {'data and queries derived from LDBC SNB Interactive v1' if meta.get('snb') else 'synthetic data'}. See the README for what they do not show.", ""]
    return "\n".join(out)


CSS = """<style>
.bg{fill:#fff}.t{fill:#1f2328;font:12px -apple-system,Segoe UI,sans-serif}.m{fill:#59636e;font:11px -apple-system,Segoe UI,sans-serif}
.g{stroke:#d1d9e0}.one{stroke:#59636e;stroke-dasharray:4 3}.w{stroke:#59636e}.bw{fill:#0b6e69}.nj{fill:#b35900}.eq{fill:none;stroke:#59636e;stroke-width:1.5}
@media (prefers-color-scheme:dark){.bg{fill:#0d1117}.t{fill:#e6edf3}.m{fill:#9198a1}.g{stroke:#30363d}.one,.w{stroke:#9198a1}.bw{fill:#3dd6c8}.nj{fill:#ffa657}.eq{stroke:#9198a1}}
</style>"""


def chart(group: str, cells: list) -> str:
    """Ratio Brainwire/Neo4j on a log axis, one row per metric, interval as a whisker. Shape and colour both say who is ahead."""
    import math
    cells = [c for c in cells if c["ratio_brainwire_over_neo4j"]]
    lo, hi, left, width, row = math.log10(0.1), math.log10(10), 330, 760, 20
    x = lambda v: left + (width - left - 20) * (math.log10(min(max(v, 0.1), 10)) - lo) / (hi - lo)
    h = 74 + row * len(cells)
    s = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {width} {h}" width="{width}" role="img" aria-label="{escape(TITLES[group])}: ratio Brainwire over Neo4j">', CSS,
         f'<rect class="bg" width="{width}" height="{h}"/>', f'<text class="t" x="12" y="20">{escape(TITLES[group])}: Brainwire / Neo4j (log scale)</text>']
    for tick in (0.1, 0.2, 0.5, 1, 2, 5, 10):
        s.append(f'<line class="{"one" if tick == 1 else "g"}" x1="{x(tick):.1f}" x2="{x(tick):.1f}" y1="30" y2="{h - 36}"/>')
        s.append(f'<text class="m" x="{x(tick):.1f}" y="{h - 22}" text-anchor="middle">{tick:g}</text>')
    for i, c in enumerate(cells):
        y = 42 + i * row
        r, ci = c["ratio_brainwire_over_neo4j"], c["ratio_ci95"]
        s.append(f'<text class="t" x="12" y="{y + 4}">{escape(c["metric"][len(group) + 1:] or c["metric"])} ({c["direction"]} better)</text>')
        if ci:
            s.append(f'<line class="w" x1="{x(ci[0]):.1f}" x2="{x(ci[1]):.1f}" y1="{y}" y2="{y}"/>')
        cx = x(r)
        if c["better"] == "Brainwire":
            s.append(f'<circle class="bw" cx="{cx:.1f}" cy="{y}" r="5"/>')
        elif c["better"] == "Neo4j":
            s.append(f'<path class="nj" d="M{cx:.1f} {y - 6} l6 6 l-6 6 l-6 -6z"/>')
        else:
            s.append(f'<circle class="eq" cx="{cx:.1f}" cy="{y}" r="5"/>')
    s.append(f'<text class="m" x="12" y="{h - 6}">filled circle: Brainwire clearly ahead; diamond: Neo4j clearly ahead; open circle: no clear difference</text>')
    s.append("</svg>")
    return "\n".join(s)


E2_SHARES = (("s01", "0.1%", .1), ("s1", "1%", 1), ("s10", "10%", 10), ("s50", "50%", 50), ("s100", "100%", 100))
E2_QUERIES = ("point", "hop1", "hop2", "hop3", "hub_in", "topk", "group", "count_nodes", "fulltext", "vector")


def e2_value(rep: dict, name: str, engine: str):
    c = next((c for c in rep["cells"] if c["metric"] == name), None)
    return c[engine]["median"] if c and c[engine]["n"] else None


def e2_markdown(rep: dict) -> str:
    """Tables of E2: ratio of the restricted reader (a) to the physically reduced graph (b), and of Neo4j's predicate (d) to b."""
    v = lambda n, e: e2_value(rep, n, e)
    ratio = lambda x, y: "-" if not x or not y else f"{x / y:.3g}"
    out = ["## E2 the price of a permission", "",
           "a = Brainwire restricted reader on the full graph; b = Brainwire unrestricted reader on the graph reduced to what that reader sees (lower bound); "
           "c = unrestricted reader on the full graph; d = Neo4j Community with the best hand-written predicate. Median latency over every repetition; "
           "each cell is the ratio of two medians. Full-text and vector search exist on Brainwire only.", ""]
    for title, num, den, eng in (("Ratio a / b (restricted reader over the reduced graph; 1 means the permission is free)", "a", "b", ("brainwire", "brainwire")),
                                 ("Ratio d / b (Neo4j with a predicate over Brainwire on the reduced graph)", "d", "b", ("neo4j", "brainwire")),
                                 ("Ratio a / c (restricted reader over the unrestricted reader of the full graph)", "a", "c", ("brainwire", "brainwire"))):
        out += [f"### {title}", "", "| Query | " + " | ".join(l for _, l, _ in E2_SHARES) + " |", "|---|" + "---:|" * len(E2_SHARES)]
        for q in E2_QUERIES:
            cols = []
            for s, _, _ in E2_SHARES:
                den_name = f"E2.{s}.{q}.{den}_p50_ms" if den == "b" or s == "s100" else None
                if den == "b" and s == "s100":
                    den_name = f"E2.s100.{q}.c_p50_ms"
                if den == "c":
                    den_name = f"E2.s100.{q}.c_p50_ms"
                cols.append(ratio(v(f"E2.{s}.{q}.{num}_p50_ms", eng[0]), v(den_name, eng[1] if den != "c" else "brainwire")))
            if any(c != "-" for c in cols):
                out.append(f"| {q} | " + " | ".join(cols) + " |")
        out.append("")
    out += ["### Principals held, at 10% visible (a / b, and d / b)", "", "| Query | a/b 1 | a/b 50 | a/b 500 | d/b 1 | d/b 50 | d/b 500 |", "|---|---:|---:|---:|---:|---:|---:|"]
    for q in E2_QUERIES:
        b = v(f"E2.s10.{q}.b_p50_ms", "brainwire")
        cols = [ratio(v(f"E2.s10.{q}.a_p50_ms" if k == 1 else f"E2.k{k}.{q}.a_p50_ms", "brainwire"), b) for k in (1, 50, 500)] + \
               [ratio(v(f"E2.s10.{q}.d_p50_ms" if k == 1 else f"E2.k{k}.{q}.d_p50_ms", "neo4j"), b) for k in (1, 50, 500)]
        if any(c != "-" for c in cols):
            out.append(f"| {q} | " + " | ".join(cols) + " |")
    return "\n".join(out + [""])


def e2_chart(rep: dict) -> str | None:
    """x = visible share (log), y = ratio a / b (log), one line per query."""
    import math
    lines = {}
    for q in E2_QUERIES:
        pts = [(x, e2_value(rep, f"E2.{s}.{q}.ab_x", "brainwire")) for s, _, x in E2_SHARES]
        pts = [(x, y) for x, y in pts if y]
        if pts:
            lines[q] = pts
    if not lines:
        return None
    ys = [y for pts in lines.values() for _, y in pts]
    lo, hi = min(0.5, min(ys)), max(2, max(ys))
    lo, hi = math.floor(math.log10(lo) * 2) / 2, math.ceil(math.log10(hi) * 2) / 2
    left, right, top, bottom, width, height = 60, 700, 40, 330, 960, 400
    X = lambda v: left + (right - left) * (math.log10(v) - math.log10(.1)) / 3
    Y = lambda v: bottom - (bottom - top) * (math.log10(v) - lo) / (hi - lo)
    s = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {width} {height}" width="{width}" role="img" aria-label="E2: ratio of the restricted reader to the reduced graph, by visible share">', CSS,
         f'<rect class="bg" width="{width}" height="{height}"/>', f'<text class="t" x="12" y="20">E2: restricted reader / reduced graph (log scale), by visible share</text>']
    for x in (.1, 1, 10, 50, 100):
        s.append(f'<line class="g" x1="{X(x):.1f}" x2="{X(x):.1f}" y1="{top}" y2="{bottom}"/><text class="m" x="{X(x):.1f}" y="{bottom + 16}" text-anchor="middle">{x:g}%</text>')
    t = lo
    while t <= hi + 1e-9:
        v = 10 ** t
        s.append(f'<line class="{"one" if abs(t) < 1e-9 else "g"}" x1="{left}" x2="{right}" y1="{Y(v):.1f}" y2="{Y(v):.1f}"/><text class="m" x="{left - 6}" y="{Y(v) + 4:.1f}" text-anchor="end">{v:.3g}</text>')
        t += .5
    marks = ["o", "s", "d", "t", "x", "p"]
    for n, (q, pts) in enumerate(lines.items()):
        cls = f"l{n % 5}"
        dash = 'stroke-dasharray="5 3"' if n >= 5 else ""
        d = " ".join(f"{'M' if i == 0 else 'L'}{X(x):.1f} {Y(y):.1f}" for i, (x, y) in enumerate(pts))
        s.append(f'<path class="{cls}" fill="none" stroke-width="1.8" {dash} d="{d}"/>')
        for x, y in pts:
            s.append(f'<circle class="{cls}f" cx="{X(x):.1f}" cy="{Y(y):.1f}" r="3"/>')
        s.append(f'<path class="{cls}" fill="none" stroke-width="1.8" {dash} d="M{right + 12} {top + 14 * n + 6} h24"/><text class="t" x="{right + 42}" y="{top + 14 * n + 10}">{escape(q)}</text>')
    s.append(f'<text class="m" x="{left}" y="{height - 10}">1 = the permission costs nothing over a graph that holds only the visible data. Medians of every repetition.</text></svg>')
    return "\n".join(s).replace("</style>", ".l0{stroke:#0b6e69}.l1{stroke:#b35900}.l2{stroke:#5a4fcf}.l3{stroke:#c2185b}.l4{stroke:#59636e}.l0f{fill:#0b6e69}.l1f{fill:#b35900}.l2f{fill:#5a4fcf}.l3f{fill:#c2185b}.l4f{fill:#59636e}@media (prefers-color-scheme:dark){.l0{stroke:#3dd6c8}.l1{stroke:#ffa657}.l2{stroke:#a5a0ff}.l3{stroke:#ff7eb6}.l4{stroke:#9198a1}.l0f{fill:#3dd6c8}.l1f{fill:#ffa657}.l2f{fill:#a5a0ff}.l3f{fill:#ff7eb6}.l4f{fill:#9198a1}}</style>", 1)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--in", dest="src", required=True)
    p.add_argument("--out", required=True)
    a = p.parse_args()
    receipts = sorted((json.loads(f.read_text()) for f in Path(a.src).glob("*.json")), key=lambda r: r["started_at_utc"])
    used = [r for r in receipts if r["status"] == "passed"]
    meta = {"runs": {e: sum(r["engine"] == e for r in used) for e in ("brainwire", "neo4j")},
            "order": [r["engine"][:2].upper() for r in used],
            "images": "; ".join(sorted({f"{r['engine']} {r['image']['reference']} {r['image']['id'][:19]}" for r in used})),
            "excluded": [f"{r['engine']}:{r['run_id']}:{r['status']}" for r in receipts if r["status"] != "passed"],
            "snb": any(r["args"].get("dataset") == "snb" for r in used),
            "datasets": sorted({json.dumps(r["dataset"]["label_counts"], sort_keys=True) for r in used})}
    rep = summarize(used)
    rep["meta"] = meta
    out = Path(a.out)
    (out / "charts").mkdir(parents=True, exist_ok=True)
    (out / "results.json").write_text(json.dumps(rep, indent=1, sort_keys=True))
    (out / "results.md").write_text(markdown(rep, meta) + ("\n" + e2_markdown(rep) if any(c["group"] == "E2" for c in rep["cells"]) else ""))
    if any(c["group"] == "E2" for c in rep["cells"]):
        (out / "e2.md").write_text(e2_markdown(rep))
        svg = e2_chart(rep)
        if svg:
            (out / "charts" / "E2.svg").write_text(svg)
    for g in GROUPS:
        if g == "E2":
            continue
        cells = [c for c in rep["cells"] if c["group"] == g]
        if any(c["ratio_brainwire_over_neo4j"] for c in cells):
            (out / "charts" / f"{g}.svg").write_text(chart(g, cells))
    print(out / "results.md")


if __name__ == "__main__":
    main()
