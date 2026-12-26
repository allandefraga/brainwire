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

LOWER_SUFFIXES = ("_ms", "_seconds", "_mib", "_x", "retries", "lost_updates", "lost_acknowledged_writes", "mismatches", "errors")
HIGHER_SUFFIXES = ("_per_s", "acknowledged_writes")
GROUPS = ("L1", "L2", "R1", "R2", "P1", "W1", "X1", "D1")
TITLES = {"L1": "L1 bulk load", "L2": "L2 online load in batches", "R1": "R1 reads (single client)", "R2": "R2 concurrent mix",
          "P1": "P1 permissions", "W1": "W1 writes", "X1": "X1 reads during writes", "D1": "D1 SIGKILL under write load", "other": "Other"}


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
    out += ["These are measurements of two systems on one machine with synthetic data. See the README for what they do not show.", ""]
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
            "datasets": sorted({json.dumps(r["dataset"]["label_counts"], sort_keys=True) for r in used})}
    rep = summarize(used)
    rep["meta"] = meta
    out = Path(a.out)
    (out / "charts").mkdir(parents=True, exist_ok=True)
    (out / "results.json").write_text(json.dumps(rep, indent=1, sort_keys=True))
    (out / "results.md").write_text(markdown(rep, meta))
    for g in GROUPS:
        cells = [c for c in rep["cells"] if c["group"] == g]
        if any(c["ratio_brainwire_over_neo4j"] for c in cells):
            (out / "charts" / f"{g}.svg").write_text(chart(g, cells))
    print(out / "results.md")


if __name__ == "__main__":
    main()
