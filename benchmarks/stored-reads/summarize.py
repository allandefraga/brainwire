"""Median table of run.sh rounds: summarize.py OUT NAME=... [NAME=...]

Prints first-execution and warm medians per query and variant, the peak RSS,
and flags any query whose result digest differs between variants.
"""

import glob
import json
import statistics
import sys

out, names = sys.argv[1], [spec.split("=")[0] for spec in sys.argv[2:]]
runs = {n: [json.load(open(f)) for f in sorted(glob.glob(f"{out}/{n}-r*.json"))] for n in names}
rss = {n: [int(open(f).read()) // 1024 for f in glob.glob(f"{out}/{n}-r*.rss_kib")] for n in names}


def med(values):
    values = [v for v in values if v is not None]
    return f"{statistics.median(values):9.1f}" if values else f"{'ERR':>9s}"


keys = list(runs[names[0]][0])
print(f"{'query / reader':40s}" + "".join(f"{n + ' first':>16s}{n + ' warm':>15s}" for n in names))
mismatch = []
for k in keys:
    row = ""
    for n in names:
        row += f"{med([r[k]['first_ms'] for r in runs[n] if k in r]):>16s}"
        row += f"{med([r[k]['warm_median_ms'] for r in runs[n] if k in r]):>15s}"
    print(f"{k:40s}{row}")
    digests = {tuple(r[k]["digest"]) for n in names for r in runs[n] if k in r}
    if len(digests) > 1:
        mismatch.append(k)
print("peak RSS MiB: " + ", ".join(f"{n}={max(rss[n]) if rss[n] else '?'}" for n in names))
print("result digests: " + ("identical across variants" if not mismatch else "DIFFER: " + "; ".join(mismatch)))
