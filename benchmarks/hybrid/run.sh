#!/bin/bash
# Interleaved G1-G6 run of hybrid graphs. Each round: serve DATA_DIR as is and run every goal;
# then serve it with the attachment moved aside and run G6 only (the same stored queries on
# the same graph without attachments). Medians per variant at the end.
#
#   run.sh OUT ROUNDS BIN DATA_DIR GRAPH
#
# BENCH_ARGS holds the bench.py arguments (--user ... --prop P). Optional: AUTH_FILE, PORT
# (default 27941), PYTHON, WAIT (seconds for the server to load, default 8).
set -euo pipefail
OUT=$1 ROUNDS=$2 BIN=$3 DATA=$4 GRAPH=$5
HERE=$(cd "$(dirname "$0")" && pwd)
PY=${PYTHON:-python3}
PORT=${PORT:-27941}
mkdir -p "$OUT"
serve() {
  (
    export BRAINWIRE_SERVER_DATA_DIR="$DATA" BRAINWIRE_SERVER_LISTEN="127.0.0.1:$PORT"
    if [ -n "${AUTH_FILE:-}" ]; then export BRAINWIRE_SERVER_AUTH_FILE="$AUTH_FILE"; fi
    exec "$BIN" serve >"$OUT/$1.serve.log" 2>&1
  ) &
  echo $!
}
for round in $(seq 1 "$ROUNDS"); do
  pid=$(serve "hybrid-r$round"); sleep "${WAIT:-8}"
  # shellcheck disable=SC2086
  $PY "$HERE/bench.py" --port "$PORT" --out "$OUT/hybrid-r$round.json" $BENCH_ARGS || true
  kill "$pid"; wait "$pid" 2>/dev/null || true
  mv "$DATA/.hybrid/$GRAPH.json" "$DATA/.hybrid/$GRAPH.json.off"
  pid=$(serve "plain-r$round"); sleep "${WAIT:-8}"
  # shellcheck disable=SC2086
  $PY "$HERE/bench.py" --port "$PORT" --out "$OUT/plain-r$round.json" --only g6 $BENCH_ARGS || true
  kill "$pid"; wait "$pid" 2>/dev/null || true
  mv "$DATA/.hybrid/$GRAPH.json.off" "$DATA/.hybrid/$GRAPH.json"
  echo "round $round done"
done
$PY - "$OUT" <<'PY'
import glob, json, statistics, sys
out = sys.argv[1]
for variant in ["hybrid", "plain"]:
    runs = [json.load(open(f)) for f in sorted(glob.glob(f"{out}/{variant}-r*.json"))]
    if not runs:
        continue
    print(f"== {variant} ({len(runs)} rounds)")
    for k in runs[0]:
        v = [r[k][0] for r in runs if isinstance(r.get(k, [None])[0], (int, float))]
        rows = runs[0][k][1]
        print(f"{k:52s} {statistics.median(v) if v else 'ERR':>10} ms  rows={rows}")
PY
