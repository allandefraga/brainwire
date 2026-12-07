#!/bin/bash
# Interleaved A/B of two (or more) builds on the same hybrid data directory: each round serves
# DATA_DIR with every binary in turn and runs every goal (bench.py), then serves it with the
# last binary and the attachment moved aside for G6. Medians per binary at the end.
#
#   ab.sh OUT ROUNDS DATA_DIR GRAPH NAME=BIN [NAME=BIN ...]
#
# BENCH_ARGS, AUTH_FILE, PORT, PYTHON and WAIT as for run.sh.
set -euo pipefail
OUT=$1 ROUNDS=$2 DATA=$3 GRAPH=$4
shift 4
HERE=$(cd "$(dirname "$0")" && pwd)
PY=${PYTHON:-python3}
PORT=${PORT:-27941}
mkdir -p "$OUT"
serve() { # serve BIN LOG
  (
    export BRAINWIRE_SERVER_DATA_DIR="$DATA" BRAINWIRE_SERVER_LISTEN="127.0.0.1:$PORT"
    if [ -n "${AUTH_FILE:-}" ]; then export BRAINWIRE_SERVER_AUTH_FILE="$AUTH_FILE"; fi
    exec "$1" serve >"$OUT/$2.serve.log" 2>&1
  ) &
  echo $!
}
last=""
for round in $(seq 1 "$ROUNDS"); do
  for spec in "$@"; do
    name=${spec%%=*} bin=${spec#*=} last=${spec#*=}
    pid=$(serve "$bin" "$name-r$round"); sleep "${WAIT:-8}"
    # shellcheck disable=SC2086
    $PY "$HERE/bench.py" --port "$PORT" --out "$OUT/$name-r$round.json" $BENCH_ARGS || true
    kill "$pid"; wait "$pid" 2>/dev/null || true
  done
  mv "$DATA/.hybrid/$GRAPH.json" "$DATA/.hybrid/$GRAPH.json.off"
  pid=$(serve "$last" "plain-r$round"); sleep "${WAIT:-8}"
  # shellcheck disable=SC2086
  $PY "$HERE/bench.py" --port "$PORT" --out "$OUT/plain-r$round.json" --only g6 $BENCH_ARGS || true
  kill "$pid"; wait "$pid" 2>/dev/null || true
  mv "$DATA/.hybrid/$GRAPH.json.off" "$DATA/.hybrid/$GRAPH.json"
  echo "round $round done (load $(uptime | sed 's/.*averages: //'))"
done
names=$(for spec in "$@"; do printf '%s ' "${spec%%=*}"; done)
# shellcheck disable=SC2086
$PY - "$OUT" $names plain <<'PY'
import glob, json, statistics, sys
out, names = sys.argv[1], sys.argv[2:]
runs = {n: [json.load(open(f)) for f in sorted(glob.glob(f"{out}/{n}-r*.json"))] for n in names}
keys = list(dict.fromkeys(k for n in names for r in runs[n] for k in r))
print(f"{'query':52s}" + "".join(f"{n:>12s}" for n in names))
for k in keys:
    cells = []
    for n in names:
        v = [r[k][0] for r in runs[n] if isinstance(r.get(k, [None])[0], (int, float))]
        cells.append(f"{statistics.median(v):12.1f}" if v else f"{'-':>12s}")
    print(f"{k:52s}" + "".join(cells))
PY
