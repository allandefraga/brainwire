#!/bin/bash
# Interleaved A/B of stored-graph reads. Each round, for each variant: clone the
# store (APFS clone or plain copy), start `serve` with the variant's binary and
# memory settings, run bench.py, sample the server's RSS every 200 ms, stop it.
#
#   run.sh OUT ROUNDS NAME=BINARY:STORE_DIR[:ENV=VAL,...] ...
#
# STORE_DIR is a server data directory (one subdirectory per database). The
# remaining bench.py arguments come from BENCH_ARGS, e.g.
#   BENCH_ARGS="--user u --token-file t.json --token-key k --graph g \
#     --readers readers.json --labels A,B,C,D --rels AB,AC,DC \
#     --group-prop brand --num-prop year --rank-prop rank"
# Optional: AUTH_FILE (policy for serve), PORT (default 27931), PYTHON.
set -euo pipefail
OUT=$1 ROUNDS=$2; shift 2
HERE=$(cd "$(dirname "$0")" && pwd)
PY=${PYTHON:-python3}
PORT=${PORT:-27931}
mkdir -p "$OUT"
for round in $(seq 1 "$ROUNDS"); do
  for spec in "$@"; do
    name=${spec%%=*}; rest=${spec#*=}
    IFS=: read -r bin store envs <<<"$rest"
    work="$OUT/$name-work"; rm -rf "$work"
    cp -c -R "$store" "$work" 2>/dev/null || cp -R "$store" "$work"
    (
      export BRAINWIRE_SERVER_DATA_DIR="$work" BRAINWIRE_SERVER_LISTEN="127.0.0.1:$PORT"
      [ -n "${AUTH_FILE:-}" ] && export BRAINWIRE_SERVER_AUTH_FILE="$AUTH_FILE"
      for kv in ${envs//,/ }; do export "$kv"; done
      "$bin" serve >"$OUT/$name-r$round.serve.log" 2>&1 &
      pid=$!
      for _ in $(seq 1 150); do nc -z 127.0.0.1 "$PORT" 2>/dev/null && break; sleep 0.2; done
      ( peak=0; while kill -0 $pid 2>/dev/null; do
          r=$(ps -o rss= -p $pid 2>/dev/null | tr -d ' '); [ -n "$r" ] && [ "$r" -gt "$peak" ] && peak=$r
          echo "$peak" >"$OUT/$name-r$round.rss_kib"; sleep 0.2; done ) &
      sampler=$!
      # shellcheck disable=SC2086
      "$PY" "$HERE/bench.py" --port "$PORT" --seeds "$OUT/seeds.json" \
        --out "$OUT/$name-r$round.json" $BENCH_ARGS >"$OUT/$name-r$round.log" 2>&1 || true
      kill $pid; wait $pid 2>/dev/null || true; wait $sampler 2>/dev/null || true
    )
    rm -rf "$work"
    echo "round $round $name: peak RSS $(( $(cat "$OUT/$name-r$round.rss_kib") / 1024 )) MiB"
  done
done
"$PY" "$HERE/summarize.py" "$OUT" "$@"
