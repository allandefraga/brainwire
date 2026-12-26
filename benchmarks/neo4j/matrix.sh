#!/usr/bin/env bash
# Rounds of A B, B A, A B ... (Brainwire first in odd rounds). Each run: fresh container and volume, one receipt.
# After every pair the answers of the two engines are compared; a difference stops the matrix.
# run.py itself refuses to start on battery or in Low Power Mode (add --allow-battery to the extra arguments to override).
#
#   BRAINWIRE_IMAGE=brainwire:TAG ./matrix.sh SCALE ROUNDS OUT_DIR [extra run.py args...]
# MODE=e2 runs the permission experiment (run.py e2) instead of the workloads of `run.py run`. For the SNB data set, SCALE is the scale factor and --dataset snb is an extra argument.
set -euo pipefail
scale=${1:?scale (tiny, S, M or a node count)}; rounds=${2:?rounds}; out=${3:?output dir}; shift 3
img=${BRAINWIRE_IMAGE:?set BRAINWIRE_IMAGE}
here=$(cd "$(dirname "$0")" && pwd)
py=${PYTHON:-python3}
mode=${MODE:-run}
mkdir -p "$out"
for r in $(seq 1 "$rounds"); do
  if (( r % 2 )); then order=(brainwire neo4j); else order=(neo4j brainwire); fi
  for e in "${order[@]}"; do
    "$py" "$here/run.py" "$mode" --engine "$e" --brainwire-image "$img" --scale "$scale" --out "$out/r$r-$e.json" "$@"
  done
  "$py" "$here/run.py" compare "$out/r$r-brainwire.json" "$out/r$r-neo4j.json" || { echo "answers differ in round $r: stopping" >&2; exit 1; }
done
"$py" "$here/report.py" --in "$out" --out "$out/report"
