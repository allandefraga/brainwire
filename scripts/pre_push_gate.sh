#!/usr/bin/env bash
# Runs what CI runs, so a red commit never reaches main. Mandatory before pushing (AGENTS.md).
# Needs Docker and Python with duckdb==2.0.1, pyarrow (and deltalake==1.7.0 for the lake suite).
# SKIP_DOCKER=1 skips the two Docker-backed suites.
set -euo pipefail
cd "$(dirname "$0")/.."
PY=${GATE_PY:-python3}
# The `-engine` features link the prebuilt libduckdb, as in CI.
export VIRTUAL_FEATURES=duckdb-engine SERVER_FEATURES=virtual-duckdb-engine

cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked --offline -- -D warnings
cargo test --workspace --locked --offline
"$PY" -m unittest discover -s scripts -p 'test_*.py'
"$PY" scripts/check_docs_links.py

# Virtual DuckDB job
cargo test -p brainwire-virtual --features "$VIRTUAL_FEATURES" --locked
cargo test -p brainwire-server --features "$SERVER_FEATURES" --locked --test virtual_graph
cargo test -p brainwire-server --features "$SERVER_FEATURES" --locked --bin brainwire virtual_engine
cargo test -p brainwire-server --features "$SERVER_FEATURES" --locked --bin brainwire materialize
cargo test -p brainwire-server --features "$SERVER_FEATURES" --locked --bin brainwire hybrid_tests
cargo clippy -p brainwire-virtual --features "$VIRTUAL_FEATURES" --all-targets --locked -- -D warnings
cargo clippy -p brainwire-server --features "$SERVER_FEATURES" --all-targets --locked -- -D warnings

if [ "${SKIP_DOCKER:-}" != 1 ]; then
  cargo build -p brainwire-server --features "$SERVER_FEATURES" --bins --locked
  # The scripts run the binary directly; cargo only sets the loader path for what it runs.
  lib=$(find "$PWD/target" -name 'libduckdb.*' \( -name '*.so' -o -name '*.dylib' \) -print -quit)
  [ -n "$lib" ] && export LD_LIBRARY_PATH="$(dirname "$lib")${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" DYLD_LIBRARY_PATH="$(dirname "$lib")"
  if [ "$(uname -s)" = Darwin ] && ! otool -l target/debug/brainwire | grep -Fq "path $(dirname "$lib") "; then
    install_name_tool -add_rpath "$(dirname "$lib")" target/debug/brainwire
  fi
  BRAINWIRE_BINARY=target/debug/brainwire LAKE_PY=$PY scripts/lake_it.sh
  WAREHOUSE_PY=$PY scripts/warehouse_it.sh
fi
echo "pre-push gate: green"
