#!/usr/bin/env bash
# Reads one small table of your Redshift or Databricks account live (read-only); see
# docs/warehouse-sources.md, "Try it on your Redshift / Databricks". Needs Python with the
# neo4j driver and a build with the virtual-duckdb feature.
#
#   export PGPASSWORD=...          # Redshift, or DATABRICKS_TOKEN=... for Databricks
#   BRAINWIRE_BINARY=target/release/brainwire WH_MAPPING=my.json WH_KEY=42 \
#     scripts/warehouse_live_check.sh
set -euo pipefail
cd "$(dirname "$0")/.."
: "${BRAINWIRE_BINARY:?set BRAINWIRE_BINARY to a virtual-duckdb build}"
: "${WH_MAPPING:?set WH_MAPPING to your mapping (see examples/warehouse/)}"
: "${WH_KEY:?set WH_KEY to one key value present in the table}"
exec "${PYTHON:-python3}" scripts/warehouse_live_check.py
