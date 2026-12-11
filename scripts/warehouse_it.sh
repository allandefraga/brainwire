#!/usr/bin/env bash
# Warehouse sources against stand-ins: PostgreSQL 16 for Redshift (container
# bw-wh-pg-<pid>, statement logging on) and a mock of the Databricks Statement Execution API
# (scripts/databricks_mock.py, a local process, with Delta versions, history and a change data
# feed). Seeds both with synthetic data, runs the Rust tests (live reads, hybrid graphs and
# vgraph materialize), checks from the PostgreSQL log that the client only ever used the simple query protocol
# (no extended protocol, so no binary results, and no COPY), and removes everything.
# Needs Docker and Python with duckdb==2.0.1 and pyarrow.
#
#   scripts/warehouse_it.sh
#
# PG_IMAGE overrides the image. VIRTUAL_FEATURES/SERVER_FEATURES pick the DuckDB build.
set -euo pipefail
cd "$(dirname "$0")/.."

PG_IMAGE=${PG_IMAGE:-postgres:16.6}
PY=${WAREHOUSE_PY:-${LAKE_PY:-python3}}
# The bundled DuckDB by default; CI passes the `-engine` features (prebuilt libduckdb).
VIRTUAL_FEATURES=${VIRTUAL_FEATURES:-duckdb}
SERVER_FEATURES=${SERVER_FEATURES:-virtual-duckdb}
# Throwaway values for throwaway stand-ins, generated per run.
# PGHOST and DATABRICKS_HOST name the only hosts the secrets may go to.
export PGUSER=postgres PGHOST=127.0.0.1
export PGPASSWORD="pg-$(od -An -N8 -tx8 /dev/urandom | tr -d ' ')"
export MOCK_DATABRICKS_TOKEN="dapi-$(od -An -N8 -tx8 /dev/urandom | tr -d ' ')"
export DATABRICKS_TOKEN=$MOCK_DATABRICKS_TOKEN
export MOCK_DATABRICKS_CLIENT_ID=bw-test-client
export MOCK_DATABRICKS_CLIENT_SECRET="sec-$(od -An -N8 -tx8 /dev/urandom | tr -d ' ')"
unset DATABRICKS_CLIENT_ID DATABRICKS_CLIENT_SECRET

PG=bw-wh-pg-$$
WORK=$(mktemp -d)
MOCK_PID=
cleanup() {
  [ -n "$MOCK_PID" ] && kill "$MOCK_PID" 2>/dev/null || true
  docker rm -f "$PG" >/dev/null 2>&1 || true
  rm -rf "$WORK"
}
trap cleanup EXIT

docker run -d --name "$PG" -m 512m -p 127.0.0.1::5432 -e POSTGRES_PASSWORD="$PGPASSWORD" \
  "$PG_IMAGE" -c log_statement=all -c extra_float_digits=0 >/dev/null
export WH_PG_CONTAINER=$PG
export PGPORT=$(docker port "$PG" 5432/tcp | head -n1 | sed 's/.*://')

"$PY" scripts/warehouse_it_seed.py "$WORK"
export WH_ORACLE=$WORK/oracle.duckdb
"$PY" scripts/databricks_mock.py --source "$WH_ORACLE" --port-file "$WORK/port" &
MOCK_PID=$!

for i in $(seq 1 60); do
  docker exec "$PG" psql -U postgres -c 'select 1' >/dev/null 2>&1 && [ -s "$WORK/port" ] && break
  sleep 1
  [ "$i" = 60 ] && { echo "stand-ins did not become ready" >&2; exit 1; }
done
# The image's init restarts the server once; wait until a query through the port works too.
sleep 2
docker exec -i "$PG" psql -q -U postgres -v ON_ERROR_STOP=1 <"$WORK/pg.sql"
export WH_DATABRICKS_HOST=127.0.0.1:$(cat "$WORK/port")
export DATABRICKS_HOST=http://$WH_DATABRICKS_HOST
export BRAINWIRE_WAREHOUSE_IT=required

LOG=$WORK/test.log
# With cargo-nextest each test runs in a process of its own, in parallel, and the `ci` profile
# (.config/nextest.toml) kills and names a test that hangs. Without it, cargo test.
# tests <threads or ""> <cargo args> -- <filters>
tests() {
  local threads=$1
  shift
  if cargo nextest --version >/dev/null 2>&1; then
    cargo nextest run --locked --profile ci --no-tests fail ${threads:+--test-threads "$threads"} \
      --success-output final --failure-output final "$@"
  else
    cargo test --locked "$@" ${threads:+--test-threads="$threads"} --nocapture
  fi
}
# A skipped test passes silently in the summary: fail the run if any test skipped.
# The live warehouse reads share one seeded schema and the mock's knobs: one at a time.
tests 1 -p brainwire-virtual --features "$VIRTUAL_FEATURES" --test warehouse -- 2>&1 | tee "$LOG"
tests "" -p brainwire-server --features "$SERVER_FEATURES" --bin brainwire -- \
  hybrid_tests::oracle_redshift hybrid_tests::oracle_databricks \
  hybrid_tests::a_warehouse_bind_join hybrid_tests::paged_oracle_ \
  hybrid_tests::warehouse_ online_admin_tests::warehouse_ 2>&1 | tee -a "$LOG"
# vgraph materialize from both warehouses, in a process of its own: its fixtures set the live
# row cap to 2 (a copy ignores it), which would fail the live tests above.
tests "" -p brainwire-server --features "$SERVER_FEATURES" --bin brainwire -- \
  materialize::tests::warehouse_ materialize::tests::a_warehouse_ 2>&1 | tee -a "$LOG"
# The row cap is process-wide: these tests (all with the same cap) run in a process of their own.
tests "" -p brainwire-server --features "$SERVER_FEATURES" --bin brainwire -- \
  engine::hybrid_tests::capped_ 2>&1 | tee -a "$LOG"
! grep -Eq '(^|[[:space:]])skipped:' "$LOG" || { echo "a warehouse test skipped" >&2; exit 1; }

# Only the simple query protocol: the extended protocol logs `execute`, `bind` or `parse`
# lines, and nothing may COPY. psql seeding uses simple queries too.
docker logs "$PG" >"$WORK/pg.log" 2>&1
if grep -E 'LOG: +(execute|bind|parse) |COPY ' "$WORK/pg.log"; then
  echo "the Redshift client used the extended protocol or COPY" >&2
  exit 1
fi
grep -q 'statement: SELECT "' "$WORK/pg.log" || { echo "no client statements were logged" >&2; exit 1; }
grep -q 'BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY' "$WORK/pg.log" ||
  { echo "the client opened no snapshot transaction" >&2; exit 1; }
echo "warehouse stand-ins: ok"
