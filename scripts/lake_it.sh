#!/usr/bin/env bash
# Virtual graphs against an S3-compatible store and a Postgres DuckLake catalog.
#
# Starts MinIO (bw-lake-minio-<pid>) and Postgres (bw-lake-pg-<pid>), seeds them with synthetic data,
# runs the Databricks stand-in (scripts/databricks_mock.py) for Unity Catalog credential vending
# and Entra tokens, Azurite (bw-lake-azurite-<pid>, host port 10000) for a OneLake-shaped table,
# runs the lake tests and one hybrid-graph case, and removes the containers. Needs Docker, Python
# with pyarrow, deltalake and duckdb==2.0.1, and DuckDB 2.0.1 extensions (delta httpfs aws ducklake
# postgres_scanner) in ~/.duckdb/extensions (or BRAINWIRE_TEST_FILES_EXTENSION_DIR).
#
#   scripts/lake_it.sh                      # Rust tests
#   BRAINWIRE_BINARY=target/debug/brainwire scripts/lake_it.sh   # also the Bolt and
#                                                                # materialize script
# MINIO_IMAGE overrides the image (the minio/minio repository is no longer on Docker Hub).
# The extension directory also needs `azure` (fabric). Azurite must be on port 10000: the Delta
# reader's emulator mode assumes it.
set -euo pipefail
cd "$(dirname "$0")/.."

MINIO_IMAGE=${MINIO_IMAGE:-bitnamilegacy/minio:2025.7.23}
PG_IMAGE=${PG_IMAGE:-postgres:16.6}
PY=${LAKE_PY:-python3}
export AWS_ACCESS_KEY_ID=bwlakeuser AWS_SECRET_ACCESS_KEY=bwlakesecret AWS_REGION=us-east-1
export PGUSER=postgres PGPASSWORD=bwlakepg PGHOST=127.0.0.1

# Per-run names, so a run beside another one (or CI on a shared host) never removes its containers.
MINIO=bw-lake-minio-$$
PG=bw-lake-pg-$$
AZURITE=bw-lake-azurite-$$
AZURITE_IMAGE=${AZURITE_IMAGE:-mcr.microsoft.com/azure-storage/azurite}
WORK=
MOCK_PID=
cleanup() {
  [ -n "$MOCK_PID" ] && kill "$MOCK_PID" 2>/dev/null || true
  docker rm -f "$MINIO" "$PG" "$AZURITE" >/dev/null 2>&1 || true
  [ -n "$WORK" ] && rm -rf "$WORK" || true
}
trap cleanup EXIT
cleanup
WORK=$(mktemp -d)

docker run -d --name "$MINIO" -m 512m -p 127.0.0.1::9000 \
  -e MINIO_ROOT_USER="$AWS_ACCESS_KEY_ID" -e MINIO_ROOT_PASSWORD="$AWS_SECRET_ACCESS_KEY" \
  "$MINIO_IMAGE" >/dev/null
docker run -d --name "$PG" -m 512m -p 127.0.0.1::5432 \
  -e POSTGRES_PASSWORD="$PGPASSWORD" -e POSTGRES_DB=lake_meta "$PG_IMAGE" >/dev/null

docker run -d --name "$AZURITE" -m 512m -p 127.0.0.1:10000:10000 "$AZURITE_IMAGE" \
  azurite-blob --debug /tmp/azurite.log --blobHost 0.0.0.0 --skipApiVersionCheck --loose >/dev/null
export LAKE_AZURITE=$AZURITE AZURITE_BLOB=http://127.0.0.1:10000/devstoreaccount1 ONELAKE_LOCAL=$WORK/onelake
# TEST ONLY: a fabric source reads Azurite through this instead of OneLake (vend.rs). Azurite's
# public development account key.
export BRAINWIRE_TEST_ONELAKE_CONNECTION_STRING="DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=$AZURITE_BLOB;"

port() { docker port "$1" "$2/tcp" | head -n1 | sed 's/.*://'; }
export LAKE_S3_ENDPOINT=127.0.0.1:$(port "$MINIO" 9000)
export PGPORT=$(port "$PG" 5432)

for i in $(seq 1 60); do
  curl -fs "http://$LAKE_S3_ENDPOINT/minio/health/live" >/dev/null 2>&1 &&
    docker exec "$PG" pg_isready -U postgres -d lake_meta >/dev/null 2>&1 &&
    curl -s -o /dev/null "$AZURITE_BLOB?comp=list" && break
  sleep 1
  [ "$i" = 60 ] && { echo "containers did not become ready" >&2; exit 1; }
done
# pg_isready answers during the init restart; wait until a real query works.
for i in $(seq 1 30); do
  docker exec "$PG" psql -U postgres -d lake_meta -c 'select 1' >/dev/null 2>&1 && break
  sleep 1
done

"$PY" scripts/lake_it_seed.py seed
# Unity Catalog: a throwaway token, sent only to this loopback stand-in.
export MOCK_DATABRICKS_TOKEN="dapi-$(od -An -N8 -tx8 /dev/urandom | tr -d ' ')"
unset DATABRICKS_TOKEN DATABRICKS_HOST DATABRICKS_CLIENT_ID DATABRICKS_CLIENT_SECRET
"$PY" scripts/databricks_mock.py --port-file "$WORK/port" &
MOCK_PID=$!
for i in $(seq 1 30); do [ -s "$WORK/port" ] && break; sleep 1; done
export LAKE_DATABRICKS_HOST=127.0.0.1:$(cat "$WORK/port")
# Entra client credentials (fabric) from the same stand-in.
export AZURE_AUTHORITY_HOST=http://$LAKE_DATABRICKS_HOST
unset AZURE_TENANT_ID AZURE_CLIENT_ID AZURE_CLIENT_SECRET

export BRAINWIRE_LAKE_IT=required LAKE_PY="$PY"
export BRAINWIRE_TEST_FILES_EXTENSION_DIR=${BRAINWIRE_TEST_FILES_EXTENSION_DIR:-$HOME/.duckdb/extensions}
export BRAINWIRE_TEST_DUCKLAKE_EXTENSION_DIR=$BRAINWIRE_TEST_FILES_EXTENSION_DIR
# Fail here, not in a test, when an extension is missing (`azure` is the one usually absent).
EXT_PLATFORM=$("$PY" -c 'import duckdb; print(duckdb.connect().execute("PRAGMA platform").fetchone()[0])')
for f in delta httpfs aws azure ducklake postgres_scanner; do
  [ -f "$BRAINWIRE_TEST_FILES_EXTENSION_DIR/v2.0.1/$EXT_PLATFORM/$f.duckdb_extension" ] || {
    echo "missing DuckDB extension $f in $BRAINWIRE_TEST_FILES_EXTENSION_DIR; install it with" \
      "duckdb 2.0.1: SET extension_directory='<dir>'; INSTALL $f" >&2
    exit 1
  }
done
LOG=$(mktemp)
# A skipped test passes silently in cargo's summary: fail the run if any test skipped.
cargo test -p brainwire-virtual --features "${VIRTUAL_FEATURES:-duckdb}" --locked --test lake -- --test-threads=1 --nocapture 2>&1 | tee "$LOG"
# A hybrid graph whose attachment reads the Redshift-shaped slices from MinIO.
cargo test -p brainwire-server --features "${SERVER_FEATURES:-virtual-duckdb}" --locked --bin brainwire \
  hybrid_tests::lake_it_hybrid_over_object_storage -- --nocapture 2>&1 | tee -a "$LOG"
! grep -q '^skipped:' "$LOG" || { echo "a lake test skipped" >&2; exit 1; }
grep -q 'hybrid_tests::lake_it_hybrid_over_object_storage ... ok' "$LOG" ||
  { echo "the hybrid lake test did not run" >&2; exit 1; }
rm -f "$LOG"

if [ -n "${BRAINWIRE_BINARY:-}" ]; then
  "$PY" crates/server/tests/virtual_lake.py --binary "$BRAINWIRE_BINARY"
fi
