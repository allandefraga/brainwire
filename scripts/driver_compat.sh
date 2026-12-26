#!/usr/bin/env bash
# The official Neo4j drivers (JavaScript, Java, Go; versions 5 and 6) against a real server with
# authentication on. Each program in tests/drivers/ prints one line per check and fails on a
# mismatch; the expected values are in the programs, so no Neo4j is needed.
#
#   scripts/driver_compat.sh [path/to/brainwire]      # default target/debug/brainwire
#
# Needs node + npm, a JDK + Maven, Go and openssl on PATH, and network access to the package
# registries. Two servers are started on free loopback ports with private stores: one plain Bolt
# (everything but TLS) and one with a self-signed certificate (bolt+ssc). They and the work
# directory are removed on exit. BW_BIND is the address the servers listen on and BW_HOST the
# address the drivers connect to (both default to 127.0.0.1).
set -euo pipefail
cd "$(dirname "$0")/.."
BIN=$(realpath "${1:-target/debug/brainwire}")
ROOT=$PWD
BIND=${BW_BIND:-127.0.0.1}
HOST=${BW_HOST:-127.0.0.1}
# Pinned driver versions: the newest of each major line this suite was run with.
JS_VERSIONS="5.28.3 6.3.2"
JAVA_VERSIONS="5.28.16 6.5.0"
GO_VERSIONS="v5.28.7 v6.4.0"

WORK=$(mktemp -d)
PIDS=()
cleanup() {
  for p in "${PIDS[@]:-}"; do [ -n "$p" ] && kill "$p" 2>/dev/null || true; done
  wait 2>/dev/null || true
  rm -rf "$WORK"
}
trap cleanup EXIT

free_port() { python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'; }

start_server() { # name port [tls]
  local dir=$WORK/$1 port=$2
  mkdir -p "$dir"
  export BRAINWIRE_SERVER_DATA_DIR=$dir/data BRAINWIRE_SERVER_LISTEN=$BIND:$port \
    BRAINWIRE_SERVER_AUTH_FILE=$WORK/auth/policy.json BRAINWIRE_MEMORY_CACHE=64MiB \
    BRAINWIRE_JWT_JWKS_FILE=$WORK/jwks.json BRAINWIRE_JWT_ISSUER=https://idp.example.com/ \
    BRAINWIRE_JWT_AUDIENCE=drivers \
    BRAINWIRE_MEMORY_MEMTABLES=16MiB BRAINWIRE_MEMORY_QUERY=128MiB
  if [ "${3:-}" = tls ]; then
    BRAINWIRE_SERVER_TLS_CERT_FILE=$WORK/tls.crt BRAINWIRE_SERVER_TLS_KEY_FILE=$WORK/tls.key
    export BRAINWIRE_SERVER_TLS_CERT_FILE BRAINWIRE_SERVER_TLS_KEY_FILE
  else
    unset BRAINWIRE_SERVER_TLS_CERT_FILE BRAINWIRE_SERVER_TLS_KEY_FILE
  fi
  "$BIN" db create default >/dev/null
  "$BIN" serve >"$dir/server.log" 2>&1 &
  local pid=$!
  PIDS+=("$pid")
  for _ in $(seq 100); do
    (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null && return 0
    kill -0 "$pid" 2>/dev/null || break
    sleep 0.1
  done
  echo "server $1 did not start:" >&2; tail -20 "$dir/server.log" >&2; exit 1
}

# Credentials: the admin token never appears in an argument or in the output.
"$BIN" auth init --directory "$WORK/auth" --graph default >/dev/null
BW_USER=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["principal"])' "$WORK/auth/admin.json")
BW_PASSWORD=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["credentials"])' "$WORK/auth/admin.json")
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=localhost \
  -addext "subjectAltName=DNS:localhost,IP:127.0.0.1" -keyout "$WORK/tls.key" -out "$WORK/tls.crt" 2>/dev/null
chmod 600 "$WORK/tls.key"

# Token login (docs/token-login.md): a key, its public half as a key set, the administrator's
# subject in the policy, and a token for it.
openssl genrsa -out "$WORK/jwt.key" 2048 2>/dev/null
BW_BEARER=$(python3 - "$WORK" <<'PY'
import base64, json, subprocess, sys, time
work = sys.argv[1]
def openssl(*args, **kw): return subprocess.run(["openssl", *args], check=True, capture_output=True, **kw).stdout
def b64(data): return base64.urlsafe_b64encode(data).rstrip(b"=").decode()
def part(value): return b64(json.dumps(value).encode())
modulus = openssl("rsa", "-in", f"{work}/jwt.key", "-noout", "-modulus").decode().strip().split("=")[1]
key = {"kty": "RSA", "kid": "test", "use": "sig", "alg": "RS256", "n": b64(bytes.fromhex(modulus)), "e": "AQAB"}
json.dump({"keys": [key]}, open(f"{work}/jwks.json", "w"))
policy = json.load(open(f"{work}/auth/policy.json"))
next(p for p in policy["principals"] if p["id"] == "admin")["jwt_subject"] = "driver-check"
json.dump(policy, open(f"{work}/auth/policy.json", "w"))
claims = {"iss": "https://idp.example.com/", "aud": "drivers", "sub": "driver-check", "exp": int(time.time()) + 3600}
signed = part({"alg": "RS256", "kid": "test", "typ": "JWT"}) + "." + part(claims)
print(signed + "." + b64(openssl("dgst", "-sha256", "-sign", f"{work}/jwt.key", input=signed.encode())))
PY
)

PORT=$(free_port); TLS_PORT=$(free_port)
start_server plain "$PORT"
start_server tls "$TLS_PORT" tls
export BW_USER BW_PASSWORD BW_BEARER BW_URI=bolt://$HOST:$PORT BW_ROUTING_URI=neo4j://$HOST:$PORT BW_TLS_URI=bolt+ssc://$HOST:$TLS_PORT

fail=0
run() { # label command...
  local label=$1; shift
  echo "== $label"
  "$@" || { echo "FAILED: $label"; fail=1; }
}

for v in $JS_VERSIONS; do
  d=$WORK/js-$v; mkdir -p "$d"; cp tests/drivers/js/check.mjs "$d/"
  (cd "$d" && npm init -y >/dev/null && npm install --silent --no-audit --no-fund "neo4j-driver@$v")
  run "javascript neo4j-driver $v" bash -c "cd '$d' && node check.mjs"
done

for v in $JAVA_VERSIONS; do
  d=$WORK/java-$v; mkdir -p "$d"; cp tests/drivers/java/Check.java "$d/"
  cat >"$d/pom.xml" <<POM
<project xmlns="http://maven.apache.org/POM/4.0.0"><modelVersion>4.0.0</modelVersion>
<groupId>x</groupId><artifactId>x</artifactId><version>1</version>
<dependencies><dependency><groupId>org.neo4j.driver</groupId><artifactId>neo4j-java-driver</artifactId><version>$v</version></dependency></dependencies></project>
POM
  # The plugin by its full name needs no prefix lookup, and a registry that is away gets three tries.
  for try in 1 2 3; do
    (cd "$d" && mvn -q -B org.apache.maven.plugins:maven-dependency-plugin:3.8.1:copy-dependencies -DoutputDirectory=lib) && break
    [ "$try" = 3 ] && exit 1
    sleep 30
  done
  run "java neo4j-java-driver $v" bash -c "cd '$d' && java -cp 'lib/*' Check.java"
done

for v in $GO_VERSIONS; do
  d=$WORK/go-$v; mkdir -p "$d"; major=${v%%.*}
  sed "s#neo4j-go-driver/v5/#neo4j-go-driver/$major/#" tests/drivers/go/check.go >"$d/main.go"
  (cd "$d" && go mod init drivercheck >/dev/null 2>&1 && go get "github.com/neo4j/neo4j-go-driver/$major@$v" >/dev/null 2>&1)
  run "go neo4j-go-driver $v" bash -c "cd '$d' && BW_GO_MAJOR=$major go run ."
done

[ "$fail" = 0 ] && echo "all driver checks passed" || { echo "driver checks failed"; exit 1; }
