#!/bin/sh
# Writes what deploy/compose.quorum.yaml and deploy/compose.standby.yaml need into a new directory:
# an .env file, a throwaway certificate authority, service tokens, and for each server a
# certificate, the peer token and the login policy.
# For a trial: the certificates end after 30 days and the authority's key stays in the directory.
# Usage: deploy/quorum_files.sh DIRECTORY [GRAPH [NAME...]]
# The names are those of the services: voter1 voter2 voter3, or server1 server2 for a standby.
set -eu
directory=${1:?usage: quorum_files.sh DIRECTORY [GRAPH [NAME...]]}
graph=${2:-tickets}
[ $# -gt 2 ] && shift 2 || set -- voter1 voter2 voter3
repository=$(cd "$(dirname "$0")/.." && pwd)
umask 077
mkdir "$directory"
directory=$(cd "$directory" && pwd)
(cd "$repository" && python3 -m examples.python.create_service_tokens "$directory/auth" --graph "$graph" --acl-writer)

cd "$directory"
openssl req -x509 -newkey rsa:2048 -sha256 -nodes -days 30 \
  -subj "/CN=brainwire trial peers" -addext "keyUsage=critical,keyCertSign" \
  -keyout ca-key.pem -out ca.pem 2>/dev/null
openssl rand -hex 32 > peer-token

serial=0
for name in "$@"; do
  serial=$((serial + 1))
  mkdir "$name"
  openssl req -newkey rsa:2048 -sha256 -nodes -subj "/CN=$name" \
    -keyout "$name/key.pem" -out request.pem 2>/dev/null
  printf 'subjectAltName=DNS:%s\nextendedKeyUsage=serverAuth,clientAuth\n' "$name" > extensions
  openssl x509 -req -sha256 -in request.pem -CA ca.pem -CAkey ca-key.pem -set_serial "$serial" -days 30 \
    -extfile extensions -out "$name/cert.pem" 2>/dev/null
  cp ca.pem peer-token auth/policy.json "$name/"
done
rm request.pem extensions
cat > .env <<ENV
BRAINWIRE_PEER_FILES=$directory
BRAINWIRE_AVAILABILITY_CLUSTER_ID=brainwire-trial
BRAINWIRE_SERVER_DEFAULT_DATABASE=$graph
ENV
echo "wrote $directory; on Linux run: cd $directory && chown -R 10001 $*"
