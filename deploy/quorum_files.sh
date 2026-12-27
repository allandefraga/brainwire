#!/bin/sh
# Writes the files of deploy/compose.quorum.yaml into a new directory: a throwaway certificate
# authority, a certificate, a configuration and the peer token for each voter, and service tokens.
# For a trial: the certificates end after 30 days and the authority's key stays in the directory.
# Usage: deploy/quorum_files.sh DIRECTORY [GRAPH]
set -eu
directory=${1:?usage: quorum_files.sh DIRECTORY [GRAPH]}
graph=${2:-tickets}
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

peers=$(for i in 1 2 3; do
  printf '[[peers]]\nid = %s\naddress = "voter%s:19000"\nbolt_address = "127.0.0.1:1768%s"\n' $i $i $i
done)
for i in 1 2 3; do
  mkdir "voter$i"
  openssl req -newkey rsa:2048 -sha256 -nodes -subj "/CN=voter$i" \
    -keyout "voter$i/key.pem" -out request.pem 2>/dev/null
  printf 'subjectAltName=DNS:voter%s\nextendedKeyUsage=serverAuth,clientAuth\n' $i > extensions
  openssl x509 -req -sha256 -in request.pem -CA ca.pem -CAkey ca-key.pem -set_serial "$i" -days 30 \
    -extfile extensions -out "voter$i/cert.pem" 2>/dev/null
  cp ca.pem peer-token auth/policy.json "voter$i/"
  cat > "voter$i/server.toml" <<TOML
[server]
default_database = "$graph"
auth_file = "/etc/brainwire/policy.json"
TOML
  cat > "voter$i/cluster.toml" <<TOML
node_id = $i
cluster_id = "brainwire-trial"
listen = "0.0.0.0:19000"
token_file = "/etc/brainwire/peer-token"
$peers
[tls]
cert = "/etc/brainwire/cert.pem"
key = "/etc/brainwire/key.pem"
ca = "/etc/brainwire/ca.pem"
TOML
done
rm request.pem extensions
echo "wrote $directory; on Linux run: chown -R 10001 $directory/voter1 $directory/voter2 $directory/voter3"
