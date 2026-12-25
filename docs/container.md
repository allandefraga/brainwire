# Run Brainwire in Docker

To run Cypher without starting a server, use the
[one-command example](#start-a-local-demo-with-one-command). For a Bolt
server with a persistent graph, use Docker Compose. Run Compose commands
from a checkout of the matching Brainwire release. Use Docker Engine 28 or
newer for the demo's loopback port binding.

On macOS, Colima can supply the engine instead of Docker Desktop. Start
Colima and run `export DOCKER_CONTEXT=colima` in the shell where you use these
commands; the Docker CLI and Compose plugin are still required. Bind-mounted
files must be in a directory shared with the Colima VM. For example, an
unshared `/private/tmp` path can fail even when it exists on the Mac.

The single-instance demo publishes Bolt on host loopback and permits anonymous
connections on its Docker network. For shared deployments, configure
[service-token authentication](protected-containers.md) and
[native Bolt TLS or a verified encrypted connection](protected-transport.md).
[Experimental quorum replication](quorum-replication.md) has a separate setup.

```mermaid
flowchart LR
  subgraph host["Docker host"]
    I["initialize-demo<br/>db create demo (runs once)"] --> V[("named volume<br/>/data")]
    S["brainwire serve<br/>Bolt :7687"] --- V
  end
  C["your app or TUI<br/>bolt://127.0.0.1:7687"] --> S
```

## Start from a release image

A source tag can exist before its image. Check the matching GitHub release and
its workflow before using it. Private images need a one-time login:

```sh
docker login ghcr.io
```

Enter your GitHub username. At the password prompt, use a GitHub personal access
token with `read:packages`
and access to the package. Do not enter your GitHub account password. Public
images do not need this step. Then start the published version:

```sh
export BRAINWIRE_IMAGE=ghcr.io/allandefraga/brainwire:v0.45.0 # brainwire-release-version
docker compose -p brainwire-demo -f deploy/compose.demo.yaml pull
docker compose -p brainwire-demo -f deploy/compose.demo.yaml \
  up --no-build --wait --wait-timeout 900
```

Images use the exact release tag, for example `v0.45.0`. <!-- brainwire-release-version -->
For reproducible deployment, pin the digest from the release receipt. A private
GHCR image requires package access in addition to repository access. Keep
credentials out of shell arguments and source files. If `pull` reports
`denied` or `unauthorized`, check the token and package access; rebuilding the
source is the alternative below.

### Check the image before you run it

Images from v0.46 on are signed by the release workflow of this repository, with no private
key to trust: [cosign](https://docs.sigstore.dev/cosign/) checks that the workflow built the
image from that tag.

```sh
TAG=<tag> # v0.46.0 or newer
ISSUER=https://token.actions.githubusercontent.com
WORKFLOW=https://github.com/allandefraga/brainwire/.github/workflows/release.yml@refs/tags/$TAG
cosign verify "ghcr.io/allandefraga/brainwire:$TAG" \
  --certificate-identity "$WORKFLOW" --certificate-oidc-issuer "$ISSUER"
```

Each architecture's image also carries a signed list of its components, system packages and
Rust crates (SPDX). The same files, `sbom-amd64.spdx.json` and `sbom-arm64.spdx.json`, are in
the GitHub release. To check the signed one, use the digest from `release-metadata.txt`:

```sh
cosign verify-attestation --type spdxjson "ghcr.io/allandefraga/brainwire@<linux_amd64 digest>" \
  --certificate-identity "$WORKFLOW" --certificate-oidc-issuer "$ISSUER"
```

Both commands use the same `BRAINWIRE_IMAGE`: the initializer and server must
run the same version. This trial publishes only `127.0.0.1:7687`; it does not
add authentication. Never expose the demo profile to an untrusted Docker
network or external clients.

## Build from source instead

```sh
unset BRAINWIRE_IMAGE
docker compose -p brainwire-demo -f deploy/compose.demo.yaml \
  up --build --wait --wait-timeout 900
```

The first build compiles Rust and RocksDB and can take several minutes. After
the build, Compose waits up to 900 seconds for query readiness. The Bolt address
is `bolt://127.0.0.1:7687` and the database name is `demo`.

If port 7687 is busy, run the startup command with
`BRAINWIRE_BIND_PORT=17687` before `docker compose`, then connect to port 17687.
Use the same project name and Compose file for later management commands:

```sh
docker compose -p brainwire-demo -f deploy/compose.demo.yaml ps
docker compose -p brainwire-demo -f deploy/compose.demo.yaml logs brainwire
docker compose -p brainwire-demo -f deploy/compose.demo.yaml \
  exec brainwire brainwire probe --mode ready
```

The initializer skips an existing `demo` graph. Restarting this Compose project
with its original volume preserves the graph. Use `up --no-build` when managing
a published image; use `up --build` for a source build.

## Write, read and look inside

The [getting-started guide](getting-started.md) writes a relationship from
Python (steps 2 and 3) and opens the read-only terminal workspace (step 4)
against this same demo. The server is at `bolt://127.0.0.1:7687`, database
`demo`. To open the workspace directly:

```sh
docker compose -p brainwire-demo -f deploy/compose.demo.yaml \
  exec brainwire brainwire shell --connect 127.0.0.1:7687 --graph demo
```

The Graph pane also needs `--node-label`, `--entity-id`, `--edge-type` and
`--target-label`, shown in
[step 4](getting-started.md#4-inspect-the-graph-in-your-terminal). `brainwire shell --demo`
opens a synthetic demo that reads no server ([terminal modes](tui-demo.md)).

## Stop, restart and keep the data

```sh
docker compose -p brainwire-demo -f deploy/compose.demo.yaml restart brainwire
docker compose -p brainwire-demo -f deploy/compose.demo.yaml down
```

`down` removes the containers and retains the named volume. Run the startup
command again to reopen it. Adding `--volumes` deletes this demo's data.
A new volume on another machine is a new database, not recovery of this one.
Keep independent backups; see [checkpoints](checkpoints.md) and
[termination and recovery](termination-recovery.md).

For an upgrade, take and verify a backup first, keep the same project/volume,
then set `BRAINWIRE_IMAGE` to the new exact tag and repeat `pull` and
`up --no-build`. Check the release notes for volume compatibility. Switching
back to an older image is not a safe rollback plan after a volume-format change.

## Start a local demo with one command

Use the release image set above to create two synthetic nodes and return
their relationship in one query:

```sh
docker run --rm --network none "$BRAINWIRE_IMAGE" cypher \
  --database /data/demo --ontology /opt/brainwire/example-schema.json \
  --query "CREATE (c:Customer {entity_id:'customer-1', name:'Ada'})-[r:IN_SEGMENT]->(s:Segment {entity_id:'segment-1', name:'beta'}) RETURN c.name AS customer, type(r) AS relationship, s.name AS segment"
```

The JSON contains `[["Ada", "IN_SEGMENT", "beta"]]` in `rows`. The
container exits and Docker removes the graph. Use [Compose](#start-from-a-release-image)
if you need a persistent graph or a connection for another application.

## Use your own ontology and a single container

Compose is the shortest setup. The equivalent separate steps make the storage
and initialization explicit. They use the image named in `BRAINWIRE_IMAGE`: the
release image [set above](#start-from-a-release-image) or, if you build from source,
your own:

```sh
docker build -t brainwire:local . && export BRAINWIRE_IMAGE=brainwire:local
```

```sh
docker volume create brainwire-data
docker run --rm --mount type=volume,src=brainwire-data,dst=/data \
  "$BRAINWIRE_IMAGE" db create demo --ontology /opt/brainwire/example-schema.json
docker run --detach --name brainwire-local --init --restart unless-stopped \
  --stop-timeout 60 --publish 127.0.0.1:7687:7687 \
  --mount type=volume,src=brainwire-data,dst=/data --memory 2g \
  --env BRAINWIRE_SERVER_DEFAULT_DATABASE=demo \
  --env BRAINWIRE_MEMORY_CACHE=256MiB \
  --env BRAINWIRE_MEMORY_MEMTABLES=32MiB \
  --env BRAINWIRE_MEMORY_QUERY=256MiB \
  "$BRAINWIRE_IMAGE" serve --allow-unauthenticated-remote
```

To create a real graph, mount your ontology JSON read-only and pass its container
path to `db create`. That command refuses to replace an existing graph. The
container runs as UID/GID 10001; bind-mounted data must be writable by that user.
All named graphs live below `/data`. The image includes the CLI and license at
`/usr/share/licenses/brainwire/LICENSE`.

The published image, `ghcr.io/<owner>/brainwire:<tag>`, also has
[virtual graphs](virtual-graphs.md) and `vgraph materialize`. It bundles DuckDB
and the extensions its sources load (`delta`, `httpfs`, `aws`, `azure`,
`ducklake`, `sqlite_scanner`, `postgres_scanner`), fetched when the image is
built and never at run time. `<tag>-virtual` is the same image under its old
name. The download is about 190 MiB.

An image you build yourself has them only with
`--build-arg FEATURES=virtual-duckdb`.

A server whose data directory is empty creates its default graph and starts. Once a server holds
data, add `--refuse-empty` to `serve`: if the volume is missing, or was replaced by an empty one,
it then stops with an error instead of serving an empty database that looks healthy.

One volume can hold multiple independent named graphs. Stop the server before
creating another graph, then use the same volume and a different name:

```sh
docker stop --timeout 60 brainwire-local
docker run --rm --mount type=volume,src=brainwire-data,dst=/data \
  "$BRAINWIRE_IMAGE" db create research --ontology /opt/brainwire/example-schema.json
docker start brainwire-local
```

Choose `demo` or `research` as the database when connecting. These are separate
graphs in one server, not replicas or copies on separate machines.

Stop the server before opening the same files with an offline command:

```sh
docker stop --timeout 60 brainwire-local
docker run --rm --mount type=volume,src=brainwire-data,dst=/data \
  "$BRAINWIRE_IMAGE" db check demo
docker start brainwire-local
```

The `--memory` Docker limit constrains the container. Brainwire component budgets
are separate estimates; they do not prove a process RSS ceiling or no-OOM
behavior. Read [memory defaults and diagnostics](memory-defaults.md).

## Connect another application container

On the same Compose network, use `bolt://brainwire:7687`. `127.0.0.1` inside
another container points to that container, not to Brainwire. For separate
Compose projects, the [shared network overlay](../deploy/compose.shared-network.yaml)
uses an explicit external network:

```sh
docker network create brainwire-integration
BRAINWIRE_SHARED_NETWORK=brainwire-integration \
  docker compose -p brainwire-demo -f deploy/compose.demo.yaml \
  -f deploy/compose.shared-network.yaml up --build --wait --wait-timeout 900
```

Attach the consumer to that network in its own Compose configuration. The demo
is still unauthenticated; the network itself adds no authentication or encryption.
Use the [protected profiles](protected-containers.md) before sharing real data.

## Before connecting a real application

Use the [protected container setup](protected-containers.md) to mount a server
auth policy and a separate health credential; leave the development override
disabled. Keep the host listener on loopback or an explicitly trusted network.
For a shared deployment, configure native Bolt TLS or another verified encrypted
boundary. With native TLS, give the container health probe the CA bundle and
include its destination IP in the certificate SAN. The optional HAProxy overlay
encrypts the client-to-proxy connection and uses plaintext on its internal
bridge. [Protected transport](protected-transport.md)

The Compose profiles run one active database on one retained volume. They do
not provide machine-loss failover. Validate sustained memory use and recovery
with a representative workload before deploying. Start with rebuildable data
and a tested backup.

## Health checks and deployment

| Check | What it proves |
| --- | --- |
| `brainwire probe --mode handshake` | Bolt negotiation and HELLO answer; no credential or database query |
| `brainwire probe --mode live` | Negotiation and login succeed; no query |
| `brainwire probe --mode ready` | The default database serves `RETURN 1` |

The Dockerfile's built-in health check uses **handshake**. The demo Compose file
overrides it with **ready**. Configure the appropriate probe and credentials for
your deployment; a responding listener alone does not establish query readiness.
Use `--address` if the listener changes and `--timeout-ms` to bound a probe.
An `unhealthy` status does not itself restart a standalone Docker container;
`restart: unless-stopped` restarts a stopped process. Check logs and readiness
after every upgrade instead of relying only on the container being `running`.

[Docker/Compose, Kubernetes and Swarm deployment](orchestrators.md) covers the
current single-instance templates. Keep the correct persistent volume attached
to its instance. Multiple containers do not create graph replicas automatically.
The [container restart harness](../crates/server/tests/container_restart.py)
uses its own synthetic data to check retained-volume recovery; that test does
not establish machine-loss recovery.
