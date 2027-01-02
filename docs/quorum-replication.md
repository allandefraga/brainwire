# Static three-voter quorum replication

Brainwire has an opt-in OpenRaft group for the whole database instance. Exactly
three fixed voters each retain an independent RocksDB consensus store and all
named graphs. A majority of two can commit; one remaining voter cannot serve
quorum-authorized transactions. This is replication of the whole instance,
not graph sharding or distributed query execution. It is still experimental: see
[what is not covered](#what-is-not-covered).

| Situation | What happens |
| --- | --- |
| The leader dies | Another voter leads after 1.5 to 2 seconds. Drivers with a `neo4j://` address and managed transactions go on by themselves |
| The leader is stopped with SIGTERM | It ends the running write and names the next leader, about 1 second |
| A voter was away for long | It takes the log, or a copy of the leader when the log no longer reaches back |
| A voter lost its disk | `cluster replace` on an empty volume |
| Two voters are away | No reads and no writes until one is back |

To choose between this and a simpler setup, or to set it up with variables and no file, read
[how available the database is](availability.md). `brainwire status` says how the group is and
what to do next.

The native operations below are a local three-process pilot with a `cluster.toml` for each voter.
The commands also run without `--cluster-config`: then they take the
[`BRAINWIRE_AVAILABILITY_*` and `BRAINWIRE_QUORUM_*` variables](availability.md#settings), as `serve` does.
[Three containers](#three-containers) run on one host, and a
[Kubernetes manifest](../deploy/kubernetes-quorum/README.md) was rendered but not run on a cluster.
There is no Swarm profile.
Use independent persistent volumes when packaging these processes yourself.
Each private peer listener needs a fixed nonzero port matching the intended
network routing. Port `0` is rejected because an ephemeral port cannot be
reliably reached through the configured static peer endpoints.
Advertised peer addresses must be unicast destinations. Wildcard addresses
(`0.0.0.0`, `::`) are for binding listeners. Multicast IPs and the IPv4 limited
broadcast address are also rejected as peer destinations. DNS endpoints are syntax-checked; reachability and DNS
resolution still need verification in the deployment network.
Without `serve --cluster-config` and `BRAINWIRE_AVAILABILITY_MODE` a server is standalone.

## Provision once, then start

Build the binary from the repository root:

```sh
cargo build --release --locked -p brainwire-server
```

Choose fresh paths and unused ports. The following creates configuration and
private credentials beside three initially empty data roots. Existing
`BRAINWIRE_SERVER_*` and `BRAINWIRE_MEMORY_*` environment overrides take
precedence over TOML; remove conflicting overrides before this example.

```sh
umask 077
bw_demo_root=/tmp/brainwire-quorum-demo
mkdir -m 700 "$bw_demo_root"
python3 -m examples.python.create_service_tokens "$bw_demo_root/auth" --graph tickets --include-observer
openssl rand -hex 32 > "$bw_demo_root/peer-token"

for i in 1 2 3; do
  mkdir "$bw_demo_root/node$i"
  cat > "$bw_demo_root/node$i/server.toml" <<EOF_SERVER
[server]
listen = "127.0.0.1:$((17680+i))"
data_dir = "$bw_demo_root/node$i/data"
default_database = "tickets"
auth_file = "$bw_demo_root/auth/policy.json"
max_message = "8MiB"
max_decoded_message = "16MiB"
io_timeout_ms = 300000
query_timeout_ms = 10000
[memory]
cache = "64MiB"
memtables = "16MiB"
query = "64MiB"
EOF_SERVER
  cat > "$bw_demo_root/node$i/cluster.toml" <<EOF_CLUSTER
node_id = $i
cluster_id = "brainwire-quorum-demo"
listen = "127.0.0.1:$((19000+i))"
token_file = "$bw_demo_root/peer-token"
max_log_bytes = 1073741824
[[peers]]
id = 1
address = "127.0.0.1:19001"
bolt_address = "127.0.0.1:17681"
[[peers]]
id = 2
address = "127.0.0.1:19002"
bolt_address = "127.0.0.1:17682"
[[peers]]
id = 3
address = "127.0.0.1:19003"
bolt_address = "127.0.0.1:17683"
EOF_CLUSTER
  ./target/release/brainwire cluster --cluster-config "$bw_demo_root/node$i/cluster.toml" \
    provision --config "$bw_demo_root/node$i/server.toml"
done
```

`bolt_address` is where clients reach that voter's Bolt listener. It is optional:
give one to every voter or to none, the same on all three. It can be added or
changed later with a restart.

Provision is a one-time operation on an empty independent root. It records the
cluster ID, voter ID, fixed peer map and consensus database. Ordinary `serve`
requires this retained identity and consensus store; it never provisions a
missing voter automatically. Do not run standalone `db create` against these roots.
All voters need `server.auth_file`; use the same principal IDs and graph grants
on each replica. The peer token is separate from Bolt service credentials.
On Unix, its file must use mode `0400`, `0600`, `0440` or `0640`; for a local
file, run `chmod 600 "$bw_demo_root/peer-token"`. Group-readable modes are for
mounted secrets: anyone in that group can use this administrative peer token.
File modes do not check ownership, directory access or extended ACLs. Protect the
parent directories and secret mounts as well.

In three terminals, run the following with `i` set to 1, 2 and 3 respectively:

```sh
bw_demo_root=/tmp/brainwire-quorum-demo
i=1
./target/release/brainwire serve --config "$bw_demo_root/node$i/server.toml" \
  --cluster-config "$bw_demo_root/node$i/cluster.toml"
```

Create the graph-name-to-ontology JSON map, then initialize the group and commit
its initial schemas. The registry accepts 1–64 named graphs and at most 1 MiB of
schemas; the serialized replicated command must also fit its 2 MiB limit.

```sh
python3 - <<'PY' > /tmp/brainwire-quorum-demo/schemas.json
import json
from pathlib import Path
print(json.dumps({"tickets": json.loads(Path("examples/source_ingestion/ontology.json").read_text())}))
PY
./target/release/brainwire cluster --cluster-config "$bw_demo_root/node1/cluster.toml" \
  init --schemas "$bw_demo_root/schemas.json" --request-id initial-tickets
```

`init` initializes the exact configured voters, then proposes Bootstrap. Keep
its request ID if the reply is lost. Graph creation happens only through committed
commands. There is no graph drop.

### Change an ontology

```sh
./target/release/brainwire cluster --cluster-config "$bw_demo_root/node1/cluster.toml" \
  ontology --graph tickets --ontology new-ontology.json --request-id tickets-2
```

It follows the rules of `db apply-ontology` on a standalone server: labels, properties and
relationship types are added, and an index that the file does not name goes, unless
`CREATE INDEX` made it before a first load. All voters apply it as one log entry, together with the next
revision of the graph. A write that began before it is refused once as a conflict, which
drivers retry, so no row misses a new index. If the reply is lost, repeat the command with
the same request ID: it is applied once.

The leader tries the change first and says why it refuses one:

- an index with more than 100,000 entries, or one that takes it over 2 seconds to build. A
  standalone server builds these in the background; here reads and writes wait meanwhile;
- typed properties and full-text indexes.

An index made here has the form of every index of a cluster graph: infinite numbers and list
elements have no entries in it, unlike one of a standalone server.

Over Bolt, `CALL db.createLabel` and `CALL db.createRelationshipType` work as on a
standalone server. `CREATE INDEX`, `DROP INDEX` and `db.dropProperty` are refused.
After a change, `cluster init` or `cluster create` with the first ontology and a new
request ID answers with a conflict.

### Start with a large first load

One replicated write is below 1 MiB, so load a lot of data into a standalone
server first (for example with [bulk load](online-bulk-load.md)), stop it,
and start every voter from that one data directory:

```sh
./target/release/brainwire cluster --cluster-config "$bw_demo_root/node$i/cluster.toml" \
  provision --config "$bw_demo_root/node$i/server.toml" --from /path/to/standalone/data
```

Do this for the three voters, with the same directory or an exact copy of it.
Provisioning checks each graph and writes its digest and catalog to
`.brainwire-seeds.json` in the voter's data directory. Give that file to
`cluster init --schemas`. The digest is part of the first command: a voter that
holds other data stops instead of joining; replace it as one that lost its disk.
The leader refuses an `init` or `create` that names such a graph with a plain
ontology instead, because that would hide that two voters hold different rows.
Graphs with typed properties, full-text, vector or relationship indexes are refused.

## Status, graph creation and request outcomes

```sh
./target/release/brainwire cluster --cluster-config "$bw_demo_root/node1/cluster.toml" status
./target/release/brainwire cluster --cluster-config "$bw_demo_root/node2/cluster.toml" status
./target/release/brainwire cluster --cluster-config "$bw_demo_root/node3/cluster.toml" status
./target/release/brainwire cluster --cluster-config "$bw_demo_root/node1/cluster.toml" \
  create --graph research --ontology examples/source_ingestion/ontology.json --request-id create-research
./target/release/brainwire cluster --cluster-config "$bw_demo_root/node1/cluster.toml" \
  request --id initial-tickets
```

`cluster inspect` samples every configured voter directly in one command:

```sh
./target/release/brainwire cluster --cluster-config "$bw_demo_root/node1/cluster.toml" inspect
```

Its JSON includes individual statuses and per-peer `response_time_ms` elapsed RPC
attempt times (round-trip time when the peer responds), `complete`, `all_initialized`,
`retained_log_cap_agreement` and `configured_log_cap_agreement`. Unavailable or
invalid peers remain explicit entries; incomplete samples report unknown cap
agreement as `null`. Incomplete/running-false samples or differing capacities
exit nonzero after printing the diagnostic report. An uninitialized group can
produce complete samples with `all_initialized=false`. All three peer requests run
concurrently, each with its own bounded request deadline; a slow or unavailable
voter does not postpone contacting the others. Report entries remain ordered by
voter ID regardless of response order. Independent status samples do not
prove quorum or readiness for the next write; transaction barriers remain authoritative.

Probe and inspect reports also include `retained_log_capacity`: `normal`,
`warning` at 80%, `critical` at 95%, or `unknown` when the sample cannot be
validated. It describes the configured retained Raft log cap, not free disk
space. The warning is advisory: it neither reserves capacity nor guarantees the
next write will fit; see [how the log is kept short](#the-log-snapshots-and-request-outcomes).
The cap counts serialized retained log entries, not the RocksDB directory: the
request outcomes, WAL, metadata, compaction overhead and filesystem use
need additional disk space. Monitor actual disk usage as well as the log
capacity. Startup validates the retained entries and request outcomes, so recovery
time grows with both.
When all three initialized voters report committed and applied indexes,
`replication_progress` shows the sampled min/max/spread and each voter's lag
behind the highest sampled index. These requests run concurrently but are not
an atomic snapshot, so transient differences can reflect timing; missing indexes
or incomplete membership make the progress summary `null`.

For example, a healthy three-voter sample can report:

```json
{
  "replication_progress": {
    "basis": "concurrent independent samples; not an atomic snapshot or readiness proof",
    "committed_index": {"min": 512, "max": 512, "spread": 0},
    "applied_index": {"min": 512, "max": 512, "spread": 0}
  },
  "members": [
    {"node_id": 1, "committed_index_lag": 0, "applied_index_lag": 0},
    {"node_id": 2, "committed_index_lag": 0, "applied_index_lag": 0},
    {"node_id": 3, "committed_index_lag": 0, "applied_index_lag": 0}
  ]
}
```

Treat a nonzero spread as a diagnostic signal, not a routing decision: repeat
the inspection to see whether the follower catches up. Use the local readiness
probe on the intended write leader for the actual quorum read barrier; it is
the transaction barrier, not the sampled indexes, that decides whether the
leader can serve a linearizable operation.

Status is local diagnostic telemetry: leader, term, membership, last log,
committed/applied progress, retained log bytes, configured byte cap, remaining
log bytes and running state. A stopped Raft node also reports the stable
`running_issue` category `storage_error`, `panic` or `stopped`; the response never
includes the underlying fatal message or storage path. Older voters without
this optional field remain readable. Status is not a quorum health proof. Graph
creation follows the leader; accessing a new graph also requires explicit
grants in the Bolt policy on every voter and a server
restart to reload that policy. Private cluster controls use the peer secret,
not the Bolt reader token; protect access as administrative authority.

Raft-specific local probes keep followers alive without routing user traffic to them:

```sh
./target/release/brainwire cluster --cluster-config "$bw_demo_root/node1/cluster.toml" probe --kind liveness
./target/release/brainwire cluster --cluster-config "$bw_demo_root/node1/cluster.toml" probe --kind readiness
```

Liveness samples only the addressed member's identity and running state; followers
and uninitialized members can be live. Readiness additionally requires that this
member is the initialized local leader and completes a quorum read barrier. It
never follows a leader redirect, so a follower cannot be marked ready via another
member. Failure prints a redacted diagnostic JSON and exits nonzero.
Readiness is a momentary Raft-only sample, not a test of graph availability, Bolt
permissions or future write capacity. Leadership can change immediately afterward.
For a stopped node, readiness maps the same categories to `fatal_storage_error`,
`raft_panicked` or `raft_stopped` while keeping details redacted.
Allow up to 5 seconds for liveness and 10 seconds for readiness; configure an
external probe timeout accordingly.

Request lookup follows the leader and uses a quorum barrier before returning a
cached reply or absence. An unavailable quorum gives an error rather than an
authoritative “not found.” An identical committed command returns its original
reply; reusing its request ID for different content returns Conflict.

## Python writes and uncertain commits

Use a `neo4j://` address of any voter, the existing Python driver
and [file credentials](bolt-auth.md). With `bolt_address` in the cluster file each
voter answers the driver with the current leader, which takes all reads and
writes, and with all three voters as routers. When the leader changes, a managed
transaction (`execute_write`, `execute_read`) gets an error that the driver
retries by itself on the next leader; the application sees a pause. Without
`bolt_address` a follower gives out no routing table and the driver tries the
other addresses it was given. A `bolt://` address goes to one voter only.

Every transaction begins after a leader quorum read
barrier; an existing transaction reads its own snapshot. Followers and isolated
leaders reject new transactions rather than serve stale reads.

A COMMIT whose leader was lost can have either end. The voter that took it asks
the next leader and tells the client: committed, or not applied, which the driver
retries. Two cases stay unknown and are never retried by a driver: the process that
took the COMMIT died (the driver raises an incomplete commit, also for a read), or
no leader was found within 15 seconds (`CommitOutcomeUnknown`). For those, use a
request ID.

Use explicit transaction metadata for a stable write identity. The Python driver
encodes `metadata` as Bolt `tx_metadata`. Generate the seed once per logical
operation and retain it in your application before attempting the transaction:

```sh
export BRAINWIRE_BOLT_AUTH_FILE="$bw_demo_root/auth/writer.json"
```

```python
import hashlib
import json
import uuid
from brainwire import connect
from examples.python.connection import auth_from_env

seed = "ticket-create-" + uuid.uuid4().hex  # Persist once; reuse after an uncertain outcome.
request_key = hashlib.sha256(json.dumps(
    ["brainwire-quorum-demo", "tickets", "writer", seed],
    ensure_ascii=False, separators=(",", ":"),
).encode()).hexdigest()
print("Durable request key:", request_key)

with connect("neo4j://127.0.0.1:17681", "tickets", auth=auth_from_env(),
                          liveness_check_timeout=30) as graph:
    driver = graph.driver
    with driver.session(database="tickets") as session:
        with session.begin_transaction(metadata={"brainwire_request_id": seed}) as tx:
            tx.run("CREATE (t:Ticket {entity_id:$id, subject:$subject})",
                   id="synthetic-ticket-1", subject="Quorum pilot").consume()
            tx.commit()
```

The effective request key is SHA-256 of the compact UTF-8 JSON array
`[cluster_id, graph_name, authenticated_principal_id, seed]`. The example's
principal is `writer`; use your actual authenticated ID. Seeds accept 1–128 ASCII
letters/digits or the punctuation `-`, `_`, `:`, `.`; spaces are rejected. Control `init`/`create` request IDs are used directly.

After an unknown outcome, inspect the effective key with
`cluster request --id YOUR_PRINTED_KEY`. `Lookup` containing `Applied` means the
write committed; a repeat BEGIN with the same key reports
`RequestAlreadyCommitted` before rerunning any Cypher. `Conflict` means that
request was rejected. A quorum-authoritative absence permits retrying the same
logical operation with the retained seed. Absence means not applied at that read
point; a pending proposal can still commit. Never blindly assign a new seed after
a lost acknowledgement: that would be a different operation. Default automatic
UUIDs do not provide an application-retained retry identity.

Replicated physical write batches are bounded below 1 MiB (256 bytes reserved
for internal metadata), and their JSON command encoding is capped at 2 MiB;
encoding can reject a batch that fits the first limit. Use bounded imports and
reduce batch size on an argument-limit error. There is one admitted writable
transaction per leader process, held until commit/rollback; close transactions
promptly. Read [connection limits](connection-limits.md) for client deadlines.

## Peer TLS, retained volumes and recovery boundaries

A voter refuses to open a store with unreadable persisted vote metadata. The
original bytes are retained; this does not repair corruption or detect every
semantically invalid or missing vote.

Accepted and outbound Raft peer sockets enable `TCP_NODELAY` to reduce delays
between small frame writes. This does not eliminate network delays or guarantee
quorum availability.

Each peer listener also caps the aggregate requested capacity for inbound
encoded frame bodies at 16 MiB. Capacity is acquired as body bytes arrive, not
from an untrusted length header; overloaded connections are closed promptly.
This bounds that buffer class, not decoded RPCs, allocator overhead, all network
memory or process RSS. Large concurrent legitimate RPCs may also be refused;
continuous overload can still prevent quorum progress. The wire format is
unchanged, and normal Raft retries still apply.

The Raft log rejects a nonzero first index and leader-identity regressions
before writing the batch, including a lower node ID in the same term. Recovery
rejects an existing log that violates this ordering rather than repairing it.
Commit markers must also match a retained log entry and cannot move backwards
or be cleared after a commit; invalid updates are rejected before persistence.
Persisted votes likewise cannot regress under the configured OpenRaft vote
ordering; repeated votes remain valid. This protects new writes and does not
repair an already damaged vote.
Before applying a batch to the graph, a voter also validates every entry's
sequence, leader order and command shape. A malformed later entry therefore
does not apply an earlier entry in that batch. An application or I/O failure
after validation can still interrupt application; recovery and the durable
request ledger remain necessary. This is not batch-wide transactional atomicity.
Normal commands are also validated before appending to the Raft log and when
reopening retained entries. A malformed command refuses the append or startup;
it is not repaired automatically. Validation adds work on both paths.
When materializing a committed graph, a pre-existing catalog must match its
committed schema before the graph registry is published. A mismatch stops
application and needs investigation; the server does not replace or repair it.
Command-size validation stops serializing once the 2 MiB limit is exceeded,
and request digests are computed incrementally without a full JSON copy. The
serialized bytes and SHA-256 request identity remain compatible with previous
versions; other transport and storage allocations remain outside this change.
These checks do not repair an already corrupt log.

Plaintext peer transport is permitted only on loopback. Non-loopback listener
or peer addresses require mutual TLS, a shared private peer token, and a CA trusted
by all voters. Add this to each cluster TOML using that voter's own certificate:

```toml
[tls]
cert = "/run/secrets/voter1-chain.pem"
key = "/run/secrets/voter1-key.pem"
ca = "/run/secrets/peer-ca.pem"
```

Certificates must support server and client authentication. Each certificate's
SAN must match its configured peer hostname/IP: receivers verify the presented
certificate against the authenticated sender's fixed peer address, and clients
verify the destination address. Use distinct stable peer names. The shared token
file accepts 32–256 ASCII token characters; keep keys and tokens private. This
secures the peer plane. Configure the Bolt listener and client trust separately
for application traffic. [Protected Bolt transport](protected-transport.md)

Voters reuse authenticated peer connections for Raft replication and votes
(up to 8 idle per peer, reused within 10 s; a server keeps an authenticated
connection open 30 s for its next request). Each request is still authenticated
and, with TLS, certificate-checked. Earlier builds opened one connection per
RPC; sustained writes then exhausted local ports and broke quorum reads
([diagnosis](../benchmarks/archive/2026-10-15-quorum-write/README.md)). A voter that still
closes after one request keeps working through a single fresh-connection retry.

Mount and retain the **whole** `server.data_dir` for each voter: its identity file,
consensus RocksDB, committed graph registry, every graph RocksDB and application
ledgers. Give each voter its own volume; never share a RocksDB directory. Restart
with the same complete retained volume, cluster/node IDs and peer map. A missing
identity, consensus store, committed registry or graph/catalog fails startup.
Stopping a container or losing a process is different from losing its voter disk.

Never copy another voter's directory by hand, roll one voter's disk back to an
old snapshot, or run two servers under one voter ID. Restoring a temporarily
unmounted original volume is a normal restart.

### The log, snapshots and request outcomes

Each voter removes applied entries from its log once it holds more than half of
`max_log_bytes` (1 MiB–64 GiB, 1 GiB by default), down to a quarter. The leader
keeps what a voter still needs up to three quarters. A voter that needs older
entries copies the leader: files of a checkpoint of its graphs and consensus
state, with a digest for each file. It verifies them, closes its graphs, swaps
the directories and goes on with the log. A stop at any point continues or starts
over at the next start. Writes go on meanwhile.

Consequences for sizing:

- `max_log_bytes` should hold more than twice what is written while one copy of the
  data travels between two voters. With less, the copied voter needs another copy.
- A copy needs free space for the whole data on the receiving voter, next to its
  old data, and on the leader the files that compaction replaces meanwhile.
- When a log is full the leader lets writes wait up to 10 seconds, then refuses them
  as not applied, which drivers retry. One entry (up to 4 MiB) can pass the limit.
- A transaction that a former leader still has open delays the swap; after 30
  seconds that voter stops with a storage error and finishes at its next start.

A request ID is remembered for the next **1,000,000 log entries** (a write is one
entry). Within that window the same ID never applies twice, also across leader
changes, copies and replaced voters. After it, the ID is new: do not repeat a
write with an old seed later than that. An outcome takes about 300 bytes of
disk, so all of them up to about 300 MB.

### Replace a voter that lost its disk

With an empty volume mounted, the same configuration files and both other voters
running, run on the lost voter:

```sh
./target/release/brainwire cluster --cluster-config "$bw_demo_root/node$i/cluster.toml" \
  replace --config "$bw_demo_root/node$i/server.toml"
```

Then start it as usual. The command copies the leader, verifies the digests,
opens every graph, and writes the voter's identity last; until then `serve`
refuses the directory, so the voter cannot vote before it holds everything it may
have promised. It refuses a data directory with data, and it refuses while a
server still answers under this voter's ID or while the two others do not agree on
a leader. Stopped halfway, run it again. **Make sure that the old server cannot come
back with its old disk:** one that is cut off, not dead, looks the same from here.

### Upgrade

Stop all three voters, then start all three with the new version; this was tested
once from 0.45.0. Voters of different versions together were not tested: an earlier one cannot copy a leader and
does not forget request outcomes at the same entry. Do not go back afterwards: earlier
versions do not open a log that was cut.

Query allocation budgets are not a promise
about replication/RocksDB process RSS.

On SIGTERM a leader lets the running write end, asks a voter with the whole log to
take over and waits for it (`hand_over_ms`, 3 seconds at most by default), then drains its client
sessions for `server.shutdown_grace_ms`. New transactions wait meanwhile and go to
the next leader. Stop **all three servers** before an offline audit, then run for
each voter:

```sh
for i in 1 2 3; do
  ./target/release/brainwire cluster --cluster-config "$bw_demo_root/node$i/cluster.toml" \
    audit --config "$bw_demo_root/node$i/server.toml"
done
```

Audit reports per-graph logical digests and apply revisions. Compare replicas
once acknowledged writes have caught up.

## Three containers

[`compose.quorum.yaml`](../deploy/compose.quorum.yaml) starts three voters on one host, each
with its container, volume and certificate. [`quorum_files.sh`](../deploy/quorum_files.sh)
writes an `.env` file, a throwaway certificate authority that ends after 30 days, and
the login tokens. It needs `openssl` and Python. Every setting is a variable; there is no TOML. Three voters on one host survive a lost
process or volume, not a lost host.

```sh
sh deploy/quorum_files.sh ./quorum-files tickets
quorum() { docker compose --env-file quorum-files/.env -f deploy/compose.quorum.yaml "$@"; }
quorum build voter1
for i in 1 2 3; do quorum run --rm --no-deps voter$i cluster provision; done
quorum up -d
```

Put the graph-name-to-ontology map in `quorum-files/voter1/schemas.json`, then:

```sh
quorum exec voter1 brainwire cluster init --schemas /etc/brainwire/schemas.json --request-id init-1
quorum exec voter1 brainwire status
```

The login is in `quorum-files/auth/writer.json`, and the voters answer on ports 17681 to
17683 of the host. If you give the Python driver a `resolver` to name all three, let it expand
only the first address: the driver also asks it for the leader's, and would reach a follower. To change a setting, such as
`BRAINWIRE_QUORUM_MAX_LOG`, write it to `quorum-files/.env`, run
`quorum up -d --no-deps voter1`, wait until `brainwire status` is healthy, and go on with the
next voter. After a lost volume,
run `cluster replace` in place of `provision` for that voter while the other two run, then
start it.

## What was tested

[`quorum_replication.py`](../crates/server/tests/quorum_replication.py) runs three
processes on one machine. `--chaos N` adds N rounds of faults under a writer and a
reader that never stop, with a log limit of 2 MiB: SIGKILL of the leader, a leader
cut off for 4 seconds, SIGTERM of the leader, a voter away until the log was cut and killed
three times while it copies, and a voter whose disk is removed. An ontology change runs
alone and during most of these faults. It then checks that
no acknowledged write is lost, none is applied twice, no read is older than an
acknowledged write, the three digests are equal, and a principal with node
permissions gets the same rows and shown IDs whichever voter leads.

Three runs of four rounds on 27 December 2026 (debug build, macOS, a machine busy with
other work): 7,656 acknowledged writes, 19,730 reads, 39 snapshots begun, and every
check passed. The pause is the longest time between two acknowledged writes of
one Python client with `execute_write`, which includes the driver's own wait of
about a second before it tries again.

| Fault | Times | Median of each run | Worst |
| --- | --- | --- | --- |
| Leader killed with SIGKILL | 12 | 3.1–3.2 s | 6.2 s |
| Leader lost with its disk | 6 | 3.0–3.2 s | 3.5 s |
| Leader cut off for 4 s | 12 | 5.2–6.1 s | 6.8 s |
| Leader stopped with SIGTERM | 12 | 2.0–2.2 s | 2.2 s |
| A voter copies the leader | 24 | 0.1–0.2 s | 0.2 s |

Of the 18 kills of a leader, 14 hit a COMMIT, whose outcome its client could not know.

Ontology changes joined the faults later that day: two runs of two rounds, 3,542
acknowledged writes and 20 changes, some asked for again after a lost answer. Each
change was applied once, and a change that hit no other fault paused writes for up to
1.3 s, mostly the driver's wait after the conflict.

[`quorum_containers.py`](../crates/server/tests/quorum_containers.py) does the same with
[three containers](#three-containers) of 1 GiB: under a writer it changes the ontology,
kills the leader's container twice, removes the volume of a leader and replaces the voter,
and recreates all three with a new setting. In two runs no acknowledged write of
1,435 was lost or applied twice, and the longest pause was 4.7 s. Since then the containers take
every setting from variables, and it passed again.

On 30 December the test gained a network cut: the leader's container leaves the network for 8
seconds, the other two choose a leader, and the old one stops leading and then follows. No
acknowledged write of 1,106 was lost or applied twice. A client that is connected to the leader when
its network goes away waits for its own connection to fail: its longest pause was 13 s, against 3 s
for a killed leader, whose connections close at once.

The containers of the [Kubernetes manifest](../deploy/kubernetes-quorum/README.md), with its
variables, mounts, probes and waiting step, ran once in plain Docker: three voters were
provisioned, one lost its volume and was replaced. No Kubernetes was involved.

## What is not covered

- Everything above ran on one machine, over loopback or a container network: no real
  network, no power loss, no slow or full disk, no clock trouble, no test over days.
- Graphs of up to 3 GB per voter, and copies only over the network of one machine. With
  three voters on one disk, writes paused for up to 4 s while a voter copied 2.7 GB and
  caught up; the cause was not found.
- Always three fixed voters: no adding, removing or readdressing.
- No graph drop, typed properties, or full-text, vector and relationship indexes on a
  cluster graph, and no new index above the limits of
  [an ontology change](#change-an-ontology).
- One write transaction at a time, each below 1 MiB. All reads go to the leader.
- An outcome stays unknown when the leader's process dies during a COMMIT.
- No profile with three voters on three hosts, and none for Kubernetes or Swarm.

## Startup validation

Each voter checks persisted request-ledger encodings and its initialization
marker before opening for service. A malformed record stops startup instead of
being used later during recovery. Existing stores without the optional marker
remain supported. This check does not authenticate otherwise valid data or
qualify failover across machines.
