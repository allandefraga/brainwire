# Choose how available the database is

Most installations need one server and a backup. That is the default: with nothing set there is no
extra port, file, thread or machine. The rest is a few variables.

| | One server | A copy in a bucket | A standby | Three voters |
| --- | --- | --- | --- | --- |
| **Status** | default | in use | [experimental](standby.md) | [experimental](quorum-replication.md) |
| **Survives** | a crash or restart, if the disk survives | the loss of the machine and its disk, a wrong `DELETE` | the loss of the machine and its disk | the loss of any one machine and its disk |
| **You lose** | nothing that was confirmed | what was written since the last backup | the last commits, usually about a second | nothing that was confirmed |
| **Who acts** | the restart policy | you: restore | you: `brainwire standby promote` | nobody: another voter leads in about 2 seconds |
| **Machines** | 1 | 1 and a bucket | 2 | 3 |
| **Cost for a write** | none | none; a backup reads the disk | none; the primary keeps an hour of its log | a trip over the network and a disk sync on a second machine; one write transaction at a time, each below 1 MiB |
| **Limits** | | | no reads on the standby | [no typed properties, no full-text, vector or relationship indexes](quorum-replication.md#what-is-not-covered) |

A standby and voters copy mistakes too: a wrong `DELETE` is on all of them a moment later. Keep a
backup in every mode.

```mermaid
flowchart LR
  A["one server"] --> Q1{"may the last day<br/>be lost with the disk?"}
  Q1 -->|yes| B["daily copy<br/>in a bucket"]
  Q1 -->|no| Q2{"may a person take<br/>minutes to switch?"}
  Q2 -->|yes| C["standby"]
  Q2 -->|no| D["three voters"]
```

## Turn it on

**One server:** nothing to do. **A copy in a bucket** of S3, Google Cloud
Storage or Azure: run the helper every day, see [object storage backup](object-storage-backup.md). The server does not change.

The other two need a private port between the machines, one certificate for each machine from an
authority of your own (it names the machine, for server and client use), and one shared token in a
file. The same variables go to every machine; only what is marked differs.

**A standby**, both machines:

```sh
BRAINWIRE_AVAILABILITY_MODE=standby
BRAINWIRE_AVAILABILITY_CLUSTER_ID=graphs
BRAINWIRE_AVAILABILITY_LISTEN=0.0.0.0:19000      # only the primary opens it
BRAINWIRE_AVAILABILITY_TOKEN_FILE=/run/secrets/peer-token
BRAINWIRE_AVAILABILITY_TLS_CERT_FILE=/run/secrets/peer.crt
BRAINWIRE_AVAILABILITY_TLS_KEY_FILE=/run/secrets/peer.key
BRAINWIRE_AVAILABILITY_TLS_CA_FILE=/run/secrets/peer-ca.crt
BRAINWIRE_STANDBY_ROLE=primary                   # differs: standby on the other one
BRAINWIRE_STANDBY_PEER=db2.internal:19000        # differs: the other machine
```

Start the primary on its data as it is, and the standby with an empty data directory.

**Three voters**, all machines: the same seven `BRAINWIRE_AVAILABILITY_*` with the mode `quorum`, and

```sh
BRAINWIRE_QUORUM_NODE_ID=1                       # differs: 1, 2 or 3
# ID=HOST:PORT for the other voters, then / and HOST:PORT for the clients
BRAINWIRE_QUORUM_PEERS=1=db1.internal:19000/db1.internal:7687,2=db2.internal:19000/db2.internal:7687,3=db3.internal:19000/db3.internal:7687
```

`server.auth_file` is required, with the same policy on all three. Once on each machine run
`brainwire cluster provision`, start the three servers, then once on one of them
`brainwire cluster init --schemas schemas.json`.

To try either on one computer: [two containers](standby.md#two-containers),
[three containers](quorum-replication.md#three-containers). For Kubernetes there is a
[manifest of three voters](../deploy/kubernetes-quorum/README.md); it was **not run on a cluster**.

## Ask how it is

`brainwire status` works in every mode, with the variables of the server beside it. It fails when
something needs a hand, and says what to do; `--json` is for scripts.

```console
$ brainwire status
mode         quorum
this server  voter 1 of "graphs"
health       degraded: needs a hand before the next fault
leader       voter 2

VOTER  STATE              BEHIND  ADDRESS
1      follower                0  db1.internal:19000
2      leader                  0  db2.internal:19000
3      no answer               -  db3.internal:19000

problem      voter 3 does not answer
next         start voter 3, or see whether its address is reached from here. If its disk is lost: `brainwire cluster replace` there, on an empty data directory
```

**BEHIND** counts operations that this copy lacks. The primary of a pair does not know how far
behind its standby is: ask on the standby's machine.

## Go from one to the next, and back

| From | To | How | Clients wait |
| --- | --- | --- | --- |
| one server | a standby | set the variables, restart it as the primary, start the empty standby | for one restart |
| a standby | one server | stop the standby, take the variables away from the primary, restart it | for one restart |
| one server | three voters | stop it, `brainwire cluster provision --from DATA_DIR` on each machine, start, `cluster init` with the file it wrote: [how](quorum-replication.md#start-with-a-large-first-load) | while the data is copied |
| three voters | one server | stop the writers, wait until `brainwire status` shows 0 behind, stop all three, move the graph directories of one voter to a new data directory, start there without the variables | while the files move |
| a standby | three voters, or back | through one server | both of the above |

Make a [checkpoint](checkpoints.md) before each of these.

## Settings

The rules are those of every setting: a variable wins over `brainwire.toml`, where the same names
are the sections `[availability]`, `[standby]` and `[quorum]`. `brainwire config show` tells each
value and where it came from; the ones below appear when a mode is on. A setting of a mode that is
not on stops the start, and so does a missing one.

| Variable | Default | Meaning |
| --- | --- | --- |
| `BRAINWIRE_AVAILABILITY_MODE` | `off` | `off`, `standby` or `quorum` |
| `BRAINWIRE_AVAILABILITY_CLUSTER_ID` | | A name of yours, the same on all machines |
| `BRAINWIRE_AVAILABILITY_LISTEN` | | `IP:PORT` for the other machines, never for clients |
| `BRAINWIRE_AVAILABILITY_TOKEN_FILE` | | The shared token: 32 to 256 characters, mode 0400, 0600, 0440 or 0640 |
| `BRAINWIRE_AVAILABILITY_TLS_CERT_FILE`, `_TLS_KEY_FILE`, `_TLS_CA_FILE` | | All three, or none on loopback |
| `BRAINWIRE_STANDBY_ROLE` | | `primary` or `standby` |
| `BRAINWIRE_STANDBY_PEER` | | `HOST:PORT` of the other server |
| `BRAINWIRE_STANDBY_RETENTION_SECS` | 3600 | How long the primary keeps its log for a standby that is away |
| `BRAINWIRE_STANDBY_MIN_FREE` | `10GiB` | Free disk below which kept log files go and no whole copy is made |
| `BRAINWIRE_STANDBY_CHECK_MIB_PER_SEC` | 4 | How fast both sides are compared; 0 is never |
| `BRAINWIRE_QUORUM_NODE_ID` | | 1, 2 or 3, or a pod name: `brainwire-0` is voter 1 |
| `BRAINWIRE_QUORUM_PEERS` | | The three voters, as above; the same on all three |
| `BRAINWIRE_QUORUM_MAX_LOG` | `1GiB` | [Size of the log](quorum-replication.md#the-log-snapshots-and-request-outcomes), 1 MiB to 64 GiB |
| `BRAINWIRE_QUORUM_HEARTBEAT_MS` | 100 | How often the leader says that it is there, 50 to 5000 |
| `BRAINWIRE_QUORUM_ELECTION_TIMEOUT_MS` | 500 | Silence after which a voter wants to lead; at least 3 heartbeats, 30000 at most |
| `BRAINWIRE_QUORUM_HAND_OVER_MS` | 3000 | How long a leader that stops waits for the next one; at least 4 election timeouts, 120000 at most |

Raise the three times together when the machines are far apart or often stall; a lost leader is
then noticed later. They may differ between voters while you restart them one at a time.

The files of `--standby-config` and `--cluster-config` still work and give the same settings. If
such a file and a variable disagree, the start fails and names both.
