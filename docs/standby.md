# Experimental standby server

A second Brainwire server keeps a copy of every stored graph close behind the first, over the
network. When the first is lost, a person or their orchestrator makes the second the primary. It is
**experimental and off by default**, and **nothing fails over by itself**: no third machine watches
the two, so no program here can tell a dead primary from a cut cable.

It is asynchronous: a commit is acknowledged before the copy has it, so losing the primary loses
the last commits that had not been copied, also those that clients were told of. A copy also
repeats mistakes: a wrong `DELETE` reaches it, so it does not replace
[checkpoints](checkpoints.md).

```mermaid
flowchart LR
  A[applications] -->|Bolt| P
  subgraph M1["machine 1"]
    P["primary<br/>serves queries"] --- D1[("graphs and<br/>kept log files")]
  end
  subgraph M2["machine 2"]
    S["standby<br/>answers no query"] --- D2[("copies")]
  end
  S -->|"asks: what changed? records, copies, checks<br/>mutual TLS and a token"| P
```

The standby asks for everything; the primary only answers. No commit waits for the standby, and a
standby that is slow, hung or gone costs the primary nothing but the log files it keeps for it.

To choose between this and another setup, read [how available the database is](availability.md).

## Set it up

You need two machines with the same release, a certificate for each signed by an authority of your
own (each names its host, for server and client use), and one shared token of 32 to 256 characters
in a file with mode 0400, 0600, 0440 or 0640.

The settings are [variables](availability.md#turn-it-on), and only `BRAINWIRE_STANDBY_ROLE` and
`BRAINWIRE_STANDBY_PEER` differ between the two machines. Then no command below needs
`--standby-config`. They can also stay in a file for each role, as in the rest of this page.

`primary.toml` on the first machine:

```toml
role = "primary"
cluster_id = "graphs"
listen = "0.0.0.0:7690"
peer = "db2.internal:7690"          # the other server; its certificate must name this host
token_file = "/run/secrets/standby-token"

[tls]
cert = "/run/secrets/db1.crt"
key = "/run/secrets/db1.key"
ca = "/run/secrets/ca.crt"
```

`standby.toml` on the second:

```toml
role = "standby"
cluster_id = "graphs"
peer = "db1.internal:7690"          # the primary: whom it calls
token_file = "/run/secrets/standby-token"

[tls]
cert = "/run/secrets/db2.crt"
key = "/run/secrets/db2.key"
ca = "/run/secrets/ca.crt"
```

Then `brainwire serve --standby-config primary.toml` and, with an **empty data directory**,
`brainwire serve --standby-config standby.toml`. The usual `brainwire.toml` and environment apply
to both.

| Setting | Side | Default | Meaning |
| --- | --- | --- | --- |
| `retention_secs` | primary | 3600 | How long flushed log files are kept for a standby that is away. After that it copies the graph again |
| `min_free` | both | `"10GiB"` | Free disk below which kept log files go, and no whole copy is made or received |
| `check_mib_per_sec` | standby | 4 | How fast the content of both sides is compared; 0 is never |

Without `[tls]` both sides refuse any address but this machine's own. A changed certificate or
token needs a restart of that server. Leave the port of `listen` closed to everyone but the
standby: whoever reaches it still needs the token **and** a trusted certificate.

The primary calls `peer`, too: every 5 seconds, and once before it opens its graphs. Only a
promoted server answers there ([the fence](#the-fence)). So write down now, on each machine, the
other role's file as well: the same names and secrets, with `listen` on the primary's. With
variables only the role changes, since a standby may have a `listen` and does not open it.

### Two containers

[`compose.standby.yaml`](../deploy/compose.standby.yaml) starts a primary and its standby on one
computer, for a trial. [`quorum_files.sh`](../deploy/quorum_files.sh) writes an `.env` file,
certificates that end after 30 days and the login tokens; it needs `openssl` and Python.

```sh
sh deploy/quorum_files.sh ./pair-files tickets server1 server2
pair() { docker compose --env-file pair-files/.env -f deploy/compose.standby.yaml "$@"; }
pair up -d --build
pair exec server2 brainwire status
```

The login is in `pair-files/auth/writer.json`, and the primary answers on port 17691 of the host. To
make the other one the primary:

```sh
pair stop server1 && pair stop server2
pair run --rm --no-deps server2 standby promote
printf 'SERVER1_ROLE=standby\nSERVER2_ROLE=primary\n' >> pair-files/.env
pair up -d --no-deps server2                       # answers on port 17692
```

`server1` comes back as the standby once its volume is empty.

## Watch it

`brainwire status` says whether the pair is healthy and what to do next. In more detail,
`brainwire standby status` on the standby's machine, with the same configuration, says what the
running server last wrote. It fails when the server is not running or not connected; `--json` is
for scripts.

```text
standby 0.46.0 at epoch 1, other side 0.46.0, last contact 0.4 s ago
copies made 2, compared 812 MiB, differences found 0
GRAPH                            STATE        OPERATIONS        LAG
default                          following             0      0.4 s
orders                           following            31      0.5 s
```

**LAG** is an age: the copy has every commit that the primary had made by then. It counts on the
standby's own clock, and it keeps growing while there is no connection, because nobody can know
what the primary commits meanwhile. **OPERATIONS** is how many the copy lacks of those it knows of.

| State | Meaning |
| --- | --- |
| `following` | The copy takes the primary's log |
| `copying` | A whole copy arrives; an earlier copy stays until the new one is complete |
| `waiting` | The graph cannot be read on the primary now: it is damaged there, or a bulk load is being published |
| `failing` | The reason is shown, and it is tried again within 30 seconds |

With `server.metrics_listen` both sides also report the `brainwire_standby_*`
[metrics](metrics.md). Alert on the lag, on `failing` and on any difference.

## Make the standby the primary

```mermaid
flowchart TD
  L["the primary is lost,<br/>or is to be replaced"] --> O["1. switch the old primary OFF,<br/>and keep it off"]
  O --> S["2. stop the standby's server"]
  S --> P["3. brainwire standby promote<br/>--standby-config standby.toml"]
  P -->|"refuses: the old one answers,<br/>or a copy is not whole"| R["read the reasons;<br/>nothing was changed"]
  R -->|"put it right"| P
  R -->|"--force"| M
  P --> M["epoch + 1, in one step<br/>for all graphs"]
  M --> G["4. serve --standby-config<br/>with role = primary"]
  G --> C["5. send the clients here"]
```

```console
$ brainwire standby promote --standby-config standby.toml
GRAPH                                  POSITION  AGE
default                                   48210  holds what the primary had 41 s ago
orders                                   973310  holds what the primary had 41 s ago; 31 later operations were seen and are missing
THE OLD PRIMARY HAS TO BE OFF, and stay off: nothing here can stop it. Commits that it made after the positions above are lost, also those its clients were told of.
Promoted: /var/lib/brainwire is the primary, at epoch 2. Next: start this server with a standby configuration of role = "primary", then send the clients here.
```

Run it as the user of that server, with the same `brainwire.toml` and environment. **AGE** counts up to now, so it
includes the time that the primary has been off.

| It refuses when | `--force` |
| --- | --- |
| The standby's server still runs, the standby never met its primary, or a login, key or certificate file that the configuration names does not load | does not help |
| The primary answers at `peer`, or its port is open. It is asked three times, for up to about 14 seconds | promotes: two servers then take commits until one is stopped |
| A copy was found to differ from the primary, or does not open | promotes without that graph: it is **not served**, and if it is the default graph the server does not start |
| A copy cannot be opened at all, for example for its permissions | promotes, but **the server does not start** while that directory is there: move it away first, or put it right |
| A graph never arrived whole | promotes without it |
| A new copy of a graph was due and did not arrive | promotes the present copy, which stays at its old position |
| The access policy file is not the one the primary had | promotes with the one that is here |

A copy that is only behind is no reason to refuse: read its line. Stopped at any moment, also by
`kill -9`, promotion leaves either a standby or a promoted server for all graphs alike; run it
again, and it finishes or says that it is done. The first start of the promoted server opens each
copy as an ordinary graph and may be stopped and repeated in the same way.

A copy that was opened by another command, such as a query run on it, is not a follower's any more: it is marked in the same way, and not served.

A graph that differs stays closed until you restore a [checkpoint](checkpoints.md) of it. The file
`standby.differs` in its directory keeps it so; delete the file only if a copy known to be wrong is
better than none.

**A planned change** loses nothing if you stop the clients first, wait until `standby status` shows
0 **OPERATIONS** and a **LAG** shorter than the time since the last commit, then stop the primary,
stop the standby and promote.

**The old primary comes back** as the standby of the new one, with an empty data directory and the
standby's file: `mv data data.old`, then start it. Its old directory cannot follow, and the two must
never be merged. To look for commits that were lost, copy `data.old`, delete
`.brainwire-standby.json` in the copy, and open that on its own.

**A promotion by mistake** can be taken back while you have the old primary's directory: stop the
promoted server and run `promote` there. That one then holds the later epoch, and what was written
to the promoted server is lost. If the old primary's directory never met the promoted server (it was
off all the time), `promote` there says that nothing was changed: it cannot know that the other one
was promoted, and when that machine returns it fences this directory and the commits made here are
lost. Run it with `--force`: it goes through the same checks, and raises the epoch to the time in
seconds, above whatever the other directory holds, so that the other one is the one that is fenced.
Use `--force` only when the other directory was promoted and is off.

### What must already be on the standby's machine

Graphs, their permissions, ontology and indexes, and the definitions of virtual graphs are copied.
The rest is yours to keep the same on both:

| Needed | `promote` checks |
| --- | --- |
| `brainwire.toml` and the environment, with the same `default_database` | that it loads, and that the default graph has a copy |
| The access policy (`server.auth_file`) | that it loads and is the same file as the primary's |
| Keys of signed tokens (`jwt.jwks_file`), the Bolt certificate and key | that they load |
| Both standby configurations, the shared token, certificate and key of the link | the one you give it |
| Credentials of virtual graphs, those set online too: they live in memory only | lists the graphs that need them |
| Files that a virtual graph reads from the local disk | those of a DuckDB source |
| A build that serves virtual graphs, if you have any | says so |
| Checkpoints, their schedule and their disk; the certificate names, DNS or address that clients use | nothing |

A definition that seems to hold a credential is not copied: `standby status` and `promote` name it,
never its content. Define it again on the promoted server.

### The fence

Each promotion raises the pair's **epoch**. A primary that reaches a promoted server at its `peer`,
proven by the certificate and the token, takes no more commits, stops, and refuses to start on that
directory from then on, also without `--standby-config`. It asks before it opens its graphs, so a
machine that comes back after a promotion does not serve.

If the port at `peer` is open but nothing answers, that is a promoted server that is still opening its
graphs, since a standby never listens. The returning primary then waits, and says so once in its
log, for up to 10 minutes, long enough to open large graphs; if the port stays silent, it does not
start, so that it takes no commit that the other one would fence. A machine that is not there at
all (connection refused, no route) does not hold it back: losing one machine must not stop the
other.

This **does not protect a network split**. A primary that is cut off from the promoted server but
not from its clients goes on taking commits, and they are lost. It does not protect you either when
the promoted server is down, or runs without `--standby-config` and so does not answer. Only
switching the old machine off, or taking its disk away, is certain; moving a DNS name is not, since
clients keep their connections.

## What it does by itself

- Graphs created on the primary are copied; dropped ones are removed on the standby. A graph that
  is only damaged or being loaded on the primary keeps its copy.
- The standby remembers which data directory it copies from. If the primary comes back with
  another one, such as an empty disk, the standby stops, says so, and **removes nothing**.
- It compares the content of both sides a stretch at a time, at the same point of the log, in a
  round over all graphs. A difference is written to the log with the graph, the sequence and the
  storage family, counted in the status and the metrics, and the graph is copied again. A graph
  that did not change since its last whole comparison is skipped. At 4 MiB a second 100 GB takes
  about 7 hours, and the primary reads as much from its disk.
- Definitions of virtual graphs, and what is attached to stored graphs, are compared every 5
  seconds and copied when they changed.
- The primary must not run a newer release than the standby: upgrade the standby first.

## What it does not do

- **No automatic failover**, and no reads on the standby. Do not open its directory with other
  commands: they refuse.
- Configuration, logins, credentials of virtual graphs and checkpoints
  [are not copied](#what-must-already-be-on-the-standbys-machine).
- One primary has one standby.
- It does not work with three voters or the request ledger.
- One commit of more than 256 MiB does not go over the link; its graph is copied whole again.
- A whole copy needs room for a second copy of that graph on the standby, for a moment.

The rest of this page is how it works inside (`brainwire_store::standby`,
`brainwire_replication::link`).

## The rule

What the log cannot carry, the follower copies again. SST files taken in by a bulk load, and
column families created or dropped, are not in the log. Before each of them the primary deletes
the graph's identity (`standby.identity`, in the graph's directory), and the next one to ask gets
a new one. `read_log` reads the identity again *after* it read the log, so a page never hides such
a change: the answer is `SeedAgain`.

| Change on the primary | How it arrives |
| --- | --- |
| Commits, deletes, permissions, ontology, scalar and full-text indexes, their builds and drops | by the log |
| Bulk load | a new copy |
| First date, first vector index, first relationship index of a graph | a new copy, once each |
| Restored checkpoint, directory copied with ordinary tools, graph dropped and created again | a new copy |
| Restart or crash of either side | by the log |

A sequence alone is no position. A primary that lost the end of its log, or was put back from a
disk snapshot, uses the same numbers again for other commits. So every start of the primary adds
a line to `standby.identity`: a new identity, and the sequence it began at. A follower asks with
the identity and the sequence it has. If the primary began again *below* that sequence since, the
follower holds commits that the primary no longer has, and the answer is `SeedAgain`. If not, the
follower goes on, and notes the new identity before it writes the next records.

```mermaid
flowchart LR
  A["primary at 100"] -->|"copied"| F["follower at 100"]
  A -->|"loses the end of its log"| B["starts again at 90:<br/>new identity from 90"]
  B --> C["other commits 91 to 105"]
  F -->|"identity 1, sequence 100"| D{"did a later identity<br/>start below 100?"}
  C --> D
  D -->|"yes"| S["copy again"]
  D -->|"no"| G["the records after 100"]
```

Two things to do by hand, because a release older than this one does not know these files:

- After it wrote to a **primary's** graph: delete `standby.identity` in the graph's directory
  before the newer release starts.
- After it opened a **follower's** copy: delete `standby.following` there, or the copy would go on
  following with commits of its own in it.

## The primary, in the store

- `Database::seed(path)` makes a checkpoint and returns the identity it belongs to; `digests`
  gives the size and SHA-256 of its files.
- `Database::read_log(identity, after, max_bytes)` returns the records after a sequence, as they
  are in the log, with the column families they name.
- `Resources::with_log_retention(seconds, floor)` keeps flushed log files in `archive/`. It is off
  by default: a log file goes as soon as it is flushed, and a follower that was away is told to
  copy again. When it is on and the volume has less than `floor` bytes free, the oldest kept files
  of any graph go first, before a commit is refused. A follower that is gone cannot stop writes.
- `Database::check_rows(from, max_bytes)` hashes a stretch of the graph's rows at one sequence.

## The follower, in the store

- `Follower::install` checks every file against the digests, then gives the copy its final name in
  one step. It replaces an earlier copy only if that is a follower's.
- `Follower::apply` checks the whole page first: identity, column families and their ids, every
  record's format, no sequence missing. Then it writes the page as one synced batch. RocksDB's own
  sequence is the position, so a killed follower goes on from what it holds.
- `Follower::agrees` compares a stretch of content with the primary's hash, at the same sequence.
- While it follows, the directory is locked: it cannot be opened as a `Database`, and a copy that
  someone is opening or has promoted is never replaced or removed.
- `Database::open` on a closed follower ends the following for good, even if nothing is written:
  later the graph must be copied again. The server's commands refuse a standby's directory for that.
  Unfinished index builds go on, and ids are not used twice.

## Promotion, inside

`.brainwire-standby.json` in the data directory says which side it is, at which epoch, and whether
it was replaced. Promotion rewrites it, and that one rename is the whole change. The graphs still
hold `standby.following` then; `Database::open` ends that for each at the next start.
