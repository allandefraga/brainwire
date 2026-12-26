# Experimental standby server

A second Brainwire server keeps a copy of every stored graph close behind the first, over the
network. It is **experimental and off by default**, and this release has **no promotion**: the
copies are kept, checked and measured, but a command that turns the standby into the primary is
not there yet. To survive the loss of a machine today, use a replicated block volume and
[checkpoints](checkpoints.md).

It is asynchronous: a commit is acknowledged before the copy has it, so losing the primary loses
the last commits that had not been copied. A copy also repeats mistakes: a wrong `DELETE` reaches
it, so it does not replace checkpoints.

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

## Set it up

You need two machines with the same release, a certificate for each signed by an authority of your
own (each names its host, for server and client use), and one shared token of 32 to 256 characters
in a file with mode 0400, 0600, 0440 or 0640.

`primary.toml` on the first machine:

```toml
role = "primary"
cluster_id = "graphs"
listen = "0.0.0.0:7690"
peer = "db2.internal:7690"          # the standby; its certificate must name this host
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

## Watch it

`brainwire standby status` on the standby's machine, with the same configuration, says what the
running server last wrote. It fails when the server is not running or not connected; `--json` is
for scripts.

```text
standby 0.46.0, other side 0.46.0, last contact 0.4 s ago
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
- The primary must not run a newer release than the standby: upgrade the standby first.

## What it does not do

- **No promotion.** Do not open the standby's directory with other commands: they refuse.
- Definitions of virtual graphs, configuration, logins and checkpoints are not copied.
- It does not work with `--cluster-config` or the request ledger.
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

Nothing here stops an old primary that is still running. Until that part exists, make sure
yourself that it is off before you write to a promoted copy, and never merge the two.
