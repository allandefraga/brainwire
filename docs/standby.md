# Experimental physical standby (storage level)

`brainwire_store::standby` keeps a second copy of a graph close behind the first by appending the
records of its write-ahead log. This is the storage part only: **no server command, setting or
network protocol uses it yet**, so there is nothing to turn on. To survive the loss of a machine
today, use a replicated block volume and [checkpoints](checkpoints.md).

It is asynchronous: a commit is acknowledged before the copy has it. Losing the primary loses the
last commits that had not been copied. A copy also repeats mistakes: a wrong `DELETE` reaches it,
so it does not replace checkpoints.

```mermaid
flowchart LR
  subgraph P["Primary: Database"]
    W["commits"] --> L["log, live and kept"]
    I["identity"]
    C["seed: online checkpoint"]
  end
  subgraph F["Follower: plain RocksDB"]
    A["install: checksums,<br/>then one rename"]
    R["apply: check the page,<br/>one synced write"]
  end
  C --> A
  L -->|"records after N"| R
  I -->|"on every page"| R
  R -->|"my sequence is N"| L
```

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

## The primary

- `Database::seed(path)` makes a checkpoint and returns the identity it belongs to; `digests`
  gives the size and SHA-256 of its files.
- `Database::read_log(identity, after, max_bytes)` returns the records after a sequence, as they
  are in the log, with the column families they name.
- `Resources::with_log_retention(seconds, floor)` keeps flushed log files in `archive/`. It is off
  by default: a log file goes as soon as it is flushed, and a follower that was away is told to
  copy again. When it is on and the volume has less than `floor` bytes free, the oldest kept files
  of any graph go first, before a commit is refused. A follower that is gone cannot stop writes.
- `Database::check_rows(from, max_bytes)` hashes a stretch of the graph's rows at one sequence.

## The follower

- `Follower::install` checks every file against the digests, then gives the copy its final name in
  one step. It replaces an earlier copy only if that is a follower's.
- `Follower::apply` checks the whole page first: identity, column families and their ids, every
  record's format, no sequence missing. Then it writes the page as one synced batch. RocksDB's own
  sequence is the position, so a killed follower goes on from what it holds.
- `Follower::agrees` compares a stretch of content with the primary's hash, at the same sequence.
- While it follows, the directory is locked: it cannot be opened as a `Database`, and a copy that
  someone is opening or has promoted is never replaced or removed.
- To promote it, close it and open the directory with `Database::open`. That ends the following
  for good, also when it is only `brainwire db check`: later the graph must be copied again.
  Unfinished index builds go on, and ids are not used twice.

Nothing here stops an old primary that is still running. Until that part exists, make sure
yourself that it is off before you write to a promoted copy, and never merge the two.
