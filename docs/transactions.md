# Transaction lifecycle

Brainwire's embedded Cypher executor supports a transaction shared by several
queries. The Bolt session routes those lifecycle hooks through a scoped query
worker in `brainwire serve`. The existing `brainwire cypher` command still
executes one atomic query per invocation.

## Embedded queries

`QueryTransaction::begin(&database)` takes one storage snapshot and loads its
catalog from that snapshot. Each `run` uses fresh variables and parameters but
can read the earlier runs' staged graph changes. Other transactions do not see
those writes before commit.

```rust
use brainwire_cypher::QueryTransaction;
use std::collections::BTreeMap;

// `database` already has the synthetic Customer ontology applied.
let params = BTreeMap::new();
let mut transaction = QueryTransaction::begin(&database)?;
transaction.run(
    "CREATE (c:Customer {entity_id: 'tx-demo', name: 'Ana'})",
    &params,
)?;
transaction.run(
    "MATCH (c:Customer {entity_id: 'tx-demo'}) SET c.name = 'Ana Silva'",
    &params,
)?;
transaction.commit()?;
```

`rollback` or dropping the context discards pending graph changes. Any parse,
validation or execution error aborts the whole transaction, including writes
from previous successful runs. A failed or finished context cannot run another
query or commit again; begin a new context instead. A write conflict fails the
commit, without publishing that transaction's writes.

Commit returns an optional storage sequence: a write commit returns `Some`,
while a read-only completion returns `None`. The sequence is now durable within
one store and continues after reopening; it is not a global
replication position. See [durable commit state](commit-state.md). Allocated ID gaps can remain after abort;
ID allocation intentionally reserves durable blocks independently of graph writes.

If the storage write returns an uncertain outcome, Brainwire blocks further
write commits and checkpoints for that open store until it is reopened. The
original commit may have persisted: reconcile its outcome before retrying.
Concurrent commits share one storage write (group commit), so when that write
fails every commit in it reports an unknown outcome; commits still waiting for
the next write report that they were rolled back.
Reopening healthy storage clears this in-memory quarantine, but does not tell
the client whether an unidentified request committed or repair damaged storage.

### What "durable" means

A write commit returns only after RocksDB synced the write-ahead log that holds
it (`sync = true`); test builds assert this for every acknowledged commit
against RocksDB's own WAL-sync counter. Killing the process cannot lose such a
commit. Losing power is a property of the platform's sync call: on Linux it is
`fdatasync`, which flushes the device. On macOS the bundled RocksDB build also
calls `fdatasync`, not `F_FULLFSYNC`, so the drive may still hold an
acknowledged commit only in its volatile cache; a macOS laptop that loses power
can lose recent commits. This predates group commit and needs a RocksDB build
flag (`HAVE_FULLFSYNC`), not a store option. Run production stores on Linux.

The public context borrows its database. An owning worker can hold the database
and create the context inside its own scope; the context must end before the
database is dropped. Do not create a self-referential owner/borrower struct or
extend the snapshot lifetime artificially. The production Bolt worker follows
this ownership path; Bolt request handling runs outside Tokio's IO workers.

## Several results in one transaction

A transaction may run a query while an earlier result is only partly read. PULL and
DISCARD take the result's `qid`; without one they mean the last RUN. Before the next
statement runs, the server reads the rest of the open result into memory, so it shows
the graph as it was when its query ran, whatever is written since. Those rows count
against `memory.query`; if they do not fit, the transaction fails and rolls back. Read or
discard large results first. At most 64 results may be open at once.

## What RESET, GOODBYE and a closed connection do

The server reads the connection while it works. RESET ends the running query, a wait for
memory or the sending of records, normally well within a second. Requests queued before it
are answered with IGNORED. GOODBYE and a closed connection do the same and end the session.
The open transaction rolls back and its memory is free again.

A COMMIT the server has reached is always carried out, all or nothing. A client that closes
only its sending side counts as gone: keep it open until the answers are read. After a lost connection the
client cannot know how it ended: look for the data before writing it again. A RESET behind
more than about 64 KiB of queued requests is seen once the server gets that far.

## Bolt session boundary

An engine implements begin, run, commit and idempotent abort operations.
The session routes explicit transactions to these hooks and owns pending cleanup.
An implicit transaction completes after its result is exhausted or discarded;
an explicit transaction waits for COMMIT. Partial results leave it open. These
boundaries are part of the Bolt session contract.

Query failures, rollback, processed RESET and session teardown release pending
transaction ownership. Cleanup failure must not acknowledge success or leave a
reusable connection. Disconnect/fatal network paths need cleanup even if the
peer cannot receive the failure response. The session returns to a reusable state only after successful cleanup.

### Query summary and bookmarks

The last SUCCESS of a result carries the summary drivers show:

| Key | What it holds |
|---|---|
| `type` | `r` read, `w` write, `rw` write that returns rows, `s` index and administration procedures |
| `db` | The graph the query ran on |
| `stats` | What a write changed: `nodes-created`, `nodes-deleted`, `relationships-created`, `relationships-deleted`, `properties-set`, `labels-added` and `contains-updates`. Only what is not zero. Absent when nothing changed |
| `t_first`, `t_last` | Milliseconds until RUN answered, and spent reading the result |
| `plan` | For `EXPLAIN`, the tree of operators. The rows of `EXPLAIN` stay as they were. Absent when operators are nested more than 100 deep |
| `bookmark` | For a query outside an explicit transaction. Inside one, COMMIT returns it |

`properties-set` counts each value written, also when it was the same before,
and each property removed. An `entity_id` the server made up is not counted. Permissions
written with `db.setNodeAcl` are not counted.

A bookmark is `brainwire:<graph>:<number>`: the commit a write made, or the last
commit a read saw. A reader under node permissions gets none after a read,
because the number says when others write. In quorum mode the number is the
position in the shared log, and only writes return one.

A client may send bookmarks back on BEGIN, RUN and ROUTE. A transaction on one
server always sees every commit made before it, so nothing waits for them and
the number is not compared. Text that is not a Brainwire bookmark is refused with
`Neo.ClientError.Transaction.InvalidBookmark`.

The development stub has no durable graph state and does not
promise causal progress. A test-only adapter verifies session lifecycle with a
real temporary store. The production adapter in `brainwire serve` adds value
conversion and named-database selection.

## Remaining work

- Wait for a bookmark on a replica, if followers come to serve reads.
- Expand driver concurrency and fault tests beyond the current 10K-record
  write/SIGKILL/restart/read check with Python drivers 5.28.6 and 6.3.0.
- Allocator-level
  memory enforcement, bounded Bolt cursors, authorization and the connected TUI.
  Per-RUN guards, a shared reservation pool and cooperative execution deadlines
  are implemented; see [query limits](query-allocation-guards.md).

The [recovery guide](termination-recovery.md) describes crash and restart
behavior. The [server guide](serve.md) describes
the current local runtime and its limits.
