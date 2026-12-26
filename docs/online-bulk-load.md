# Online bulk load sessions

Load a large first batch of nodes and relationships into a running server
without transactional writes. A client opens a session, streams rows in
batches, and publishes. Publish ingests the rows with the store's SST bulk
loader, and the result is the same data `MERGE` would write, including node
ACLs.

Instance admins only (or a server without authentication); others get
`Neo.ClientError.Security.Forbidden`. Each call is one statement made of a single
`CALL`, optionally with `YIELD`; `RETURN`, `WHERE` and `UNION` are refused. Every call acts on the database of the
Bolt connection. Use it for a first load; for later changes use ordinary
writes.

| Call | Does | Yields |
| --- | --- | --- |
| `db.bulk.begin(labels, rels, budgetBytes?)` | opens a session for these labels and relationship types. `budgetBytes` caps the memory of the load, whatever its size (default a third of `memory.limit`, at most 1 GiB; from 1 MiB to 16 GiB) | `session, boundedMemory` |
| `db.bulk.nodes(session, label, rows)` | adds nodes. Each row is `{key, props, acl?, repeated?}`; `acl` is spelled as in `db.setNodeAcls` (`allow`, `deny`, `connectorIds`, `sources`, `sourceTable`) | `accepted` |
| `db.bulk.edges(session, rel, srcLabel, dstLabel, rows)` | adds relationships. Each row is `{src, dst, props?, repeated?}`, with the keys of the end nodes. An end node may be in this load or already in the database | `accepted, missing, missingIndex` |
| `db.bulk.publish(session)` | writes everything to the database and ends the session | `nodes, edges, millis` |
| `db.bulk.abort(session)` | drops the session and its scratch files; nothing was written | `session` |
| `db.bulk.status()` | the sessions of this database | `session, database, labels, rels, rows, heldBytes, idleSeconds, scratchBytes` |

An edge whose end node does not exist is skipped, as the transactional path
does. `missing` counts them and `missingIndex` lists their positions in the
`rows` of that call (from 0). A row must carry every property it will have
(`null` removes one), because a repeated key merges like consecutive writes: a later
`acl` replaces the earlier one, and a row without `acl` leaves the node's permission as
the rows before it set it.

Relationship types with and without a merge key both load. A type without one
holds a single relationship per pair of end nodes, as `MERGE (a)-[r:T]->(b)
SET r += $props` writes it: rows for the same pair merge their properties
(last write wins).

Properties take what [Cypher](local-cypher.md) stores, dates, times and durations included.

`publish` answers with its `nodes, edges, millis` row and ends the session;
the client's request completes normally, with no error after the swap.

## Keys that come more than once

**Set `repeated: true` on every row of a key that may come more than once in the
session, the first row included.** It is not enough to flag the row that finds its
key already there: the first row was stored by then as one that nothing follows.

| Rows | What must not come twice | Rows that need the flag |
| --- | --- | --- |
| nodes | the key, within a label | the first; a later row merges with or without it |
| relationships with a merge key | the merge key, between the same two nodes | all of them |
| relationships without a merge key | the pair of end nodes | all of them |

A flag that is missing never loses or doubles data: the load is refused
(`bulk load not possible: ... twice without repeated=true`, or `... repeats
undeclared`), at the row or at `publish`, and nothing is written. A flag that was not
needed only costs time and disk. If you cannot tell which keys repeat, flag every row.

## Example

```cypher
// once, on an empty database (see "Before you start")
CALL db.createLabel('Customer');
CALL db.createLabel('Order');
CALL db.createRelationshipType('PLACED', 'Customer', 'Order');

CALL db.bulk.begin(['Customer', 'Order'], ['PLACED']) YIELD session;
// session = 'b7f3...'

CALL db.bulk.nodes('b7f3...', 'Customer', [
  {key: 'c1', props: {name: 'Ana', tier: 'gold'}, acl: {allow: ['user:ana']}},
  {key: 'c2', props: {name: 'Bo',  tier: null}}
]);
CALL db.bulk.nodes('b7f3...', 'Order', [
  {key: 'o1', props: {total: 120}}, {key: 'o2', props: {total: 40}}
]);
CALL db.bulk.edges('b7f3...', 'PLACED', 'Customer', 'Order', [
  {src: 'c1', dst: 'o1'}, {src: 'c2', dst: 'o2'}, {src: 'c9', dst: 'o2'}
]);
// accepted 2, missing 1, missingIndex [2]

CALL db.bulk.publish('b7f3...');
// nodes 4, edges 2, millis ...
```

Send rows in batches of a few thousand. Several connections can send to one
session at once: the server checks the rows and looks up their end nodes side by
side, and only adding a batch takes turns. Send the nodes first, wait for those
calls to end, then send the relationships: an end node must be there before the
row that names it. Rows of one repeated key must come from one connection, or
the last one to arrive wins.

```mermaid
sequenceDiagram
    participant C as Client
    participant S as Server
    C->>S: db.bulk.begin(labels, rels)
    S-->>C: session
    loop batches
        C->>S: db.bulk.nodes / db.bulk.edges
        S-->>C: accepted (and missing)
    end
    C->>S: db.bulk.publish(session)
    Note over S: database leaves service,<br/>waits for running work,<br/>ingests, comes back
    S-->>C: nodes, edges, millis
    C->>S: queries on the database again
```

## Before you start

- The labels and relationship types must hold no data yet. `begin` refuses
  otherwise and names the one that does. Declare them first with
  [`db.createLabel('L')` and `db.createRelationshipType('T', 'FromLabel', 'ToLabel')`](online-catalog.md)
  (the relationship call needs its two end labels).
- No loaded label may have a full-text index. Create it after the load.
- The store must be standalone, without the request ledger.
- One session per database at a time. A second `begin` names the first.
- Stream into a database nothing else writes to. The server watches online
  writes while the session is open (it does not scan the store at publish). If
  a node of a loaded label or a relationship of a loaded type is written by other
  means, `publish` refuses ("changed during the load", "written during the
  load"), the online row stays and the load is lost. A relationship of another type
  may have the same effect.

## What publish does to the database

Publish needs the database to itself. It takes this database out of service,
waits for work already running on it to finish, ingests, and puts it back.

- New queries on this database fail with a transient error
  (`Neo.TransientError.Database.DatabaseUnavailable`, "bulk publish in
  progress"). Retry them. Other databases keep serving as usual.
- The wait is bounded by `housekeeping.bulk_publish_drain_timeout_secs`
  (default 60, see [housekeeping](guides/housekeeping.md#configuration)).
- Publish ends the transaction it runs in. Run it on its own, or as the first
  statement of an explicit transaction; after a statement ran in that
  transaction, publish fails and touches nothing.

## When something fails

| Case | Result |
| --- | --- |
| Work still running when the wait ends | The database is put back untouched and the session stays ready. Retry `publish`, or `abort`. |
| Publish refused (a label or type got data, a full-text index appeared, an end node changed, other relationships were written) | Nothing was written, the database is back, and the session is over. Start again. |
| A batch fails on one row | The rows of that call before it stay in the session; the message says how many. `abort` and start again. |
| The database is dropped during a session | The session ends with it. A new database of the same name takes none of its rows. |
| The server stops mid-publish | Recovery on the next start finishes or drops the half-published load; the data is never half visible. |
| The client disappears | The session is dropped after `housekeeping.bulk_session_idle_secs` (default 900) without calls, and its scratch files are removed. |

An unexpected error during the write reopens the database from disk before it
serves again.

## Any size in bounded memory

A session holds no key in memory, so its size has no limit of its own: the number
of nodes and relationships changes the time and the disk it takes, not
`budgetBytes`. `begin` says so with `boundedMemory: true`. An older server
has no such column, keeps about 40 bytes per node and 96 bytes per end node it
finds in the database, and refuses the load once they fill the budget.

A client that must work with both versions calls `begin` without `YIELD` and looks
for `boundedMemory` in the row. With it, any rule of its own about what fits in the
budget can go. (`YIELD session, boundedMemory` is an error on an older server.)

```mermaid
flowchart LR
  R[rows] --> C["check and encode"]
  C --> L{"end nodes"}
  L -->|"found lately"| K["cache of ids,<br/>fixed size"]
  L -->|"in the database"| D[(database)]
  L -->|"in this load"| X[("key index<br/>on disk")]
  C --> B["buffers"]
  B -->|"budget reached, or<br/>memory is short"| S[("sorted runs<br/>on disk")]
  S -->|"publish"| M["merge: finds a key<br/>given twice"]
  M --> P["ingest, one commit"]
```

**Memory.** The budget is split between the row buffers, the cache of ids and the
key index. Beside it, the server uses its usual block cache to read end nodes, and
the batches being read. A larger budget makes a load faster, not possible: more end
nodes come from the cache, and there are fewer runs to merge.

Without `budgetBytes`, a session takes a third of `memory.limit` and at most 1 GiB: about
150 MiB in a container of 512 MiB, 300 MiB in one of 1 GiB, and 1 GiB from 4 GiB up. When the
server gets short of memory all the same, it writes the buffers of the open sessions to
disk before their budget is reached, and the load goes on; the result is the same.
`db.bulk.status()` shows what a session holds as `heldBytes`.

**Disk.** Rows wait in `bulk-load.tmp/` inside the database's directory, compressed
as they will be stored. Have free, beside the final size of the load:

| For | Free space |
| --- | --- |
| merging | the largest part of the load once more, usually the outgoing relationships with their properties |
| a session that loads nodes and relationships between them | about 50 bytes plus the key per node |
| `repeated: true` rows | those rows once more |
| relationships with a merge key | up to about 20 bytes plus the merge key per relationship, until `publish` checked that no key came twice |

`db.bulk.status()` shows the current use as `scratchBytes`. The load stops with a
"disk" error before it would take the space the server
[keeps in reserve](durability.md#disk), and its files are removed. Nothing was
written to the database.

**Time.** The client is usually the slowest part: one Python process sends some 60,000
relationships per second, and eight processes on eight connections about four times that. On
the server, what costs most is finding end nodes that are not in the cache, each a read of
the database or of the key index. Half of `budgetBytes` is that cache when the session loads
relationships only (a quarter otherwise), at 16 bytes per end node: 1 GiB holds 33 million.
Publish merges the runs with the database still in service, then takes it out of
service only to ingest the files, which takes about the same time for any size.

## Two relationships with one merge key

Up to version 0.45 a load could store two relationships with the same merge key
between the same two nodes: when a key came twice without `repeated: true`, or when a
`MERGE` wrote it during the session. A later `MERGE` of that key then fails with
"relationship merge key matches multiple stored relationships". To repair, here for the
type `PAID` with the merge key `payment_key`, look at the first query and then run the
second, which keeps one of each and deletes the others. It keeps any of them: when their
properties differ, copy over what you need first. A type with several merge key properties
needs all of them in the `WITH`, or relationships that are not copies are deleted too:

```cypher
MATCH (a)-[r:PAID]->(b)
WITH a, b, r.payment_key AS k, collect(r) AS same WHERE size(same) > 1
RETURN a.entity_id, b.entity_id, k, size(same);
MATCH (a)-[r:PAID]->(b)
WITH a, b, r.payment_key AS k, collect(r) AS same WHERE size(same) > 1
UNWIND same[1..] AS extra DELETE extra;
```

## Limits

- Rows are held until `publish`, so nothing is visible to queries before it.
- Sessions live in memory of the server: a restart drops open sessions. So does `DROP DATABASE`,
  even when the drop itself then fails.
- A very large load can keep about 1,000 files open beside the server's own. Raise the hard
  limit (`ulimit -Hn`) where it is that low.
- One failed write to the scratch directory ends the load: its files are removed at
  once and it cannot publish. `abort` it and start again.
- If more than a million nodes of the labels a relationship type joins are deleted
  during a session that uses stored end nodes, publish refuses.
