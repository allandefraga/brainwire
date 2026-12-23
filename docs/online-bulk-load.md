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
| `db.bulk.begin(labels, rels, budgetBytes?)` | opens a session for these labels and relationship types. `budgetBytes` caps the memory of the load (default 1 GiB, at most 16 GiB) | `session` |
| `db.bulk.nodes(session, label, rows)` | adds nodes. Each row is `{key, props, acl?, repeated?}`; `acl` is spelled as in `db.setNodeAcls` (`allow`, `deny`, `connectorIds`, `sources`, `sourceTable`) | `accepted` |
| `db.bulk.edges(session, rel, srcLabel, dstLabel, rows)` | adds relationships. Each row is `{src, dst, props?, repeated?}`, with the keys of the end nodes. An end node may be in this load or already in the database | `accepted, missing, missingIndex` |
| `db.bulk.publish(session)` | writes everything to the database and ends the session | `nodes, edges, millis` |
| `db.bulk.abort(session)` | drops the session and its scratch files; nothing was written | `session` |
| `db.bulk.status()` | the sessions of this database | `session, database, labels, rels, rows, heldBytes, idleSeconds` |

An edge whose end node does not exist is skipped, as the transactional path
does. `missing` counts them and `missingIndex` lists their positions in the
`rows` of that call (from 0). A row must carry every property it will have
(`null` removes one), because a repeated key merges like consecutive writes;
set `repeated: true` on a row whose key may already appear in the session.

Relationship types with and without a merge key both load. A type without one
holds a single relationship per pair of end nodes, as `MERGE (a)-[r:T]->(b)
SET r += $props` writes it: rows for the same pair merge their properties
(last write wins), so set `repeated: true` on every row of a pair that may
come more than once. A pair sent twice without the flag makes the load refuse
(`bulk load not possible: ... twice without repeated=true`) when the session
finishes; nothing is published and the session can be aborted.

Properties take what [Cypher](local-cypher.md) stores, dates, times and durations included.

`publish` answers with its `nodes, edges, millis` row and ends the session;
the client's request completes normally, with no error after the swap.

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

Send rows in batches of a few thousand. Calls on one session run one at a
time.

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
  any relationship, of any type, or a node of a loaded label is written by
  other means, `publish` refuses ("changed during the load"), the online row
  stays and the load is lost.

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
| The server stops mid-publish | Recovery on the next start finishes or drops the half-published load; the data is never half visible. |
| The client disappears | The session is dropped after `housekeeping.bulk_session_idle_secs` (default 900) without calls, and its scratch files are removed. |

An unexpected error during the write reopens the database from disk before it
serves again.

## Limits

- Memory: the load keeps its keys in memory up to `budgetBytes` (default
  1 GiB, at most 16 GiB). A call that would exceed it fails. Split the load
  into several sessions or raise the budget.
- Rows are held until `publish`, so nothing is visible to queries before it.
- Sessions live in memory of the server: a restart drops open sessions.
