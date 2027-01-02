# Node visibility through Cypher, Python and the connected TUI

Node ACL metadata is private, versioned data in RocksDB's `acl` column family.
It follows transaction snapshots/overlays, survives reopening/checkpoints and
is deleted atomically with its node. Ordinary `acl_*` property writes remain
forbidden. Node envelopes and direct properties hide that namespace, including
legacy fields. An offline integrity audit rejects malformed/orphaned ACL records.

## Trusted static reader policy

Add `node_visibility` to a service principal in the protected auth policy:

```json
{
  "id":"alice-reader",
  "token_sha256":"REPLACE_WITH_SHA256_OF_PRIVATE_SERVICE_TOKEN",
  "graphs":{"tickets":"read"},
  "instance_admin":false,
  "node_visibility":{
    "principals":["user:ticket-source:alice"],
    "allowed_connectors":["ticket-source"],
    "open_connectors":[],
    "entry_strict":true,
    "knowledge_grants":[]
  }
}
```

The running server [reads a changed policy by itself](bolt-auth.md#change-logins-while-the-server-runs). Claims come only from trusted
server configuration, never Cypher parameters or client auth extras. This is
static policy, also for a login with a [signed token](token-login.md), and not dynamic
per-request external application user delegation. Missing `node_visibility` preserves existing graph-wide service
access for compatibility; use it only for deliberately unrestricted services.
When the policy has a `visibility_delegate`, per-caller visibility matters and
the default fails closed: every read-only, non-admin principal must declare
`node_visibility` (`{"allow_all":true}` for a full reader) or say
`"legacy_unrestricted": true`, or the server refuses the policy at start.
Writers and instance admins read everything by design. A server without an
auth policy (the local demo mode, loopback only) stays unrestricted and
accepts any `brainwire_visibility`.
Explicit `null` is rejected. An explicit empty object is a deny-by-default
policy, and omitted ACL metadata makes ordinary nodes invisible to it.

For dynamic per-caller filtering, configure a separate service principal with
`"visibility_delegate": true` and no `node_visibility`. The trusted backend
must attach `brainwire_visibility` to **every** read transaction using the
caller identity it resolved from its own authenticated session. For example,
the Python Bolt driver accepts Bolt transaction metadata as `metadata=`:

```python
visibility = {"brainwire_visibility": {
    "principals": ["user:ticket-source:alice"],
    "allowed_connectors": ["ticket-source"],
    "open_connectors": [],
    "entry_strict": True,
    "knowledge_grants": [],
}}
# graph is a connected GraphClient created by the trusted backend.
with graph.driver.session(database=graph.database) as session:
    with session.begin_transaction(metadata=visibility) as tx:
        records = tx.run("MATCH (t:Ticket) RETURN t.entity_id LIMIT 20").data()
```

Missing or malformed metadata is denied, including for autocommit and explicit
transactions. Do not forward caller-supplied visibility claims directly from an
untrusted client; the application backend must derive them from its own trusted
identity/ACL source. Use a separate unrestricted writer/admin identity for
ingestion and ACL stamping.

## Visibility rules

For a reader with a visibility policy, evaluate the following rules in order.

- `deny_all` denies everything. A match between any reader principal and a
  node’s `deny` list hides that node and every incident relationship. This
  takes precedence over team membership, open connectors, document grants
  and `allow_all`. An unrestricted session supplies no principals to match.
- With `knowledge_grants` present, document nodes require an exact opaque grant
  in their ACL allow list, even with `allow_all` or an open connector. Document
  detection includes `knowledge-doc:` grants, `doc_props__`/`clean/doc_props__`
  source provenance and any non-null stored `document_id`.
- Ordinary rows require overlap with `principals` and no deny overlap. A reader
  without principals reads no ordinary row, not even of an open connector.
- `allowed_connectors` omitted means no entry axis, and `open_connectors` then
  has no effect; an empty list means no connector admitted. Strict entry rejects
  missing provenance.
- An admitted node with nonempty provenance entirely contained in
  `open_connectors` can skip the ordinary allow check. Explicit denies still apply.

Comparisons are exact; canonicalization belongs to the trusted claim/stamp
producer. Lists cap at 5000 nonempty strings of at most 256 UTF-8 bytes; node ACL
encoding caps at 8 MiB. Knowledge grant syntax is `knowledge-doc:` plus 64
lowercase hex characters. Larger claims are not supported: oversized claims fail closed.

## Enforcement and mutations

Filtering precedes MATCH predicates, index/primary-key results, counts, both
traversal endpoints, CSR topology/degrees/PageRank/WCC/SCC and ranking top-K.
Edges are visible only when both endpoint nodes are visible and the tables they
declare are readable; they have no grants of their own. Hidden traversal sources behave as unknown sources.
Hidden records count toward no cap. Restricted readers cannot request
`graph.project.scannedRelationshipCount`, which would reveal hidden edge volume.

Restricted visibility policies deny all writes, including MERGE without MATCH.
The node stamp procedure requires graph-write and instance administration, with
`node_visibility` omitted on the trusted service identity. Any explicit visibility
policy, including `allow_all: true`, forbids mutations:

```cypher
CALL db.setNodeAcl({label:'Ticket',entityId:'t-42',
                   allow:['user:ticket-source:alice'],deny:[],
                   connectorIds:['ticket-source'],sources:['tickets']})
YIELD updated RETURN updated
```

It replaces complete metadata; omitted fields become empty. Validation precedes
mutation, and failure discards the transaction.

Bulk loads stamp a whole batch in one call with `db.setNodeAcls`, which takes a
list of the same option maps (at most 10,000) and yields the number stamped.
Every entry is validated and every node resolved before anything is written, so
one missing node or invalid entry fails the whole call:

```cypher
CALL db.setNodeAcls($rows) YIELD updated RETURN updated
```

It has the same privilege requirements as `db.setNodeAcl`. Bolt `mode:'r'` transactions deny
mutations even for an unrestricted writer/admin, including this procedure.
Legacy protocol engines without READ-mode support fail closed.

### Avoid restoring a revoked grant

`db.setNodeAcls` replaces the ACL with the supplied values. An application that
reads an ACL, closes its transaction, and later writes a cached copy can restore
a grant revoked in between. There is no cross-transaction ACL compare-and-set.
Read the ACL and stamp the result in the **same write transaction**; a
concurrent stamp after that transaction's snapshot causes a commit conflict.
Reread and recompute after a confirmed rollback, and reconcile an unknown commit
outcome before retrying. Plain `MATCH` reads alone are snapshot reads, not a
general serializable lock.

If an application also stores its own source-level ACL bookkeeping, it must
keep that bookkeeping and the native ACL consistent in the same transaction.
When they disagree, stop and reconcile from authoritative data instead of
deriving a new grant from the stale copy. See
[transaction behavior](transactions.md) and [identified request outcomes](standalone-requests.md).

The connected Graph pane inherits these filters through its existing Cypher API;
an invisible source appears missing, and neighbors/counts never include hidden
endpoints. Schema and index declarations remain graph metadata, not per-node
secrets. Memory inspection still requires instance administration.

Query accounting reserves decoding estimates before row/ACL materialization;
these estimates and deadlines are cooperative and do not impose a hard RSS cap.
Static service identity, bounded claims and the existing snapshot importer
without automatic ACL stamping are explicit remaining integration limits.

## Read-visibility guarantees

What a reader under `node_visibility` or a delegated `brainwire_visibility`
can rely on, on stored, virtual and hybrid graphs:

```mermaid
flowchart LR
  T["transaction with visibility"] --> RO["read-only, never admin<br/>(writes, ACL stamps, online admin,<br/>housekeeping, db.checkpoint refused)"]
  T --> N["node: ACL rule AND table axis<br/>(any source table readable)"]
  T --> R["relationship: both ends visible<br/>AND its declared tables readable"]
  N --> O["values, counts, limits, scores,<br/>analytics see visible records only"]
  R --> O
  O --> E["errors: fixed message + error id<br/>for source failures (virtual)"]
```

- **One rule.** `ReadVisibility::is_visible` decides a node; the DuckDB
  renderer emits the same rule in SQL (a property test checks they agree). On stored graphs a
  thread keeps its verdicts, one per distinct permission, for the policy it judged with last: a
  node costs the same for 1 principal as for 5,000.
- **Table axis.** A node is readable when ANY one of its `sources` is (the
  union of a merged node's tables, as the platform's other backends judge it;
  owner decision of 2026-12-15, replacing the every-table rule of v0.40.0-beta.6).
  `*` marks untracked data and is never readable: a node whose only table is
  `*` is hidden from every table-scoped reader. A node without `sources` is
  hidden while the axis is engaged, as before. Table names compare in one
  canonical form. The axis binds `allow_all` and document grants. A
  relationship that declares its tables (`acl_sources` stored, `sources` on a
  virtual edge table or hybrid link) is judged the same way; one that declares
  none follows its endpoints.
- **Hidden properties.** A property the reader's `property_scope` hides reads as
  null everywhere, as if it had never been written ([below](#hiding-a-property-by-the-table-that-wrote-it)).
- **No evaluation on hidden rows.** On virtual graphs a filter that can fail
  runs only on visible rows (`CASE WHEN <visibility>`), whatever plan DuckDB
  picks; plain comparisons keep their pushdown.
- **No counting of hidden records.** `maxCandidates`, `maxNodes` and
  `maxRelationships` count visible records; full-text IDF counts visible
  documents. The memory limit of a query counts what it reads for the reader, not what
  it skips, and the row limit of a live warehouse table counts the rows the reader sees.
- **Ids say nothing.** `id()`, `elementId()` and the ids of returned nodes and
  relationships are scrambled for a restricted reader, with a key each database keeps.
  They are stable, unique and below 2^53, and work in `WHERE id(n) = $id`; they do not
  show how many nodes exist or which came first. They are in no useful order, so page by
  `entity_id`, not by `id(n)`: a page by id sorts the whole label. An unrestricted caller keeps the stored
  ids, so ids do not pass from one kind of caller to the other: use `entity_id` for that.
- **Errors.** A restricted reader of a virtual or hybrid graph receives
  source, conversion and arithmetic failures as a fixed message with an error
  id; the detail is in the server log. Statements that carry credentials never echo
  their text.
- **Fail-closed configuration.** A policy that delegates visibility refuses a
  read-only principal without `node_visibility` (or `legacy_unrestricted`).

Full-text scores and graph algorithms count only what the reader may see. `db.labels()`,
`db.relationshipTypes()`, `db.propertyKeys()`, `db.schema()` and `SHOW INDEXES` leave out what
the reader's table scope blocks.

### The property, and where it ends

**Visible-subgraph equivalence.** A query by a restricted reader answers what it would answer on
a graph from which the nodes, relationships and properties hidden from that reader had been
deleted: the same rows with the same values, scores and shown ids, or the same error.

It covers reads in Cypher, `graph.*` algorithms, full-text and vector search, on stored graphs,
and the policy fields `principals`, `deny`, `allowed_connectors`, `open_connectors`,
`entry_strict`, `knowledge_grants`, `table_scope`, `denied_tables` and `property_scope`. A
restricted reader writes nothing, so `MERGE` and unique keys answer nothing either: every write is
refused before it is planned.

The plan `EXPLAIN` shows a restricted reader is a function of the query, the schema and the policy:
a choice that depends on the data is made at run time, and the plan says so.

How it is tested: `crates/cypher/tests/property_acl_oracle.rs` makes random graphs, policies and
queries, and runs each query on the whole graph, on a copy whose hidden data was deleted, and on
a new database that never held it, `EXPLAIN` of the query included. One of its tests asks only
queries that can fail. It judges the policy with code of its own. On live tables,
`crates/virtual/tests/graph.rs` and `crates/server/src/hybrid_tests.rs` do the same for a set of
queries.

Rows without `ORDER BY` have no defined order, as in openCypher, so the property holds for the set
of rows, repeats included, and not for which rows a bare `LIMIT` keeps, nor for whether an
expression fails on one of those that it, or an `EXISTS`, reads before it stops. In the oracle's
runs, up to 78,000 nodes, all were the same too. On the frozen 0.46 engine, the oracle ran on 6,000
new random graphs (1,068,000 comparisons) and on 6 graphs of 78,000 nodes (1,032 comparisons): no
difference found. That says nothing about query shapes it does not ask, or graphs unlike these. Two
more things are left open when several threads share a scan: which of several failing rows gives
the error text, and the last bits of a sum or average of floats. The rows in question are always
visible ones.

Not covered, for a reader who can run queries:

- **Names.** A label or property whose tables the reader may read is listed, also when a row rule
  hides every row of it.
- **Timing.** A lookup of a hidden `entity_id` takes a little longer than one of an id that does
  not exist (308 against 324 microseconds in a debug build on one machine), and a scan takes
  longer when more rows are hidden. Many repetitions can tell the two apart. Do not put a secret
  in an `entity_id`. Response time is outside the guarantee: a restricted reader can learn from
  response times roughly how many hidden rows a scan passed. Data that is worth a timing attack
  belongs in a separate database.
- **Activity.** Bookmarks and `db.commitState()` carry the commit number, so a reader can tell
  that something was written, not what. `SHOW INDEXES` tells whether an index is still being
  built, not how far it is.
- **Resources.** A statement that hidden data makes slower can reach its time limit, and one that
  runs when the server is out of memory is refused. The memory of a query may differ by a few
  KiB per thread, and by the size of a hidden property stored on a record the reader does see.
  Rows streamed from a label of 50,000 nodes or more, hidden ones included, are made by up to
  8 threads that divide the limit, so a single row that needs more than its part is refused.
- **Live relationships.** A relationship table has no permission columns. Its rows count toward
  the row limit of a warehouse scan also when one end is hidden. The refusal names no table and no
  number.
- **Long texts.** A full-text index keeps the first 4,096 different words of a document. A hidden
  field can use some of them, so a word late in a very long visible text may not be found.
- **Two sources.** A hybrid graph reads each source as of its own moment.

### Test it on your own graph

`brainwire acl verify` tests the property on a stored graph of yours, for a login of the policy
file (`server.auth_file`) and with your own queries. Stop the server first, or point
`BRAINWIRE_SERVER_DATA_DIR` at a restored backup.

```sh
brainwire acl verify tickets --as alice-reader --queries questions.cypher
```

```mermaid
flowchart LR
  G["graph"] -->|"hard links"| W["whole copy"]
  G -->|"hard links"| L["copy without<br/>what is hidden"]
  J["a second judge,<br/>only for this test"] -->|deletes| L
  W -->|"asked as the login"| A["answer A"]
  L -->|"asked as a reader of<br/>all that is left"| B["answer B"]
  W -->|"asked as a reader<br/>of everything"| C["answer C"]
  A --- S{"A = B?"}
  B --- S
  B --- T{"C = B?"}
  C --- T
  S -->|no| D["DIFFERENT"]
  T -->|no| N["sensitive: a missing<br/>check would show here"]
```

```text
graph tickets read as alice-reader
engine 0.45.0, commit 1834, policy sha256 5e1f...
hidden: 212 of 2400 nodes, 390 of 5100 relationships, 0 properties of visible ones

same, sensitive  1: MATCH (t:Ticket) RETURN t.status, count(*)
same             2: MATCH (t:Ticket {entity_id: 't-42'}) RETURN t.title
not comparable   3: MATCH (t:Ticket) RETURN t LIMIT 5
                 LIMIT or SKIP without ORDER BY: which rows it keeps is not defined

3 queries: 2 same, 0 different, 1 not comparable; 1 sensitive (hidden data would change the answer)
no difference found by these queries
```

The file holds queries that only read, separated by `;`, with values in place of parameters.
Without `--queries` the command makes some from the schema. `--json` prints the same as JSON.
Values are never printed; your own queries are, as you wrote them. Each plan (`EXPLAIN`) is
compared too.

| Exit code | Meaning |
| --- | --- |
| 0 | no difference, and at least one query is sensitive |
| 1 | the test could not run |
| 3 | an answer or a plan differs |
| 4 | no query is sensitive: nothing was tested |

It is a test of the queries asked, not a proof for the others. On a graph of 1,000,000 nodes, six
readers and 65 queries showed no difference. To see if the test can notice a fault, we planted 46
faults in the engine, one at a time: it noticed 40, but only after we added data and queries for
the first misses (35 before). Separately, we switched off 76 permission checks one at a time: the
oracle noticed 60, other tests of the engine 14, and 2 were not noticed. Those 2 changed no answer
we observed. The limits listed above are reported as not comparable, and so is a query that reaches
`server.query_timeout_ms` or `memory.query`. Give `ORDER BY` a unique last key: with a tie, another
order counts as a difference. The copies are made in the data directory as `.acl-verify-<graph>`,
need room for what is deleted, and are removed at the end; those of a run that was killed go at the
next run. Virtual and hybrid graphs are refused.

A login with `visibility_delegate` reads as whoever its application asks for. Test one of those
people by giving the visibility the application would send, the value of `brainwire_visibility`,
as a JSON file:

```sh
brainwire acl verify tickets --as app --visibility alice.json --queries questions.cypher
```

What this does not test is whether the application sends the right visibility for that person.

## What it costs

Measured on a graph of 1 million nodes, 4 CPUs and 4 GiB, against the same engine on a graph
without the hidden data:

- Lookups and paths of up to 3 hops take at most 1.20 times as long for a reader with up to 50
  groups, and about 1.9 times with 500. At a node with very many neighbours it is 1.4 to 1.7 times.
- A count of a whole label takes 48 to 68 times, because the unrestricted reader reads a stored
  total and the restricted one reads the label.
- A sorted page by an index, grouping and the searches cost more the less is visible, up to 43
  times at 0.1 percent, because part of the work follows the hidden rows.

The table, the method and where Neo4j is ahead are in
[BENCHMARKS.md](../BENCHMARKS.md#what-a-permission-costs).

## Hiding a property by the table that wrote it

A node merged from a readable and a blocked table is visible, with everything the
blocked table wrote on it. Two more policy fields judge that, on stored graphs:

```json
{
  "principals": ["user:ticket-source:alice"],
  "table_scope": {"names": ["crm.clients"], "allow": false},
  "denied_tables": ["hr.salaries"],
  "property_scope": {
    "phone": {"tables": ["crm.clients"]},
    "title": {"writer": "title_from"}
  }
}
```

- `property_scope.<property>.tables`: the property is hidden on every node and
  relationship that came from one of these tables. The tables of a node are its ACL
  `sources`, those of a relationship its `acl_sources`.
- `property_scope.<property>.writer`: the name of another property that holds the
  table that wrote this one. Hidden unless that table is readable.
- `denied_tables`: hides every node and relationship one of these tables wrote, even
  when another of its tables is readable. `table_scope` asks for any readable table;
  this asks for no denied one.

What is not known is hidden. An element with no tables, or with the marker `*`, loses
every property with a `tables` rule, and is hidden itself while `denied_tables` is not
empty; so stamp `acl_sources` on relationships before sending either field. Both bind
`allow_all` and document grants. `entity_id` and `acl_*` cannot be named.

A hidden property is null in filters, sorts, aggregates, `keys()`, `properties()`, maps
and returned elements, also inside paths and lists. An index, a full-text search and a
vector search do not find an element by it, and full-text scores are those of a
collection without that text. Names stay listed in `db.schema` and `db.propertyKeys`.

The list of a rule takes up to 100,000 table names over all properties.

**Check the server first.** `CALL dbms.components()` answers a row `Read visibility`
whose versions name the fields the server applies. Without it, or without a field,
do not send it: every version refuses a policy with a field it does not know.

**Virtual graphs** apply both fields when every element names its one source table. Otherwise a
virtual graph refuses the transaction, and in a hybrid graph the attached graph is closed to such a
reader, as without a grant, while queries over stored data run. See
[property rules and denied tables](guides/virtual-acl.md#property-rules-and-denied-tables).

See the [design](design/2026-12-24-property-acl.md).
