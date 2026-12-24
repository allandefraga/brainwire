# Online catalog changes

A standalone server accepts catalog changes through Cypher while it keeps
serving queries. `brainwire db apply-ontology NAME FILE` still works offline
and remains the way to load a whole ontology file. Add `--dry-run` to check the
file and list what it would change, without writing anything:

```text
$ brainwire db apply-ontology research ontology.json --dry-run
+ Customer: property email
+ Customer: index on email
- Customer: index on name
3 change(s) to research; nothing was written
```

A label, property or relationship type missing from the file stays in the graph;
only an index can go.

```cypher
CREATE INDEX [name] [IF NOT EXISTS] FOR (n:Label) ON (n.property)
CREATE INDEX ON :Label(property)
DROP INDEX name [IF EXISTS]
DROP INDEX ON :Label(property)
CALL db.createLabel('Label')
CALL db.createRelationshipType('TYPE', 'FromLabel', 'ToLabel')
CALL db.createRelationshipType('EVENT', 'Person', 'Ticket', ['event_id'])
CALL db.dropProperty('Label', 'property')
```

Each statement must be the only clause of its query and needs graph write and
instance administrator access. Composite indexes and index `OPTIONS` are not
supported. A later query in the same explicit transaction sees the change.

## How a change commits

A change rewrites the catalog in one transaction, and every write depends on
the catalog. Schema statements, writes and the background index job
[wait for each other](transactions.md#writers-of-the-same-nodes) on the server:

```mermaid
sequenceDiagram
  participant C as Client
  participant S as Server
  participant J as Index job
  C->>S: CREATE INDEX
  S-->>C: done
  J->>S: last batch: marks the index ready
  C->>S: CALL db.createLabel(...)
  Note over S: waits for the job's commit, then runs on the new catalog
  S-->>C: done
```

So a setup script may send one schema statement after the other, each on its
own: none fails because of the job. A change also waits for the writes that were
answered and did not commit yet, 500 ms at most for a client that went silent,
and new writes wait behind it meanwhile. Only a transaction that sent something
before its write, or that is slower than that, still fails with a transient
conflict and must be retried. Changes should be rare: do not issue DDL in a
tight loop while others write.

`db.createLabel` and `db.createRelationshipType` leave existing entries alone
and add a new signature to an existing relationship type. New labels and types
are usable by the next transaction. The optional fourth argument declares the
immutable merge-key fields for a **new** relationship type. Keys become declared
properties; they must be distinct valid property names. Omitting the argument
preserves an existing type's identity. An explicit different key, or adding a
key to an existing unkeyed type, is rejected. Creating the type and its keys is
atomic with the catalog transaction; it does not create historical revisions.
See [keyed relationships](temporal-data.md#keyed-relationships).

## Index states

`CALL db.indexes() YIELD label, property, state, name` reports one row per
index. `state` is:

- `populating`: declared online and still being backfilled. Every write that
  touches the label maintains its entries from the moment it was declared, but
  queries do not use it and scan the label instead.
- `scalar_equality_ready`: built; queries use it.
- `declared_only`: the store has no global readiness marker (a legacy store);
  reapply the ontology offline to rebuild it. See [indexes](indexes.md).

The default index name is `index_<Label>_<property>`; ontology declarations use
the same default. `IF NOT EXISTS` turns an existing index with the same name or
on the same property into a no-op, and `IF EXISTS` does the same for a missing
index on drop. Without them both are errors.

The backfill runs in a background thread per database. It handles 1,024 nodes
per transaction and records its position in a job key outside the catalog, so
it never makes writers conflict while it runs and it resumes after a restart.
A batch whose nodes a writer changes first runs again after it. Only the
last batch rewrites the catalog to mark the index ready, in turn with the
running writers. Offline commands (`brainwire cypher`, `db check`) do
not run the backfill; an index created there stays `populating` until a
server opens the database. Embedded users call `Database::build_pending_indexes`
or `Database::index_step`.

`DROP INDEX` removes the declaration at once, so queries stop using it, and
deletes its entries in background batches. Recreating an index on the same
property is refused until those entries are gone, usually within seconds.

`db check` validates index entries only for ready indexes.

## Interaction with the ontology file

Indexes created with `CREATE INDEX` survive a later `db apply-ontology` even
though the file does not list them, and an index that is still populating
keeps populating. An ontology index dropped online comes back the next time
the same file is applied. On a legacy store the offline path rebuilds every
declaration at once, which also completes any online build.

## Dropping a property

`db.dropProperty` undeclares a node property. It is refused while an index
covers the property; drop the index first. Stored values stay under the
retired column id, which no reader maps to a name, so they are not returned by
`n.property`, `keys(n)`, `properties(n)` or `db.schema()`. They are purged when
their node is next written. The id is never reused, so re-declaring the
property later (online or through the ontology file) starts empty. Writing the
same name after the drop stores an undeclared property, readable as usual.
Relationship properties cannot be dropped.

## Limits

- Cluster (replicated) transactions refuse catalog changes with a `Forbidden`
  error. The background backfill writes locally, which replicas would not
  repeat; change the catalog on a standalone server or offline.
- `SHOW INDEXES` alone is an alias for `CALL db.indexes()`. With a kind
  (`SHOW FULLTEXT INDEXES`), a `YIELD` or a `WHERE` it lists every index with all
  its columns; see the [Cypher guide](local-cypher.md) for supported fields.
- Labels and relationship types are dropped online only when they have no
  data: see [housekeeping](guides/housekeeping.md) (`dbms.housekeeping.dropLabel`).
