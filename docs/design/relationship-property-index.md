# Relationship property index design

See [Index relationship properties](../relationship-property-indexes.md)
for activation and Cypher examples.

## Storage and format

A standalone graph creates a separate RocksDB column family on the first valid declaration,
named `relationship_index_v1`. Older writers refuse a graph with this
column family. New binaries detect it when reopening the graph, including
from a checkpoint. Dropping declarations keeps the column family. Quorum
apply, prepare and server startup reject the indexed format.

A forward key contains the type, property name, encoded scalar and full
physical outgoing edge key. Parallel relationships retain distinct entries
even when their property values match. A reverse key maps a property and
edge back to its forward key for updates and deletes. These entries are
independent of relationship identity and keyed `MERGE`.

The bulk loader emits both entries after merging repeated keys. Recovery of
an interrupted publication reads the outgoing edge suffix of each entry and
removes pairs whose source belongs to the unpublished node ranges.

## Population and writes

The catalog and a durable build job are committed with the declaration.
The worker scans outgoing keys with a durable cursor, at most 1,024
physical keys per transaction. It limits estimated retained entry bytes
per batch and estimated allocation to decode an indexed field to 4 MiB
each. An oversized existing field moves the declaration to a durable failed
state. A separate drop job cleans up old entries in bounded batches.

Writes maintain forward and reverse keys in the same transaction as edge
adjacency. This covers ordinary and keyed `MERGE`, property changes, edge
deletion and both detach deletion paths. The builder records an outgoing
row dependency before indexing it. Writers track reverse keys, including
absent keys, so a builder that commits first can conflict with a concurrent
delete or property removal. A small definition record per type rejects
stale catalog writes. The final build batch publishes readiness atomically.
The offline consistency check verifies the stored key pairs and checks
coverage of representable values in ready indexes.

## Candidate selection

The executor checks for a ready index at an eligible one-type expansion
with a property equality or range conjunct. It probes conservatively and
reevaluates the full predicate, pattern and endpoint visibility. If the
plan uses partitioned anchor scans or the probe cannot safely represent
the predicate, the executor keeps its ordinary access path.

Strings use an escaped, order-preserving encoding of up to 64 KiB of
source bytes. Numeric keys use an ordered float encoding, and converting an
integer to float is monotone. Long strings and neighboring large integers
can share a key. Inclusive byte bounds retain those candidates even for a
strict Cypher inequality, and the exact predicate removes false matches.

Focused tests cover nonfinal backfill interleavings, checkpoint and reopen,
endpoint ACLs, boundary values and compatibility with legacy index
inventory clients.

## Why the format is not on by default

Assessed for 0.40.0-beta.7: turning `server.relationship_indexes` on for every
new graph is not safe yet. What blocks it:

- **Bulk loads.** `Database::bulk_loader` refuses a graph in the indexed format
  (the loader writes adjacency directly and would skip the index keys). Every
  new graph would lose the bulk initial load.
- **Quorum.** Replicated apply, prepare and replica startup refuse the format,
  so a standalone graph created with it can never be served by a quorum or
  restored into one from a checkpoint.
- **Downgrade.** The column family is permanent: an older binary refuses the
  volume, so a rollback after an upgrade would need a restore.
- **Write cost on every graph.** Each relationship write tracks the type's
  index definition and probes for index keys, also where no relationship index
  is declared.

The safe path is lazy: create the column family on the first relationship
index declaration of a standalone graph (not a replica, no request ledger),
so graphs without such an index never change format and keep bulk loads. That
needs the declaration to add a column family to a shared, open database (today
`enable_relationship_index_format` takes `&mut Database` before sharing), and
the bulk loader to build index keys or refuse only graphs whose index is
declared.
