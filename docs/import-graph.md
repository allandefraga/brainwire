# Import a graph from Neo4j or FalkorDB

One command copies a graph from Neo4j or FalkorDB into an empty Brainwire graph and can then check
the copy. It reads through the official drivers, writes through an
[online bulk load session](online-bulk-load.md), and keeps memory bounded: rows stream in batches.

```mermaid
flowchart LR
  S[("Neo4j / FalkorDB")] -->|"schema, then rows in batches"| I["python -m brainwire.graph_import"]
  I -->|"db.bulk.nodes / edges, one publish"| B[("Brainwire, empty graph")]
  I -.->|"--verify: counts and digests"| S
  I -.-> B
```

> **Experimental.** Options and output may still change.

> **Permissions are not copied.** The source's roles are not read, and no node gets an
> [`acl`](node-acl.md): an unrestricted login reads all of the copy, a restricted one no ordinary row
> until you write the ACLs.

## Run it

Passwords come from the environment, never from arguments, and are never printed.

```sh
export GRAPH_IMPORT_SOURCE_USER=neo4j GRAPH_IMPORT_SOURCE_PASSWORD=...     # source login, if it has one
export GRAPH_IMPORT_TARGET_USER=admin GRAPH_IMPORT_TARGET_PASSWORD=...     # Brainwire login, if it has one

# 1. see the plan and the mapping; nothing is written and the target is not contacted
python -m brainwire.graph_import --from bolt://neo4j-host:7687 --from-database neo4j \
  --to bolt://brainwire-host:7687 --database shop --dry-run

# 2. copy, then compare
python -m brainwire.graph_import --from bolt://neo4j-host:7687 --from-database neo4j \
  --to bolt://brainwire-host:7687 --database shop --verify
```

The source is chosen by the URL: `bolt://` or `neo4j://` for Neo4j, `falkor://host:port` for FalkorDB
(`--from-database` is then the graph name; the `falkordb` package must be installed). The target
graph must exist and be empty. Create a new one first, for example `CREATE DATABASE shop`.

| Option | Meaning |
| --- | --- |
| `--label-order A,B` | A node with several labels is stored under the first label of this list that it has. Required when the source has such nodes. |
| `--dry-run` | Print the plan, the mapping and what does not carry over. |
| `--verify` | After the copy, compare source and target. |
| `--verify-only` | Compare without copying (a later check, or after a restore). |

Exit code 0 is success, 1 a failure or a difference found by verify, 2 a refusal (target not empty,
or a label order is needed).

## Mapping rules

| Source | Brainwire |
| --- | --- |
| Node | One label (its main label) and an `entity_id`. |
| `entity_id` | The value of the main label's single-property uniqueness constraint when there is one; otherwise `id:` plus the source's own node id. |
| Other labels of a node | Kept in the list property `_labels`. |
| Relationship | Same type, between the `entity_id`s of its ends. Parallel relationships and self loops are kept. |
| Type with parallel relationships | The relationships get a `rel_id` property (the source id) as their merge key. Other types are loaded without a key. |
| Names that are not valid identifiers | Changed to letters, digits and `_` (an `x_` prefix if they start with a digit or `acl_`). A source property named `entity_id`, `_labels` or `rel_id` gets a `src_` prefix. The plan lists every change. |
| Property values | Booleans, integers, floats, strings, dates, times, datetimes, durations and lists keep their type. Vectors are lists of floats. |
| Range indexes | `CREATE INDEX` on the main label or type. |
| Full-text indexes on nodes | `CREATE FULLTEXT INDEX`. |
| Vector indexes | `CREATE VECTOR INDEX` with the same dimension and `cosine` or `euclidean`. |

Indexes are created after the load, because a label with a full-text index cannot be bulk loaded.

## What does not carry over

Nothing is dropped silently: the plan lists it, and the copy reports how many rows were affected.

- Points, byte arrays (Brainwire cannot store them in a property). FalkorDB returns a point as a map,
  so a map-shaped value is reported the same way. Neo4j does not store maps as properties.
- Nodes without a label, and the relationships that touch them.
- Composite, text and point indexes, relationship full-text indexes, and constraints other than a
  single-property uniqueness one (existence, type, node key).
- Users, roles, database settings, procedures.
- Source node ids: only the keys above survive.

FalkorDB cuts every result at `RESULTSET_SIZE` rows (10,000 by default) without an error, so the
importer reads a FalkorDB graph by ranges of node ids and halves a range whose result comes back
full. It sets a long query timeout (FalkorDB's own is one second). It fails, never truncates, if one
node alone has more relationships than the limit.

## When it fails

The load is one bulk session. If anything fails before the final publish, the session is aborted and
the target graph holds no rows from the run (empty labels and relationship types may exist). Fix the
cause and run the same command again. If the target already has nodes the command refuses and changes
nothing.

## Verify

`--verify` streams both graphs once more and compares, per label and per relationship type, the row
count and a digest of every property of every row. It exits with 1 and names the label or type
that differs.
