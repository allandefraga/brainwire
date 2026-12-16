# Materialized virtual graphs: one mapping, incremental refresh

Status: **approved**, 2026-12-03 (approved by the owner); M1 implemented (offline) ([plan](../superpowers/plans/2026-12-03-vgraph-materialize-m1.md)). Roadmap item
[#47](../../ROADMAP-v2.md#4-lakehouse-ingestion-and-virtual-graphs). Builds on
[virtual graphs](2026-12-02-virtual-graphs.md) and the
[DuckLake sync](../parallel-ingestion.md#ducklake-full-load-then-incremental).
Every number below is a target unless it links a measurement.

## Why

Applications that keep their facts in a lake or a warehouse often copy them into
a graph database with a job that rewrites everything. On millions of rows such a
job takes hours, so the graph is stale and the job is expensive. A virtual graph
removes the copy, but some workloads still want a stored graph: deep traversals,
writes on top of the facts, or a store that does not depend on the source being
up.

What a user wants is the stored graph without the job: describe the tables once,
load them once, and from then on apply only what changed, in seconds.

## What exists

- **Virtual graphs** (V1.1): a mapping from tables to labels, relationship
  types, properties and ACL columns, read in place over DuckDB, a directory of
  DuckDB files or DuckLake. The differential oracle proves that a virtual graph
  answers like the same data loaded into a stored graph.
- **DuckLake sync** (Python example): full load, then the DuckLake change feed,
  in parallel guarded batches with a durable cursor and lease. Measured
  ([guide](../parallel-ingestion.md#reproduce)): 1,000,000 nodes with ACL in
  12.9 s and 900,000 edges in 6.1 s; a cycle of ~100,000 upserts and ~21,000
  deletes in under 5 s; a rerun with no new snapshot in 0.4 s.
- **DuckDB sync** (Python example): snapshot comparison for one table.

The pieces work, but they are three tools with three mapping formats, run from
a checkout, writing over Bolt.

## Proposal

One mapping, two uses. The virtual-graph mapping becomes the contract for a
stored copy as well:

```sh
brainwire vgraph materialize lake --into lake_copy            # first run: full load
brainwire vgraph materialize lake --into lake_copy            # later: only changes
brainwire vgraph materialize lake --into lake_copy --full --prune   # reconcile
```

```mermaid
graph LR
  M[Mapping] --> V[Virtual graph<br/>read in place]
  M --> R[materialize]
  S[(DuckDB, directory,<br/>DuckLake, warehouse)] --> V
  S -->|changes since cursor| R
  R -->|batched writes, same transaction as cursor| G[(Stored graph)]
  O[Differential oracle] -.->|same answers| V
  O -.-> G
```

### Change detection, per source

| Source | Changes since the last run | Deletes |
| --- | --- | --- |
| DuckLake | `ducklake_table_changes(cursor, target)`, collapsed per key (as the sync does today) | from the feed |
| DuckDB file or directory | a content hash per key, kept in a side table in the data directory; compare with the source | keys missing from the source |
| Warehouse without a feed (for example Redshift) | a declared watermark column (`updated_at > cursor`), read through DuckDB's Postgres scanner or an export | a key-set anti-join, on `--prune` or on a schedule |

A run pins the source snapshot, computes the changed keys in DuckDB, and writes
upserts and deletes in batches. Unchanged keys write nothing: an identical
source writes zero rows (roadmap item 18).

### Writing

M1 runs inside the `brainwire` process, not over Bolt: the server already opens
the source for the virtual graph, and the store already applies batches. Each
batch writes nodes (properties plus the node ACL from the mapping's `acl`
columns) or edges, and the cursor advances in the same transaction as the last
batch. One materialization per target graph holds a lease (fencing, roadmap
item 20). Nodes before edges; an edge whose endpoint is missing is counted and
retried on the next run.

### Correctness

The differential oracle already loads the same data into a stored graph and
compares every query for three readers. Materialization replaces that loader:
the oracle then proves, query by query, that a materialized graph equals the
virtual one, after the first load and after each change cycle.

## M0 measurement (2026-12-03)

The existing DuckLake sync, release build on a laptop under some load, 4
workers, 500-row batches, tables one after another, on a per-element export of
4 labels and 4 relationship types with 1,000,000 rows each (UUID keys, ACL
lists on every node):

| Run | Seconds |
| --- | --- |
| First load, each node table with ACL (1M rows) | 17.9–23.3 |
| First load, each edge table (1M rows) | 9.8–10.3 |
| First load, all 8 tables (8M rows) | 125 |
| Incremental, nodes: 110,000 upserts, 10,000 deletes | 3.9 |
| Incremental, edges: 19,722 endpoint moves | 1.6 |
| No new snapshot, per table | 0.6–0.9 |

Server peak RSS about 1.3 GiB. Counts and spot checks matched the lake. Two
findings shape M1:

- **Dangling edges.** Deleting a node in the lake while its edge rows stay
  makes the next edge run fail ("both endpoints … must already exist"); the
  missing-endpoint policy is bound into the checkpoint, so it cannot be relaxed
  for a retry. M1 should treat an edge whose endpoint is gone as deleted (the
  stored graph already removed it with the node) and report it, not stop.
- **Idle cost.** A no-change run is dominated by process start and attaching
  the lake (0.6–0.9 s per table). In-process refresh over all tables of a
  mapping should make it one attach per run.

## M1 measurement (2026-12-03)

`brainwire vgraph materialize`, release build, same data and change cycle as M0
(10% of one node table updated, 1% deleted, 1% inserted; 2% of one edge table
moved; dangling edges left in place), default settings (DuckDB 1 GiB, 2
threads), one run each, laptop under some load:

| Run | First version | Diff inside DuckDB | M0 |
| --- | --- | --- | --- |
| First load, 8 tables (8M rows) | 307 s (needed 12 GiB of DuckDB memory) | 102.2 s | 125 s |
| No change, 8 tables | 17.9 s | 4.2 s | ~6 s (0.6–0.9 s per table) |
| Incremental | 25.8 s | 6.1 s | 5.5 s (two tables only) |
| `--full` over the loaded graph | not measured | 145.7 s | n/a |
| Peak RSS | 4.5 GB | 2.1 GB (first load), 2.2 GB (`--full`); 1.3 GB (no change) and 2.2 GB (incremental) measured before the cap | 1.3 GiB |

The first version joined a key table against the whole source table once per
batch and held every key and hash in the process. The second keeps the state as
Parquet files, diffs them inside DuckDB, and reads full rows in one streaming
scan per table. Materialize opens the target store with a 1 GiB block cache and
256 MiB of memtables unless set explicitly (with the server's 10 GiB default the
first load peaked at 2.8 GB and `--full` at 5.9 GB). Peak RSS is then DuckDB's
1 GiB limit plus that cache: 2.1–2.2 GB, just above the 2 GB aim. The no-change floor
is hashing every source row: 4.2 s for 8M unchanged rows at 2 threads.

## Plan

- **M0:** measure the existing sync on 1M-row per-element tables (done, above);
  next, accept the virtual-graph mapping in it (one translation function).
- **M1:** `brainwire vgraph materialize` in Rust, DuckLake and DuckDB sources,
  in-process writes, cursor and lease in the graph, oracle on the materialized
  graph.
- **M2:** scheduled refresh in the server (`refresh_interval` per graph) and a
  status row in `vgraph status`.
- **M3:** warehouse sources with a watermark (Redshift first), through DuckDB's
  scanners.

## Targets (not measured)

- First load of 1M nodes and 1M edges with ACL: under 15 s on a laptop.
- A run with no change: under 1 s. 100,000 changed keys: under 5 s.
- Peak memory bounded by the batch size, not the table size.

## Non-goals

Entity resolution across sources (the application resolves entities and writes
the resolved tables; the mapping reads those), writes back to the source, and
two-way sync.

## Open questions

- Edges keyed by `edge_id` versus by endpoint pair: the sync refuses keyed
  relationship types today; per-element exports key edges by id.
- Whether `materialize` should own the target graph exclusively (simplest) or
  share it with other writers by label.
