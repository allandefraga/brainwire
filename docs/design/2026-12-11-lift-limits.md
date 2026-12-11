# Lifting the current limits (2026-12-11)

Status: items 1–4 and 4b done on `feat/lift-limits`; the rest are ranked for
later.

The deployment this ranks for: one Brainwire container per tenant, stored graphs
plus virtual and hybrid graphs over a lake (Delta through Unity Catalog, OneLake,
DuckLake) and warehouses (Redshift, Databricks), and agents that send Cypher
(`run_cypher`) they write themselves. What hurts that deployment most is an
agent query that is refused for no clear reason, a virtual source that cannot
be read without hand configuration, memory that grows past what the container
was sized for, and an operator who cannot see what a graph is made of.

## Ranking

| # | Item | Value | Effort | Round |
|---|------|-------|--------|-------|
| 1 | Unity: detect the S3 bucket region when the spec gives none | High: a bucket outside `us-east-1` fails today with "redirect without LOCATION" unless the operator sets `region` | Small | this |
| 2 | Virtual Cypher: more functions agents use, and every refusal says what is unsupported and what to do instead (SQL for big aggregates) | High: agents retry blindly on a bare refusal | Medium | this |
| 3 | Virtual DuckDB memory counted under `[memory]` (`memory.virtual`, one total for all graphs) | High: N graphs used N × `virtual_duckdb_memory_mib` on top of every other budget | Medium | this |
| 4 | `db.schema()` lists attached virtual labels and links (marked `virtual`, with the source kind); the connected TUI shows them | Medium: agents and operators discover the whole hybrid graph | Medium | this |
| 4b | Operator view: `db.storage()` (disk, WAL, RocksDB per column family), process RSS in the Memory view, internal and empty types tagged in the ontology | High: "where is the disk?" and leftover types were the first questions in a live session | Medium | this |
| 5 | Virtual `UNWIND $list`, list comprehensions, quantifiers, map projections | Medium | Medium–large (each needs list values in SQL) | done (`feat/virtual-lists`) |
| 5b | Whole-statement pushdown to a warehouse: a join and its count or grouped aggregate (virtual→virtual edges, and virtual→stored links through the bind keys) run as one warehouse statement | High: counts over 1M-row Redshift edges time out or hit MemoryPressure today | Large: string key equality differs by collation (Redshift trailing blanks, case-insensitive databases), so it needs a per-source decision or integer-only keys, plus a differential suite against the stored oracle | done (`2026-12-11-warehouse-join-pushdown.md`) |
| 6 | Topology index (adjacency) for virtual graphs | Medium for multi-hop agents | Large | later |
| 7 | Graph-wide atomic cutover for DuckDB/DuckLake sync | Medium | Large | later |
| 8 | TLS certificate reload without restart | Low–medium | Small–medium | later |
| 9 | Native ANN and BM25 indexes | Medium (the platform has its own vector store today) | Large | later |
| 10 | Automatic revisions / `AS OF` | Low for now | Large | later |
| 11 | Multi-machine qualification | Low for a one-container deployment | Large | later |

Not here: durability stress and crash testing (separate branch), virtual-graph
ACL (separate branch).

## 1. Bucket region detection

A Unity storage location is `s3://bucket/path` with no region. When neither the
source's `region` nor `s3.region` is set and no custom `s3.endpoint` is
configured, Brainwire sends an unauthenticated `HEAD` to the bucket on the AWS
global endpoint and reads `x-amz-bucket-region` (S3 sends it on 200, 301 and
403). The answer is cached per bucket for the process. A failed probe is not
cached and leaves the secret without a region, as before.

## 2. Virtual Cypher

Added, with the stored engine's semantics: `nullIf` and `isEmpty` (rewritten
to `CASE` and `size() = 0`, which already match), `toBoolean` (boolean,
integer, string) and `stDev`/`stDevP` (`0.0` below two values). Left out:
`reverse` (DuckDB reverses grapheme clusters, the stored engine code points)
and `head`/`last` (they take a list, and lists are not values here yet; item 5). Every `NotSupported` from the virtual translator ends with a
hint: the supported alternative when there is one, otherwise "run SQL on the
source". Result-too-large and source-memory errors suggest aggregating in SQL.

## 3. Virtual memory under `[memory]`

New key `memory.virtual`, opt-in (default `0`, no shared total): with a
detected default, a server opening many graphs at the default 1 GiB each would
start refusing the third one, which breaks existing deployments. Every
DuckDB instance (serving or cache build) reserves its `memory_limit` from that
total when it opens and gives it back when it closes; it gets
`min(virtual_duckdb_memory_mib, what is left)`, and an open that would get less
than 64 MiB fails with a clear error. The sum of DuckDB memory limits can no
longer exceed `memory.virtual`, and the budget summary counts it. DuckDB's
`memory_limit` bounds its buffer manager, not every allocation; the RSS
admission still sees the whole process.

## 4. Schema of hybrid and virtual graphs

`db.schema()` on a hybrid graph appends the readable attached graphs' labels,
relationship types and links. Each such entry carries `virtual: true`,
`sourceKind` and `graph` (the attached graph). On a virtual graph every
entry carries the same keys. Stored entries are unchanged. The connected TUI
reads the keys and marks virtual types and links with their source kind.

## 4b. Operator view

`CALL db.storage()` (instance administrators, like `db.memory`) reads only
file metadata and RocksDB properties: directory, SST and WAL bytes, the newest
SST time, the `.vgraphs` size, free volume space, and per column family
`cur-size-all-mem-tables`, `num-immutable-mem-table`,
`estimate-pending-compaction-bytes`, `estimate-live-data-size` and SST files
and bytes per level. The connected workspace shows it in a fifth pane, Disk.
The Memory view shows `processRssBytes` against `processLimitBytes` above the
pool counters. The ontology list tags `_`-prefixed labels internal and stored
labels with no node empty, from one `LIMIT 1` seek per label; there is no
cheap live count per label (the per-type ID counter is not one), so no count
is shown.
