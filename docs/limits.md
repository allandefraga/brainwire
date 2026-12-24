# Current limits

What to plan for before you put real data in Brainwire. Each row links to the guide with the
details.

| Area | What to plan for |
| --- | --- |
| [Cypher](local-cypher.md) | The engine supports a subset of Cypher. Nodes have a single label. Applications record history as events. There are no automatic revisions or `AS OF` reads. |
| [Search](fulltext.md) | A phrase reads the text of the documents that hold its words. Stemming is unavailable. |
| [Vectors](vectors.md) | A search compares every vector of the label, so its cost grows with them: about 120 ms (p50) for one million of 768 dimensions. No indexes on relationships, on replicas or on virtual graphs. |
| [Memory](memory-defaults.md) | The process can exceed configured query budgets. Sorts, grouping and DISTINCT can spill to disk (`server.query_spill_mib`, default 16 GiB). One large `collect()` list, writes after a large MATCH and UNION results still need memory. A query waits up to `server.admission_wait_ms` (default 900,000) and [can still be refused](query-allocation-guards.md#waiting-for-memory) after that. Sizing: [memory defaults](memory-defaults.md), [benchmarks](../BENCHMARKS.md#memory-sizing-and-matrix-results). |
| [Bulk load](online-bulk-load.md) | A session of any size works in `budgetBytes` of memory (default 1 GiB). It needs [free disk](online-bulk-load.md#any-size-in-bounded-memory) beside the final size of the load, and is dropped after 900 s without calls. Publish takes that database out of service for a moment. Any other write to the loaded labels or relationship types during the session makes publish refuse, and one to another relationship type may. |
| [Indexes](relationship-property-indexes.md) | The first valid relationship index declaration upgrades a standalone graph. Bulk loads maintain the index. Quorum replicas and older binaries reject the upgraded format. |
| [Virtual graphs](virtual-graphs.md) | Read-only, on a standalone server only. Wide scans have a row cap. Queries with local aggregation or LIMIT can stage pages in DuckDB. Restricted aggregates require an exact ACL for remote execution. Validate against your warehouse before deployment. |
| [Ingestion](duckdb-sync.md) | Snapshot sync needs a private journal and exclusive ownership of mapped IDs. A multi-batch sync does not publish the entire graph atomically. |
| [Access](../SECURITY.md) | A matching explicit deny overrides every reader grant. The demo has no authentication. Shared deployments require service credentials and verified transport. Both endpoints must be visible to read a relationship. |
| [Recovery](checkpoints.md) | Test a restore before relying on a deployment. Standard templates run one instance. Three-voter replication is experimental. |

## Short and long queries

A read that has run for 50 ms counts as long. While short statements and writes keep arriving, all
long reads together get the CPUs those leave free, and never less than half of the machine. With no
short statement around, a long read uses every CPU.

A long read therefore takes longer on a busy server. The time it steps aside does not count in
`server.query_timeout_ms`, but it does count in a timeout the client sends with the transaction. A
read inside a transaction that already wrote never steps aside, because others may be waiting for
the nodes it holds.

Read the [operator checklist](beta-operator-checklist.md) before a deployment that matters.
