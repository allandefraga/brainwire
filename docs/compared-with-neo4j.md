# Brainwire and Neo4j: a side-by-side comparison

Both are property-graph databases that run on disk, speak Cypher and talk to your application over Bolt. They are different in age, scope and in one design choice. This page tries to be useful to someone who has to choose, so it spends as much space on what Neo4j does better as on what Brainwire does.

**Read this first.**

- **We wrote one of the two.** We are the authors of Brainwire. We read every Neo4j claim on its official documentation page, on the day below, and link it. Where the documentation does not say something, we write "not documented" and do not guess. If we got something wrong, [open an issue](https://github.com/allandefraga/brainwire/issues) and we will fix it and say so here.
- **Versions.** Brainwire is **0.46.0**, released on 2027-01-02. Items that are new in 0.46 are marked with a dagger (†). Neo4j is **2026.11, the current release**, and the 5.26 LTS where it matters. Neo4j pages were opened on **2026-12-26**, except [N25], on 2026-12-31. The pages show the version selector and no page date, so "2026.11" is the version we read, not a date of last edit.
- **How the pages were read.** We opened each page and took notes on what it states. When we paraphrase, we paraphrase; when the page did not say, we say that. Edition marks that were blank on a page (some tables lost their check marks when we read them) are reported as "not stated on the page".
- **Measurements.** The section [Measured results](#measured-results) compares 0.46 with Neo4j Community 5.26, starting with where Neo4j is ahead. The tables before it compare features, not speed.
- **Trademarks.** Neo4j, Cypher, Bloom, Aura and other names are trademarks of their owners and are used here only to identify the products. Brainwire has no affiliation with, and no endorsement from, Neo4j, Inc.

Source tags look like [N1] for Neo4j pages and [B1] for Brainwire documents. They are listed at the [end](#sources).

## The short version

| | Brainwire 0.46 | Neo4j Community | Neo4j Enterprise (self-managed) |
|---|---|---|---|
| Best known for | The database answers each reader as if the data they may not see did not exist | The most widely used graph database, with a large ecosystem | Everything in Community plus clustering, online backup, role-based security |
| License | Apache-2.0 [B1] | GPLv3 [N1] | Commercial, under the Neo4j Software Agreement [N1] |
| Age and maturity | Young. Public beta line; one maintainer | Long track record | Long track record, vendor support |
| Where it is weak | One label per node, one instance, no web UI, a subset of Cypher | One database, roles are an Enterprise feature, no online backup | Cost and licensing |

## Detailed comparison

### License and cost

| | Brainwire 0.46 | Neo4j Community | Neo4j Enterprise | Aura (managed) |
|---|---|---|---|---|
| License | Apache-2.0, the whole server, no paid edition [B1] | GPLv3. The licensing page describes the developer offerings as generally free and for internal, non-production use, and points to the GPLv3 text; read the license for your case [N1] | Neo4j Software Agreement and a Software Evaluation Agreement; the page says only the documents in your order form apply [N1] | Managed service; tiers Free, Professional, Business Critical and Virtual Dedicated Cloud [N2] |

We do not compare prices. Brainwire has no paid edition. Neo4j prices are on its own pricing page.

### Data model

| | Brainwire 0.46 | Neo4j |
|---|---|---|
| Labels | **Exactly one label per node**, fixed when it is created. `CREATE (:A:B)` and `SET n:B` are refused [B2] | Nodes may have several labels. The access-control limitations page discusses nodes with multiple labels [N3] |
| Parallel relationships | One relationship of a type between two nodes in each direction, unless the type has a merge key [B2] | Not stated on the pages we opened; relationship limits for the block format are "no defined upper bound" for Enterprise and 2^35 for Community [N4] |
| Schema | Schema first: declare labels with `db.createLabel` and relationship types with `db.createRelationshipType` before writing; every node needs `entity_id` [B3] | Labels appear when written (as the Brainwire driver page puts it for Neo4j 5.26) [B3]. Constraints can be added [N5] |
| Property types | Strings, numbers, booleans, dates, times, durations, lists, maps in properties; no 2D/3D `Point` (refused) [B3] [B4] | Includes `Point`. Native `VECTOR` properties need the block format, which is in Community from 2026.11 [N6] [N4] |
| Time travel | None. Model history as events [B5] | Not documented on the pages we opened |

### Cypher coverage

| | Brainwire 0.46 | Neo4j |
|---|---|---|
| Language | A subset of Cypher over Bolt 5.4. Passes 3,813 of 3,897 scenarios (97.8%) of the openCypher TCK; 27 are accepted differences and 57 need a graph model Brainwire does not have (multiple labels) [B6] | Cypher 25 is the current language; since 2025.06 new features go only to Cypher 25 and Cypher 5 is frozen [N7]. The page does not mention GQL or openCypher conformance |
| Not supported in Brainwire | `LOAD CSV`, spatial types other than lat/long points, `CALL {} IN CONCURRENT TRANSACTIONS` [B3] | Not applicable |
| Vector and text search syntax | `db.index.vector.queryNodes` and `db.index.fulltext.queryNodes` procedures [B7] [B8]. **No `SEARCH` clause** | `SEARCH` clause is preferred (vector since 2026.01); the older procedures are deprecated [N6] [N8] |
| Bolt | 5.4 [B4] | The drivers page of Brainwire lists Neo4j as 5.8 [B4]; Neo4j's own page on Bolt versions was not opened |

### Transactions and isolation

| | Brainwire 0.46 | Neo4j |
|---|---|---|
| Isolation | A transaction reads from a snapshot taken at `BEGIN`. The first transaction to commit wins; one that read or changed something changed meanwhile fails at `COMMIT`. The docs do not use the name of a standard isolation level [B9] | Read-committed by default; stronger behaviour can be obtained by taking write locks explicitly [N9] |
| Concurrent writers of the same node | †A statement that meets another writer of the same node waits its turn (up to 5 s) and runs on what the other committed, for the first statement of a transaction. Later statements may still get `Transaction.Outdated`, so keep the driver retry [B9] | Locks taken automatically; deadlocks are detected and the transaction ends with a transient error to retry [N9] |
| Locks | No locks on reads; no deadlocks documented for the waiting case [B9] | Write locks on changed entities; `db.lock.acquisition.timeout` defaults to 0 (off) [N9] |

### Durability

| | Brainwire 0.46 | Neo4j |
|---|---|---|
| Acknowledgement | A commit is acknowledged after the write-ahead log is synced (`sync = true`); concurrent commits share one fsync [B10] | Transaction logs hold every change; the page we opened does not describe fsync or when a commit is acknowledged, and no setting to relax flushing [N10] |
| Test evidence | On a Linux ext4 volume, more than 900 simulated power cuts and 400 forced kills lost no acknowledged commit [B10] | Not documented on the page we opened |
| Caveat | On macOS the bundled RocksDB uses `fdatasync`, not `F_FULLFSYNC`, so a laptop losing power can lose recent commits. Run production on Linux [B9] | Not documented |

### Storage and memory

| | Brainwire 0.46 | Neo4j |
|---|---|---|
| Engine | RocksDB, one database per graph, one shared block cache [B10] | Own store formats: `aligned`, `standard`, `high_limit`, `block`. In Community, `block` is generally available and the default for new databases from 2026.11; before that `aligned` was the default [N4] |
| Capacity (documented) | No numeric capacity limits stated in the limits page [B11] | Block format, Community: 2^35 nodes and relationships; Enterprise: 2^48 nodes, no defined upper bound on relationships [N4] |
| Memory model | Reads the container memory limit and sizes its own cache, memtables and query budgets (cache one quarter of memory) [B12]. A graph much larger than memory is read through the OS page cache | JVM heap plus page cache plus off-heap areas. The sizing page treats store size as the target for the page cache and does not address data larger than memory. Vector indexes are loaded into OS memory, not the page cache [N11] |
| Little memory, large graph | On a laptop in a container with 1 GiB and 4 CPUs: a graph of 21 million nodes and 29 million relationships (3.3 GB) started in about 1 s and served 544 reads/s beside 22,675 node writes/s for 20 s. It is slow where a query must touch most of the graph: `ORDER BY ... LIMIT 3` over 18 million nodes took 12 to 16 s, and `count(DISTINCT ...)` hit the 30 s limit [B11] | No equivalent run published by Neo4j that we opened |
| Memory safety | Query memory is accounted, not hard-capped: "the process can exceed configured query budgets" [B11] | Per-transaction and per-database memory limits exist (`db.memory.transaction.max`) [N11] |

### Indexes

| | Brainwire 0.46 | Neo4j |
|---|---|---|
| Kinds | Equality and range on node and relationship properties, list-element indexes, full-text, vector [B13] | Range, text, point, token lookup, full-text, vector [N12] |
| Constraints | No constraint statements in the pages we read; the entity key is built in [B13] | Uniqueness is not marked Enterprise-only; existence, type and key constraints are Enterprise [N5] |
| Notable in 0.46 | †Indexes of a label build together and share one read; `ORDER BY` an indexed property with `LIMIT` reads only the page [B13] | Not compared |

### Full-text search

| | Brainwire 0.46 | Neo4j |
|---|---|---|
| Engine | Own BM25 index; words, phrases, prefixes, typing errors. No wildcards inside a word, field boosts, stemming or relationship indexes [B8] | Apache Lucene; analyzers per index (the page names `english`, `swedish`; list with `db.index.fulltext.listAvailableAnalyzers()`); Lucene query syntax; scores per query [N8] |
| Language support | Standard analyzer only (no stemming) [B8] | Several analyzers and custom analyzers [N8] |
| Under restricted access | Scores use statistics of the documents the reader may see; the property tests cover it [B14] | Lucene cannot check each result against the rules, so Neo4j excludes any result that might violate them: results can be partial or empty [N13] |

### Vector search

| | Brainwire 0.46 | Neo4j |
|---|---|---|
| Method | **Brute force**: compares every vector of the label in a one-byte form, then scores the best candidates exactly. A neighbour can be missed among very many that are almost equally near. About 120 ms (p50) for one million vectors of 768 dimensions [B7] | **Approximate** nearest neighbours: Lucene HNSW; quantization options; 1 to 4096 dimensions; `cosine` or `euclidean` [N6] |
| Scaling | Cost grows linearly with the vectors of the label; no index on relationships, replicas or virtual graphs [B11] | Index-based, so it scales differently; one vector index per label-property pair [N6] |
| Filters | Combine with the rest of the query; hybrid text plus vector ranking in one query [B7] | Since 2026.01, extra properties in the index for `SEARCH ... WHERE` filters [N6] |
| Restricted reader | Candidates are judged before ranking; the reader sees what a graph without hidden nodes would return (with a documented chance of misses) [B14] | Partial or empty results possible, as above [N13] |

If you have tens of millions of vectors and want millisecond answers, today the index in Neo4j is the right tool.

### Access control

This is the main design difference, so it gets the most space.

| | Brainwire 0.46 | Neo4j Community | Neo4j Enterprise |
|---|---|---|---|
| Users and roles | A policy file of service principals (static token or, †, a token from your identity provider), each with graph grants `read`, `write`, `admin`; no role objects and no user DDL; †the file is re-read every 5 s [B15] [B16] | A limited set of user management functions; the page does not itemize them [N14] | Native users and roles with built-in roles (`reader`, `editor`, `publisher`, `architect`, `admin`) and custom roles [N14] [N15] |
| Sub-graph control | Per **node**: each node carries an allow list and a deny list; a deny wins [B14] | Not available (the access-control pages are Enterprise) [N14] | By label, relationship type and property; property-based rules, with one property per rule [N14] [N16] |
| What a restricted reader sees | The same answer as on a graph from which the hidden nodes, relationships and properties were deleted, apart from the limits listed below in this table: rows, values, scores, counts, shown ids, or the same error. A relationship shows only when both ends show [B14] | n/a | Inaccessible data is invisible without an error: a smaller graph [N17] |
| Counts | Counts include only visible records; stored totals are refused to restricted readers and counted over the visible nodes [B14] | n/a | Restricted users cannot use the counts store, so counts are slower than for an unrestricted user [N3] |
| Paths | Variable-length and shortest paths judge each node when reached; a hidden node is an unknown node [B14] | n/a | The pages we opened do not describe paths |
| Scores and ids | Full-text scores count visible documents only; `id()` and `elementId()` are scrambled so they do not reveal how many nodes exist [B14] | n/a | Full-text and vector results can be partial or empty [N13] |
| Failure mode of a missing rule | Fail closed: no access list means hidden; a policy that delegates visibility refuses a reader without a declared policy [B14] | n/a | A `DENY` whose criteria cannot be evaluated (for example a missing property) does not apply, so a broader grant can expose the data; the page recommends least privilege and constraints against nulls [N3] [N16] |
| What it does not cover | Names of labels and properties, timing, resource use, activity, text beyond the first 4,096 words of a long document. [B14] | n/a | Not itemized |
| Writes by restricted readers | Refused: a restricted reader writes nothing [B14] | n/a | Write privileges raise errors [N17] |
| Granularity of grants | Static per principal, or the application attaches the caller's claims to each read transaction (`brainwire_visibility`). Claims must come from a trusted backend; the database does not look up users [B14] | n/a | Privileges are managed inside the database with Cypher commands [N15] |

Two things to take from this table.

1. For the same goal, Neo4j Enterprise gives you a **mature, rich model** (roles, privilege commands, label, type and property scopes), administered inside the database. Brainwire gives you a **simpler, stricter one**: a rule on each node, enforced by the engine on every read path, with a stated property and a test that tries to break it. If your permissions look like "this record belongs to these people", per-node lists fit. If they look like "analysts may not read the `salary` property", Neo4j's property privileges are the direct tool and Brainwire has `property_scope` only as a policy field for properties tied to source tables [B14].
2. Brainwire's per-node permissions are in the Apache-2.0 server. Neo4j's fine-grained control is, per its documentation, in Enterprise.

### Auditing

| | Brainwire 0.46 | Neo4j Community | Neo4j Enterprise |
|---|---|---|---|
| Audit log | †A file of JSON lines (logins, refused statements, writes, schema, database and permission changes; optional slow statements), mode 0600, rotated. Off by default. Parameter values are never written. The text of a statement is off by default and, when you turn it on, includes the values written in it [B17] | The log table marks `query.log` and `security.log` as Enterprise logs [N18] | `security.log` records logins, failed logins, administration commands and authorization failures; `query.log` records queries [N18] |

### Authentication

| | Brainwire 0.46 | Neo4j Community | Neo4j Enterprise |
|---|---|---|---|
| Methods | Random service tokens; †bearer tokens (JWT) of your identity provider, checked against public keys in a local file; the server never contacts the provider. TLS for Bolt [B15] [B16] [B18] | Native provider with `dbms.security.auth_enabled`. Other providers are described on a page marked Enterprise [N14] | Native, LDAP, SSO with OpenID Connect (the SSO page is marked Enterprise), plugins, Kerberos through an add-on [N14] [N19] |
| TLS | Bolt with TLS; the demo has no authentication and must stay on a trusted machine [B18] | TLS settings for Bolt and HTTPS; default `DISABLED` [N20] | Same [N20] |

### Backup and restore

| | Brainwire 0.46 | Neo4j Community | Neo4j Enterprise |
|---|---|---|---|
| Offline | Offline checkpoint copy and `db check` [B19] | Offline dump and load, consistency check [N21] | Same, plus the rest [N21] |
| Online | A checkpoint of a running graph (hard links, a moment, almost no disk). †A helper uploads only new files to S3-compatible storage, with `status`, `restore` and `prune`. Restore is offline. No point-in-time restore [B19] [B20] | Not in the Community list on the backup page [N21] | Online backup, backup chain aggregation, store copy [N21]. Point-in-time restore: not on the page we opened |
| Virtual graphs | †The backup contains their definition, not their data [B20] | n/a | n/a |

### High availability and scale

| | Brainwire 0.46 | Neo4j Community | Neo4j Enterprise | Aura |
|---|---|---|---|---|
| Replication | One instance. A three-voter Raft group exists and is **experimental**, tested on one machine only: a write waits for two of the three, a lost leader pauses writes for a few seconds, and cluster graphs have no typed properties and no full-text, vector or relationship indexes [B21] | No clustering [N1] | Clusters of up to 11 primaries (writes) and up to 20 secondaries (reads); automatic election among primaries [N22] | Managed; the Aura page does not detail clustering [N2] |
| Sharding | None | None | Sharded property databases, a separate subscription (Infinigraph) [N1] | Not stated |

If you need failover today, Neo4j Enterprise is the answer and Brainwire is not.

### Several databases

| | Brainwire 0.46 | Neo4j Community | Neo4j Enterprise |
|---|---|---|---|
| Support | †`CREATE DATABASE`, `DROP DATABASE`, `SHOW DATABASES` while the server runs; a grant can end in `*`; one process shares its cache across graphs [B22] | Exactly one standard database, plus `system` [N23] | Any number of standard databases [N23] |

### Reading external tables

| | Brainwire 0.46 | Neo4j |
|---|---|---|
| Feature | **Virtual graphs**: read-only graphs over DuckDB, DuckLake, Parquet and Delta files, Redshift and Databricks, translated to one SQL statement; **hybrid graphs** join them with stored nodes in one query. Experimental; standalone server only [B23] [B24] | **Virtual Graph** translates Cypher to SQL on lakehouses such as Databricks, Snowflake and BigQuery; read-only and with part of Cypher; generally available in Aura since November 2026, a preview on self-managed Enterprise, where GA is announced for the first quarter of 2027; not in Community [N24] [N25] |
| Permissions | The same rule as stored nodes, evaluated in SQL; tested against the in-memory rule [B14] | Not documented on the page we opened |

### Bulk load

| | Brainwire 0.46 | Neo4j |
|---|---|---|
| Online | `db.bulk.*` sessions load empty node types while the server runs, in bounded memory (†any size, memory set by `budgetBytes`), with parallel clients [B25] | `LOAD CSV` exists in Neo4j; we did not open that page in this round |
| Offline | `vgraph materialize` from a DuckDB file [B25] | `neo4j-admin database import` writes CSV (and Parquet) into the native format as fast as possible; the target must not exist or be empty; resuming a stopped import and creating indexes during import with `block` are Enterprise [N34] |
| Not available | `LOAD CSV` [B3] | n/a |

### Drivers and clients

| | Brainwire 0.46 | Neo4j |
|---|---|---|
| Drivers | The official Neo4j drivers connect. †CI runs one program per language against a server with authentication and TLS: JavaScript 5.28.3 and 6.3.2, Java 5.28.16 and 6.5.0, Go v5.28.7 and v6.4.0. Python is used by other tests but not in that suite; .NET and Rust are not run [B4] | Official libraries: Python, JavaScript, Java, .NET, Go, GraphQL, Spring Data, OGM [N26] |
| Differences seen | No `Point`; `neo4j://` lists one server; different error codes for memory and time limits; `DatabaseNotFound` becomes `Forbidden`; empty notifications [B4] | n/a |
| Extra | Own Python client; an optional read-only MCP server for AI agents that use the reader's permissions [B26] | Not compared |

### Tools

| | Brainwire 0.46 | Neo4j |
|---|---|---|
| Visual | A terminal workspace (TUI). **No web interface** [B1] | Neo4j Browser ships with Community and Enterprise [N27]. Bloom is a graph exploration application; the page does not state licensing and says that standalone Bloom is deprecated from 2027-01-01 [N28] |
| Admin CLI | `brainwire` (db, auth, checkpoints, config) [B16] | `neo4j-admin` with groups for dbms, server, database and backup [N29] |

### Monitoring

| | Brainwire 0.46 | Neo4j |
|---|---|---|
| Metrics | †`GET /metrics` in Prometheus format on its own port: connections, statement times, failures, memory, disk, audit lines. Off by default, no login on the endpoint. †A ready Grafana dashboard and alert rules with tests [B27] | Neo4j Ops Manager, CSV files and JMX; Graphite and Prometheus as export targets. The page is labeled Enterprise Edition [N30] |

### Extensions and analytics

| | Brainwire 0.46 | Neo4j |
|---|---|---|
| Procedures | No plug-in system and no APOC. A fixed set: `algo.*` (PageRank, BFS, shortest paths, WCC, label propagation, Louvain, betweenness, closeness, harmonic and eigenvector centrality, node similarity, triangle count and clustering coefficient, k-core, FastRP embeddings, minimum spanning forest, max flow) and `graph.*` (reachable, WCC, SCC, degree, PageRank). All of them count only what the reader sees [B14] [B28]. Each runs on one thread and loads its graph again on every call; there is no named projection to reuse and no machine learning pipeline | **APOC Core** and a separate APOC Extended; the page recommends Cypher where it has an equivalent [N31]. **Graph Data Science**: the Community build contains all algorithms with concurrency capped at 4 cores and 3 models; Enterprise lifts these limits and adds more [N32]. The library is much larger than the set on the left |

### Limits you should know about

| Brainwire 0.46 | Neo4j |
|---|---|
| One label per node [B11] | Capacity numbers in [N4]; clustering and sharding are Enterprise |
| One instance, no failover [B11] | Community: one database. Enterprise features are paid [N23] [N1] |
| Cypher is a subset [B6] | Cypher 25 [N7] |
| Vector search is exact and linear [B11] | Approximate, index-based [N6] |
| No stemming in text search [B8] | Analyzers with languages [N8] |
| Virtual graphs are read-only and experimental [B23] | Virtual Graph is read-only too; generally available in Aura, a preview on self-managed Enterprise [N25] |
| Query memory is accounted, not hard-capped [B11] | Memory limits per transaction and database [N11] |

### Maturity and ecosystem

| | Brainwire 0.46 | Neo4j |
|---|---|---|
| Age | Started in 2026. Public beta line. Releases are frequent and the changelog is long | A long-lived product, a version line with an LTS release (5.26) and calendar releases (2026.11) [N33] |
| Support | Community support on the issue tracker. No vendor support contract is offered by the project | Vendor support for Enterprise and Aura |
| Ecosystem | Bolt drivers from Neo4j, a Python client, an MCP server | Official libraries in several languages, Browser, Bloom, GDS, APOC, Ops Manager, a managed cloud [N26] [N27] [N31] [N32] [N2] |
| People | A single maintainer; the license is Apache-2.0 [B1] | A company |

## Choose Neo4j when

- You need **failover, replicas or sharding** today. Brainwire has one instance, and its replication is experimental.
- You need **several labels per node**, or you are migrating a model that uses them.
- You need **fine-grained roles and property privileges administered inside the database**, with a vendor behind them.
- You need **approximate vector search at scale**, **language analyzers** in full text, or the **`SEARCH` clause**.
- You rely on **APOC, Graph Data Science, Bloom or Ops Manager**, or on a **managed service** and **vendor support**.
- You need **`LOAD CSV`**, constraints beyond uniqueness, a long track record, or Cypher beyond a subset.
- You want the largest pool of people who already know the product.

## Choose Brainwire when

- Your main problem is **who may see what**, at the level of a record, and you want the engine to enforce it on counts, paths, scores and algorithms, not only on rows. See [node-acl](https://github.com/allandefraga/brainwire/blob/main/docs/node-acl.md).
- You want **graph, full-text and vector search in one query** from one open-source server, and brute-force vector search over a label of up to about one million vectors is enough.
- You want a graph **larger than memory in a small container** and accept that queries touching most of it are slow.
- You want **permissions, audit log, JWT login, metrics and online backup in an Apache-2.0 server** with no paid edition.
- You want **external tables** (DuckDB, Parquet, Delta, Redshift, Databricks) read as a graph, without a copy, under the same permissions. This is experimental.
- You like **reproducing claims**: the permission property has a published test (on the 0.46 engine: 6,000 random graphs and 1,068,000 comparisons with no difference found; 60 of 76 switched-off checks noticed by that test, 14 by other tests, 2 not noticed, and those 2 changed no answer we observed), the conformance run is in CI, and the benchmark kit is open.

Be honest with yourself about the other side. Brainwire is young, has one maintainer and a documented list of limits. Run your own test with your own data before you decide.

## Measured results

In short: Neo4j is ahead on several short reads, on small writes, on offline import and on a sorted page with permissions. Brainwire is ahead on most of the analytical queries, on reads with many clients, on counts with permissions, and on memory and disk.

**What was compared.** Brainwire at commit `14023cd1` and Neo4j Community 5.26 LTS (5.26.33), with the same Bolt driver, container limits (4 CPUs, 4 GiB, no swap) and volume type. The current release, 2026.11, was not measured. Each engine had five full runs, in alternating order; the tables show medians. The ratio is Brainwire / Neo4j: for a time or a size, lower is better for Brainwire; for a rate (↑), higher is. In brackets is the 95% interval of the ratio, and an engine is *ahead* when that interval leaves out 1. Answers were compared wherever both engines finish, and all were equal. Release 0.46.0 adds one engine fix after that commit, to the queue where queries wait for memory; the SNB reads before and after it gave the same answers, with throughput ratios of 0.99 to 1.05. Those six runs are [attached to the release](https://github.com/allandefraga/brainwire/releases/tag/v0.46.0).

**These are not LDBC Benchmark Results.** The data generator, the substitution parameters and the definitions of the social network reads come from the LDBC Social Network Benchmark (SNB), Interactive workload v1, published by the [Linked Data Benchmark Council](https://ldbcouncil.org). The Cypher is ours: based on LDBC SNB, not an official (audited) LDBC result. We changed the schema and some queries, left out complex read 14 and ran no updates. The analytical queries take their definitions from LDBC SNB BI, by the same council, and are not an official (audited) LDBC result either. Permissions, writes, import and recovery use a graph we generate, of 1 million nodes and 4 million relationships. The kit is ours, with LDBC data: [read it](https://github.com/allandefraga/brainwire/blob/main/benchmarks/neo4j/README.md), and tell us where it is unfair.

**Where Neo4j is ahead**

|  | Neo4j | Brainwire | Ratio |
| --- | ---: | ---: | ---: |
| Permission check, top 10 by an index, reader with 1 principal (1) | 1.23 ms | 4.18 ms | 3.40 (3.20 to 3.51) |
| Social network read IC4, median | 4.43 ms | 8.39 ms | 1.89 (1.76 to 2.02) |
| Analytical query BI12, median | 2.14 s | 3.67 s | 1.72 |
| Social network read IC1, median | 4.18 ms | 6.21 ms | 1.48 (1.34 to 1.56) |
| Offline import, 1 million nodes | 12.5 s | 16.8 s | 1.35 (1.33 to 1.50) |
| Small updates, per second ↑ | 3,804 | 2,585 | 0.68 (0.59 to 0.92) |
| Small writes beside readers, per second ↑ | 1,360 | 1,078 | 0.79 (0.69 to 0.83) |

**Where Brainwire is ahead**

|  | Neo4j | Brainwire | Ratio |
| --- | ---: | ---: | ---: |
| Analytical query BI14, median | 2.71 s | 0.359 s | 0.13 |
| Social network read IC6, median | 990 ms | 116 ms | 0.12 (0.12 to 0.12) |
| Permission check, count, reader with 50 principals | 389 ms | 76.1 ms | 0.20 (0.19 to 0.22) |
| Store on disk, 1 million nodes | 579 MiB | 171 MiB | 0.30 (0.30 to 0.30) |
| Memory after the social network reads (2) | 3,136 MiB | 1,672 MiB | 0.53 (0.52 to 0.55) |
| Reads beside writers, p99 | 3.93 ms | 2.65 ms | 0.67 (0.65 to 0.71) |
| Social network mix, 32 clients, per second ↑ | 1,869 | 2,258 | 1.21 (1.17 to 1.22) |

(1) Our query text carries a constant `AND true` where Neo4j's carries the permission predicate. In that form the query takes Brainwire about 4 ms even without permissions, against 0.80 ms without the constant. So most of this gap is not the permission check. We then measured it without the constant: the restricted top 10 at 10 percent visible takes 1.54 ms, against 70.3 ms with it. We ran our side of that experiment twice for this reason.

(2) Of Neo4j's memory, 2 GiB are the heap its own tool recommends.

### Social network reads, all 20

One client, warm, median time, scale factor 1 (3.2 million nodes, 17.3 million relationships). Neo4j is ahead in 8, Brainwire in 6, and 6 show no clear difference.

**Neo4j ahead**

| Query | Neo4j, ms | Brainwire, ms | Ratio |
| --- | ---: | ---: | ---: |
| IC4 | 4.43 | 8.39 | 1.89 (1.76 to 2.02) |
| IC1 | 4.18 | 6.21 | 1.48 (1.34 to 1.56) |
| IC2 | 12.3 | 16.5 | 1.33 (1.28 to 1.50) |
| IS2 | 1.94 | 2.43 | 1.25 (1.14 to 1.31) |
| IS6 | 0.63 | 0.75 | 1.19 (1.05 to 1.26) |
| IC11 | 5.08 | 5.87 | 1.16 (1.10 to 1.20) |
| IS5 | 0.58 | 0.62 | 1.07 (1.01 to 1.15) |
| IC3 | 510 | 542 | 1.06 (1.04 to 1.12) |

**No clear difference**

| Query | Neo4j, ms | Brainwire, ms | Ratio |
| --- | ---: | ---: | ---: |
| IS7 | 0.61 | 0.64 | 1.06 (0.96 to 1.21) |
| IC9 | 438 | 441 | 1.01 (0.98 to 1.05) |
| IS4 | 0.63 | 0.63 | 1.00 (0.95 to 1.14) |
| IS3 | 1.26 | 1.19 | 0.94 (0.81 to 1.10) |
| IS1 | 0.70 | 0.66 | 0.94 (0.82 to 1.02) |
| IC8 | 1.33 | 1.23 | 0.93 (0.88 to 1.01) |

**Brainwire ahead**

| Query | Neo4j, ms | Brainwire, ms | Ratio |
| --- | ---: | ---: | ---: |
| IC13 | 0.90 | 0.78 | 0.87 (0.75 to 0.97) |
| IC12 | 51.8 | 41.8 | 0.81 (0.77 to 0.86) |
| IC5 | 696 | 466 | 0.67 (0.65 to 0.69) |
| IC10 | 66.5 | 39.0 | 0.59 (0.57 to 0.65) |
| IC7 | 539 | 189 | 0.35 (0.33 to 0.35) |
| IC6 | 990 | 116 | 0.12 (0.12 to 0.12) |

At p99, Neo4j is ahead in 6 of the 20, by up to 4.51 times (IC4).

### Analytical queries, 19 of 20

On the same graph, which is not BI data, with no update batches. In brackets are the lowest and highest of five rounds; an engine is ahead when its rounds do not overlap those of the other.

**Neo4j ahead: 4**

| Query | Neo4j, s | Brainwire, s | Ratio |
| --- | ---: | ---: | ---: |
| BI12 | 2.14 (2.09 to 2.26) | 3.67 (3.60 to 3.77) | 1.72 |
| BI10 | 0.140 (0.133 to 0.155) | 0.195 (0.192 to 0.199) | 1.39 |
| BI19 | 7.82 (7.39 to 8.04) | 9.35 (9.34 to 9.61) | 1.20 |
| BI15 | 10.2 (10.1 to 10.4) | 12.0 (11.5 to 12.2) | 1.18 |

**The rounds overlap: 4**

| Query | Neo4j, s | Brainwire, s | Ratio |
| --- | ---: | ---: | ---: |
| BI13 | 0.040 (0.037 to 0.046) | 0.046 (0.045 to 0.049) | 1.16 |
| BI1 | 1.44 (1.38 to 1.55) | 1.45 (1.41 to 1.46) | 1.01 |
| BI16 | 2.41 (2.35 to 2.53) | 2.32 (2.25 to 2.41) | 0.96 |
| BI5 | 0.023 (0.019 to 0.027) | 0.017 (0.015 to 0.021) | 0.74 |

**Brainwire ahead: 11**

| Query | Neo4j, s | Brainwire, s | Ratio |
| --- | ---: | ---: | ---: |
| BI18 | 0.459 (0.439 to 0.488) | 0.409 (0.395 to 0.423) | 0.89 |
| BI9 | 0.189 (0.178 to 0.192) | 0.146 (0.142 to 0.153) | 0.77 |
| BI2 | 0.141 (0.132 to 0.149) | 0.085 (0.081 to 0.088) | 0.60 |
| BI4 | 8.07 (7.98 to 8.16) | 4.41 (4.31 to 4.54) | 0.55 |
| BI7 | 0.030 (0.030 to 0.031) | 0.014 (0.013 to 0.015) | 0.47 |
| BI20 | 0.304 (0.284 to 0.329) | 0.135 (0.132 to 0.137) | 0.44 |
| BI6 | 5.44 (5.35 to 5.87) | 2.32 (2.28 to 2.55) | 0.43 |
| BI3 | 0.099 (0.092 to 0.109) | 0.033 (0.030 to 0.034) | 0.33 |
| BI11 | 0.903 (0.828 to 0.945) | 0.168 (0.163 to 0.180) | 0.19 |
| BI14 | 2.71 (2.66 to 2.84) | 0.359 (0.342 to 0.391) | 0.13 |
| BI8, see the note | 6.18 (6.02 to 6.64) | 0.037 (0.034 to 0.043) | 0.006 |

Not in the tables: BI17, where Neo4j ran out of memory with these settings. That is a limit of this configuration, not a speed-up, and our answers to it are unchecked. Neo4j is also ahead in the second form of BI4. BI15, BI19 and BI20 time the query for the weighted relationships; the client finds the shortest path. In BI8, our text leaves out the label of the message in its list patterns, because Brainwire refused label alternatives there when we wrote it (0.46 takes them). In five more rounds with both texts, labels help neither system (Neo4j 5.89 s without them and 6.32 s with them, Brainwire 0.035 and 0.039 s, equal answers), but one query with a large gap is not typical. BI8 and BI16 give an empty answer for some parameters: one of six and three of six.

### Threats to validity

- **Neo4j had a small page cache.** Its own tool recommends 512 MiB for this container. Its stores (1,525 MiB for the social network, 579 MiB for our graph) fit in the container but not in that cache. We tested neither a larger cache nor larger stores.
- **We had seen the queries.** After earlier measurements we made Brainwire faster where it was slow, and did nothing of the kind for Neo4j.
- **Recovery was not equal work.** After a forced kill, Brainwire was ready in 1.75 s and Neo4j in 5.03 s, but Neo4j had confirmed 48,166 writes before it and Brainwire 29,501. Neither lost one. This is a killed process, not a power cut.
- **Loads are compared only on our graph,** where both are offline. On the social network one load was offline and the other online, so we give no comparison. About 2 of our 16.8 s convert the CSV files outside the container's limits.
- **Permissions are not a comparison of security features.** Neo4j Community has no fine-grained access control, so the permission is a predicate in its queries, the best of the forms we tried. The Enterprise feature was not tested. Of 24 medians with permissions, Neo4j is ahead in 8.
- **What a permission costs.** Against the same engine on a graph without the hidden data (1 million nodes, 4 CPUs, 4 GiB, five runs, all answers equal): lookups and paths of up to 3 hops cost at most 1.20 times for a reader with up to 50 groups, and about 1.9 times with 500; the neighbours of a hub cost 1.4 to 1.7 times, and groupings, searches and sorted reads up to 43 times when little is visible. A count of a whole label costs 48 to 68 times, because the unrestricted reader reads a stored total. Against Neo4j's best predicate, of 56 cells Neo4j is ahead in 11, by up to 11.9 times (top 10 at 0.1 percent visible), Brainwire in 21, and 24 show no clear difference. Response time is outside the guarantee of the permission: a restricted reader can learn from it roughly how many hidden rows a scan passed, and data worth a timing attack belongs in a separate database.
- One laptop-class ARM machine through a Linux virtual machine, one Neo4j edition, partly generated data, no cluster. With many clients, the Python client can be the limit for both.

More tables, the graph algorithms and the commands to repeat this are in [BENCHMARKS.md](https://github.com/allandefraga/brainwire/blob/main/BENCHMARKS.md#brainwire-046-and-neo4j-community).

## Sources

Neo4j pages were opened on **2026-12-26**, except [N25], on 2026-12-31. Each page showed a version selector with 2026.11 (Current), 5.26 (LTS) and 4.4, and no page date, except where noted. The Cypher manual pages are the Cypher 25 manual. Pages were read through a text extractor, so a mark that was missing on a page is reported as "not stated".

<a id="n1"></a>
- [N1] Operations Manual, Introduction (editions): https://neo4j.com/docs/operations-manual/current/introduction/ , and Licensing, page timestamp 2026-09-11: https://neo4j.com/licensing/
- [N2] Aura documentation: https://neo4j.com/docs/aura/
- [N3] Authentication and authorization, limitations: https://neo4j.com/docs/operations-manual/current/authentication-authorization/limitations/
- [N4] Store formats: https://neo4j.com/docs/operations-manual/current/database-internals/store-formats/
- [N5] Constraints (Cypher 25): https://neo4j.com/docs/cypher-manual/current/constraints/
- [N6] Vector indexes (Cypher 25; covers features through 2026.08): https://neo4j.com/docs/cypher-manual/current/indexes/semantic-indexes/vector-indexes/
- [N7] Cypher manual, introduction (Cypher 25): https://neo4j.com/docs/cypher-manual/current/introduction/
- [N8] Full-text indexes (Cypher 25): https://neo4j.com/docs/cypher-manual/current/indexes/semantic-indexes/full-text-indexes/
- [N9] Concurrent data access: https://neo4j.com/docs/operations-manual/current/database-internals/concurrent-data-access/
- [N10] Transaction logs: https://neo4j.com/docs/operations-manual/current/database-internals/transaction-logs/
- [N11] Memory configuration: https://neo4j.com/docs/operations-manual/current/performance/memory-configuration/
- [N12] Indexes overview (Cypher 25): https://neo4j.com/docs/cypher-manual/current/indexes/
- [N13] same page as [N3] (indexes under restriction)
- [N14] Authentication and authorization overview: https://neo4j.com/docs/operations-manual/current/authentication-authorization/
- [N15] Built-in roles: https://neo4j.com/docs/operations-manual/current/authentication-authorization/built-in-roles/
- [N16] Property-based access control: https://neo4j.com/docs/operations-manual/current/authentication-authorization/property-based-access-control/
- [N17] Manage privileges: https://neo4j.com/docs/operations-manual/current/authentication-authorization/manage-privileges/
- [N18] Logging: https://neo4j.com/docs/operations-manual/current/monitoring/logging/
- [N19] Single sign-on integration: https://neo4j.com/docs/operations-manual/current/authentication-authorization/sso-integration/
- [N20] SSL framework: https://neo4j.com/docs/operations-manual/current/security/ssl-framework/
- [N21] Backup and restore: https://neo4j.com/docs/operations-manual/current/backup-restore/
- [N22] Clustering introduction: https://neo4j.com/docs/operations-manual/current/clustering/introduction/
- [N23] Database administration: https://neo4j.com/docs/operations-manual/current/database-administration/
- [N24] Virtual Graph (no version or date on the page): https://neo4j.com/docs/virtual-graph/
- [N25] Virtual Graph is generally available (blog, 2026-11-16, opened 2026-12-31): https://neo4j.com/blog/news/neo4j-virtual-graph-is-now-generally-available/
- [N26] Languages and drivers guide (no version on the page): https://neo4j.com/docs/getting-started/languages-guides/
- [N27] Neo4j Browser (no version on the page): https://neo4j.com/docs/browser-manual/current/
- [N28] Bloom user guide (Bloom 2.39): https://neo4j.com/docs/bloom-user-guide/current/
- [N29] Tools: https://neo4j.com/docs/operations-manual/current/tools/
- [N30] Metrics: https://neo4j.com/docs/operations-manual/current/monitoring/metrics/
- [N31] APOC: https://neo4j.com/docs/apoc/current/
- [N32] Graph Data Science, introduction (2026.11): https://neo4j.com/docs/graph-data-science/current/introduction/
- [N33] store-formats and Cypher pages above show the 2026.11 current, 5.26 LTS and 4.4 selectors; the LTS label is from the version selector.
- [N34] neo4j-admin database import: https://neo4j.com/docs/operations-manual/current/tools/neo4j-admin/neo4j-admin-import/

Brainwire documents (repository `allandefraga/brainwire`; the links show tag `v0.46.0`):

- [B1] README: https://github.com/allandefraga/brainwire/blob/v0.46.0/README.md
- [B2] opencypher.md: https://github.com/allandefraga/brainwire/blob/v0.46.0/docs/opencypher.md
- [B3] local-cypher.md: https://github.com/allandefraga/brainwire/blob/v0.46.0/docs/local-cypher.md
- [B4] drivers.md: https://github.com/allandefraga/brainwire/blob/v0.46.0/docs/drivers.md
- [B5] limits.md (Cypher row): https://github.com/allandefraga/brainwire/blob/v0.46.0/docs/limits.md
- [B6] opencypher.md (results table)
- [B7] vectors.md: https://github.com/allandefraga/brainwire/blob/v0.46.0/docs/vectors.md
- [B8] fulltext.md: https://github.com/allandefraga/brainwire/blob/v0.46.0/docs/fulltext.md
- [B9] transactions.md: https://github.com/allandefraga/brainwire/blob/v0.46.0/docs/transactions.md
- [B10] durability.md: https://github.com/allandefraga/brainwire/blob/v0.46.0/docs/durability.md
- [B11] limits.md: https://github.com/allandefraga/brainwire/blob/v0.46.0/docs/limits.md
- [B12] memory-defaults.md: https://github.com/allandefraga/brainwire/blob/v0.46.0/docs/memory-defaults.md
- [B13] indexes.md: https://github.com/allandefraga/brainwire/blob/v0.46.0/docs/indexes.md
- [B14] node-acl.md: https://github.com/allandefraga/brainwire/blob/v0.46.0/docs/node-acl.md
- [B15] bolt-auth.md: https://github.com/allandefraga/brainwire/blob/v0.46.0/docs/bolt-auth.md
- [B16] token-login.md: https://github.com/allandefraga/brainwire/blob/v0.46.0/docs/token-login.md
- [B17] audit-log.md: https://github.com/allandefraga/brainwire/blob/v0.46.0/docs/audit-log.md
- [B18] protected-transport.md: https://github.com/allandefraga/brainwire/blob/v0.46.0/docs/protected-transport.md
- [B19] checkpoints.md: https://github.com/allandefraga/brainwire/blob/v0.46.0/docs/checkpoints.md
- [B20] object-storage-backup.md: https://github.com/allandefraga/brainwire/blob/v0.46.0/docs/object-storage-backup.md
- [B21] quorum-replication.md: https://github.com/allandefraga/brainwire/blob/v0.46.0/docs/quorum-replication.md
- [B22] multi-graph-backoffice.md: https://github.com/allandefraga/brainwire/blob/v0.46.0/docs/multi-graph-backoffice.md
- [B23] virtual-graphs.md: https://github.com/allandefraga/brainwire/blob/v0.46.0/docs/virtual-graphs.md
- [B24] hybrid-graphs.md: https://github.com/allandefraga/brainwire/blob/v0.46.0/docs/hybrid-graphs.md
- [B25] online-bulk-load.md: https://github.com/allandefraga/brainwire/blob/v0.46.0/docs/online-bulk-load.md
- [B26] agent-mcp.md: https://github.com/allandefraga/brainwire/blob/v0.46.0/docs/agent-mcp.md
- [B27] metrics.md: https://github.com/allandefraga/brainwire/blob/v0.46.0/docs/metrics.md
- [B28] sparse-analytics.md and local-cypher.md (procedures)
- [B29] benchmark kit: https://github.com/allandefraga/brainwire/blob/v0.46.0/benchmarks/neo4j/README.md

## What we could not verify

- Whether Neo4j Community on 2026.11 limits user management to a single user: the page says "a limited set of user management functions" and does not list them.
- Neo4j's fsync behaviour, the name of its isolation guarantee beyond read-committed, GQL/TCK conformance, and point-in-time restore: not on the pages we opened.
- The Bolt version of Neo4j (5.8) comes from Brainwire's own driver compatibility notes, taken when the same checks ran against Neo4j 5.26 Community.
- Anything about Aura beyond what its overview page says. We did not read pricing or tier details and do not compare them.
