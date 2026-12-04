# Full-text search with BM25

A full-text index answers "the 10 most relevant tickets for *falha no deploy*"
inside the database, matching on the same snapshot and under the same per-node
ACL as every other read; scores use the latest committed corpus statistics (see
[below](#statistics-and-the-snapshot)). The surface is Neo4j's:
`CREATE FULLTEXT INDEX` and `CALL db.index.fulltext.queryNodes`. The design,
with the owner decisions, is in
[the design note](design/2026-12-04-fulltext-bm25-design.md).

V1 supports ranked term queries over node properties. It does not support
phrases, prefixes, fuzzy matching, field boosts, stemming, relationship
indexes, vector search or fusion.

## Create an index

```cypher
CREATE FULLTEXT INDEX ticket_text IF NOT EXISTS
FOR (n:Ticket) ON EACH [n.title, n.body]
```

Optional settings use the Neo4j `OPTIONS` form:

```cypher
CREATE FULLTEXT INDEX ticket_text FOR (n:Ticket) ON EACH [n.title, n.body]
OPTIONS {indexConfig: {`fulltext.analyzer`: 'standard-no-stop-words'}}
```

`CREATE FULLTEXT INDEX` and `DROP INDEX` need graph write access and instance
administrator access, on a standalone server, like `CREATE INDEX`
([online catalog changes](online-catalog.md)); the server answers `catalog
changes require graph write and instance administrator access` otherwise. Drop it with
`DROP INDEX ticket_text`. The drop commits at once; a background job then
deletes the index's keys with one range tombstone, which on 1M documents
(207M keys) took 0.04 s, so it does not hold up the build of another index.
Index names share one namespace with scalar and relationship indexes. A new
index covers existing nodes through an online build that resumes after a
restart; writers keep it current from the moment it exists.
The build analyzes documents on `server.fulltext_build_threads` threads
(`BRAINWIRE_SERVER_FULLTEXT_BUILD_THREADS`). The default, `0`, uses half the
cores and at most 4, so a build leaves most of the host to queries; raise it to
build faster on an otherwise idle host.

### From the ontology

```json
{"version": "1", "nodes": [
  {"label": "Ticket", "properties": ["title", "body"], "fulltext_fields": ["title", "body"]}
], "edges": []}
```

`fulltext_fields` is part of the ontology an operator applies (`db create` or
`db apply-ontology`), not a Bolt query, so no Bolt role check applies to it. It
declares one index per label, named `fulltext_<Label>`, with
the default analyzer. Re-applying the ontology may change it. On data that
already exists the index is always built by the online job, never by the atomic
backfill.

### Limits

| Limit | Value | When exceeded |
| --- | --- | --- |
| Properties per index | 16 | DDL refused |
| Full-text indexes per graph | 32 | DDL refused |
| Tokens analyzed per field | 32,768 | The rest is ignored and the document is flagged `truncated` |
| Distinct terms per document and index | 4,096 | Same flag |
| Token length | 128 bytes, measured after lowercasing and folding | Token dropped |
| Query text | 4,096 bytes | Query refused |
| Distinct query terms | 32 | Query refused |
| `skip + limit` | 10,000 | Query refused |

Oversized text never refuses a write. The flag is counted in
`truncatedDocuments` of `SHOW INDEXES`, and the ignored tokens cannot be found.

## Query

```cypher
CALL db.index.fulltext.queryNodes('ticket_text', 'falha +deploy -rollback', {limit: 10})
YIELD node, score
RETURN node.entity_id AS id, score
```

Results are ordered by `score` descending, then by node id ascending. Page with
`skip` and `limit`:

```cypher
CALL db.index.fulltext.queryNodes('ticket_text', 'deploy', {skip: 10, limit: 10})
YIELD node, score RETURN node, score
```

`limit` defaults to **1,000**. The maximum is 10,000, and `skip + limit` must not
exceed 10,000. Neo4j returns every hit by default, which cannot be done within a
bounded top-K budget.

| Syntax | Meaning |
| --- | --- |
| `falha deploy` | Terms, combined with OR |
| `+deploy` | The term is required |
| `-rollback` | The term excludes a document |
| `\+`, `\"`, `\\` | A Lucene escape: the character is text |

The query text goes through the index's analyzer, so `Ação` and `acao` are the
same term under the default analyzer. A term repeated in the query counts
**once** (Lucene counts it twice). A query needs at least one term that is not
excluded.

### Scoring

BM25 over all fields of the index (BM25F with unit field weights and a
per-field length normalization), `k1 = 1.2`, `b = 0.75`, and the always-positive
IDF `ln(1 + (N - df + 0.5) / (df + 0.5))`. A term has one IDF across the fields
of an index, and the saturations of the fields add up. Scores are not equal to
Neo4j's; the rank order is comparable.

```mermaid
flowchart TD
  A[analyze query, refuse unsupported] --> B[df per term: key-only count over its posting range]
  B --> C[one cursor per term: must, should, must-not]
  C --> D{next node id: minimum over cursors}
  D --> E[skip if a must is missing or a must-not matches]
  E --> F[score from the posting values]
  F --> G{heap holds K and score does not beat the minimum?}
  G -- yes --> D
  G -- no --> H[visible to this reader? ACL point read]
  H -- hidden --> D
  H -- visible --> I[push, evict the minimum above K]
  I --> D
  D -- exhausted --> J[sort, apply skip, YIELD node, score]
```

Evaluation is exact and exhaustive, document at a time, with a bounded heap
(memory is O(query terms + K); time is O(sum of document frequencies)). A
timeout or memory refusal returns an error and **no partial ranking**.

### Governed results

The ACL is checked inside the loop, only for candidates that would enter the
heap. A restricted reader therefore gets K *visible* results whenever K exist;
a hidden document never takes a result slot. A reader with no visible match gets
an empty result.

**Statistics are global, so a restricted reader's scores depend on documents it
cannot see.** IDF and the average field length are computed over all documents
in the index, visible or not. A restricted reader can therefore infer
approximate counts of a term in documents it cannot see (keep one visible
document that contains a word, watch its score, and the score reveals how many
hidden documents contain it), never their content or identity. Mitigations:
`CREATE FULLTEXT INDEX` needs instance admin, and `SHOW INDEXES` reports `documents` and
`truncatedDocuments` as `null` to a reader under node visibility. A
`statistics: 'visible'` mode is deferred.

### Statistics and the snapshot

Which nodes match, and each term's document frequency and term frequencies,
come from the query's snapshot plus its transaction's own writes. The document
count and average field lengths come from the latest committed statistics plus
that transaction's own writes, so a commit that lands after the snapshot can
move a score slightly, never the set of matches or what the reader may see.
Snapshot-consistent statistics would need versioned counters and are not worth
it for a ranking input.

## Analyzers

| Name | Pipeline |
| --- | --- |
| `standard-folding` (default) | Split words with Unicode UAX #29, lowercase, decompose (NFD), drop combining marks, recompose (NFC), then map letters that do not decompose (`ø`, `æ`, `œ`, `ß`, `ł`, `đ`, `ŧ`, `þ`, ...) to ASCII. `São` in NFC or NFD becomes `sao`; `acao` finds `ação`. |
| `standard-no-stop-words` | The same split and lowercase, no folding. NFC and NFD spellings are different terms. |

Neither removes stop words or stems. The default differs from Neo4j's, which is
`standard-no-stop-words`; Brainwire folds because Portuguese users type *acao*
as often as *ação*. An analyzer is frozen in the declaration. A different
pipeline is a new name and a recreated index. List them with:

```cypher
CALL db.index.fulltext.listAvailableAnalyzers() YIELD analyzer, description, stopwords
```

Splitting follows UAX #29: *e-mail* becomes `e`, `mail`; `3.14` and `don't` stay
whole. CJK text splits into single ideographs and is not tuned.

The analyzers depend on the Unicode tables of the build (segmentation, NFD/NFC
and lowercase). The crates that carry them are pinned to exact versions, and
the toolchain is pinned, because an update that changes them changes how stored
text analyzes: a write would then remove postings the old analysis never wrote
and leave stale ones behind. An upgrade that bumps them says so in the
changelog and needs every full-text index dropped and created again. Recording
the Unicode version in each declaration and rebuilding on a mismatch is a
follow-up.

## Write path

```mermaid
sequenceDiagram
  participant Q as Cypher write
  participant G as graph write
  participant T as Txn overlay
  participant K as Committer
  participant R as RocksDB
  Q->>G: create, SET or delete a node
  G->>G: update_node_indexes(old row, new row)
  alt a covered property changed
    G->>T: delete old postings, put new postings and the document entry
    G->>T: stage the statistics delta
  end
  Q->>K: COMMIT
  K->>K: conflict check on node and document keys
  K->>R: one synchronous batch: rows, scalar keys, full-text keys
  K->>K: apply the statistics delta under the commit lock
```

Postings are removed immediately, not tombstoned, in the writing transaction.
A change to a document rewrites all of its postings, so an update of a long
text costs more than one of a short text. An ACL change writes no postings,
because visibility is checked when the query runs.

## States and `SHOW INDEXES`

```cypher
SHOW INDEXES YIELD name, type, state, populationPercent, options, documents, truncatedDocuments
```

| Column | Meaning |
| --- | --- |
| `name`, `state` | `populating` or `fulltext_ready` for a full-text index |
| `entityType`, `labelsOrTypes`, `properties` | `node`, the label and the covered properties |
| `type` | `FULLTEXT`; scalar and relationship indexes report `RANGE` |
| `populationPercent` | Progress of the online build |
| `options` | `{analyzer, k1, b}` |
| `documents`, `truncatedDocuments` | Indexed documents and flagged ones; `null` for a reader under node visibility |

`db.indexes()` and a bare `SHOW INDEXES` keep the five columns of the previous
release (`label, property, state, name, entityType`) and do not list full-text
indexes; use `SHOW INDEXES YIELD ...` or `CALL db.showIndexes()` to see them.
`db check NAME` audits every full-text index by rebuilding it from the rows and
comparing keys and statistics, and prints `fulltext_indexes` and
`fulltext_documents`.

A query against a populating index is refused, because a scan would score
against partial statistics.

### Clients older than this change

A client built before full-text keeps working against this server, because
`db.indexes()` is unchanged. When a full-text index exists, such a client does
not see it: a TUI built before this change lists only the scalar and
relationship indexes. The current TUI reads `db.showIndexes()`, shows a
full-text index as one row with its properties joined, and keys each index by
name as well as by label and property, so two full-text indexes on the same
property are listed separately. Against a server without `db.showIndexes()` it
falls back to `db.indexes()`.

## Refusals

Every message below is the exact text the server returns.

| Where | Message |
| --- | --- |
| Query syntax | `fulltext query syntax not supported: <construct> at offset <n>; supported: terms, +term, -term` where `<construct>` is `phrase`, `prefix/wildcard`, `fuzzy`, `boost`, `field`, `group`, `range` or `boolean keyword` |
| Query | `fulltext query exceeds 4096 bytes` |
| Query | `fulltext query has more than 32 distinct terms` |
| Query | `fulltext query has no positive term` |
| Query | `no full-text index named <name>` |
| Query | `index <name> is populating (<n>%)` |
| Options | `unknown option <key> for db.index.fulltext.queryNodes; supported: skip, limit` |
| Options | `limit must be between 1 and 10000; page with skip and limit` |
| Options | `skip + limit must not exceed 10000; page with skip and limit` |
| Options | `skip must be a non-negative integer` |
| DDL | `full-text indexes on several labels are not supported` |
| DDL | `full-text indexes on relationships are not supported` |
| DDL | `unknown full-text analyzer <name>; available: standard-folding, standard-no-stop-words` |
| DDL | `fulltext.eventually_consistent is not supported; full-text indexes are consistent at commit` |
| DDL | `a full-text index covers at most 16 properties` |
| DDL | `a graph has at most 32 full-text indexes` |
| DDL | `entity_id cannot be in a full-text index` |
| DDL | `property <name> is reserved` (for an `acl_*` property) |
| DDL | `an index named <name> already exists` |
| Neo4j 4 procedure | `db.index.fulltext.createNodeIndex is not supported; use CREATE FULLTEXT INDEX <name> FOR (n:Label) ON EACH [n.property]` |
| Dropping a property | `drop index <name> before dropping <Label>.<property>` |

## Not available in V1

- **Cluster (Raft) graphs.** The DDL answers `full-text indexes are not supported on cluster graphs yet; catalog changes are not replicated; apply them to a standalone server`, and an ontology with `fulltext_fields` is refused with `full-text indexes are not supported on cluster graphs yet`.
- **Virtual graphs.** `full-text indexes are not available on virtual graphs`. A materialized virtual graph is a stored graph and will support it.
- **Relationship indexes and several labels.** See the refusals above.

**No downgrade.** An older binary ignores the unknown catalog field and stops
maintaining postings, so the index would silently go stale. This matches the
scalar index v2 rule. Do not open a store that has a full-text index with an
older binary; `db check` detects the result.

Checkpoints and backups need nothing new: the keys are ordinary `idx` entries,
and the statistics are persisted in `meta` in the same write as each commit, so
a store or checkpoint opens by reading one key per index. A store written before
they were persisted is recounted once on open.

## Compatibility with Neo4j

| Behaviour | Neo4j 5 | Brainwire V1 |
| --- | --- | --- |
| DDL, `DROP INDEX`, shared index names | yes | same |
| `queryNodes(...) YIELD node, score` | yes | same |
| Default analyzer | `standard-no-stop-words` | `standard-folding` |
| Default result count | all hits | `limit` of 1,000, maximum 10,000 |
| Query syntax | full Lucene | terms, `+`, `-`, escapes; the rest refused |
| Repeated query term | counted twice | counted once |
| Score values | Lucene BM25 | BM25F with unit weights: rank is comparable, values are not |
| `queryRelationships`, multiple labels | yes | refused |
| Eventually consistent mode | optional | always consistent at commit |
| Bare `SHOW INDEXES` | lists every index, full-text included | lists scalar and relationship indexes only (kept for older clients); use `SHOW INDEXES YIELD ...` or `db.showIndexes()` |

## Measured against the targets

The targets come from the design. The **measured** column comes from
`scripts/bench_fulltext.py` at the commit named below, on a release build, as
`BENCHMARKS.md` requires. A target that was missed stays visible.

Run: 1,000,000 documents, seed 7, release build of the source at `ca9bf9f`,
with the default `server.fulltext_build_threads` (4 on this host). Machine:
Apple M5, 10 cores, 32 GiB RAM, Darwin 27.2.0 arm64, on AC power with low power
mode off, local SSD. The server ran with a 1 GiB block cache, 256 MiB memtables
and a 512 MiB query pool; its sampled RSS peaked at about 0.76 GB. The host was
not otherwise idle (a local VM used about one core; load average 3 to 7 during
the runs). Both size readings follow the same 60 s settle and a server stop.
Two earlier runs at `7e6f482`, which analyzed on 8 threads, built at 18,246
and 17,921 docs/s and matched every other row within a few percent. The raw
report is
[2026-12-04-fulltext-bm25-1m.json](benchmarks/2026-12-04-fulltext-bm25-1m.json).
The corpus has 1,572,955,122 bytes of raw title and body text.

| Measure | Target (not a measurement) | Measured | Result |
| --- | --- | --- | --- |
| Online build, 1M documents | >= 20,000 docs/s on 8 vCPU, local NVMe | 15,340 docs/s (65.2 s) with the default 4 threads; about 18,000 docs/s with 8 | **Missed**, by 23% at the default and 9% with 8 threads. Inserting about 150 posting keys per document into the memtable is single-threaded and is the largest remaining cost |
| Write overhead: p95 commit of a 200-token document | <= 2x the same write without the index | 0.57 ms with, 0.34 ms without: 1.68x (p50 0.43 vs 0.26 ms) | Met |
| Disk: full-text bytes over raw indexed text | <= 1.5x after compaction | 0.71x: the store grew from 0.89 GB to 2.01 GB (+1.12 GB) for 1.57 GB of text | Met. Read after the server stopped, without a forced compaction (no such command exists); a forced full compaction at 200,000 documents gave 0.64x |
| Rare and mixed queries (2-3 terms, df between 0.01% and 1%), limit 10, warm | p95 <= 20 ms | 2.37 ms (p50 0.79 ms) | Met |
| Common term (df >= 30%), limit 10, warm | p95 <= 150 ms (MaxScore trigger) | 93.0 ms (p50 77.4 ms); one common plus one rare term: 95.3 ms | Met. Evaluation is exhaustive, so this grows with document frequency; MaxScore stays a V2 item |
| Restricted reader (10% visible), same queries | p95 <= 2x unrestricted | rare and mixed 1.37x (3.26 vs 2.37 ms); common 0.97x (90.7 vs 93.0 ms); common plus rare 1.06x | Met |
| Statistics rebuild on open, 1M documents | <= 0.5 s | Opening took 0.54 s with the index and 0.23 s without: 0.30 s more | Met. An upper bound: the difference also includes opening the larger store. The statistics are persisted, so opening reads one key per index |
| Rank agreement with Neo4j on the fixtures | overlap@10 >= 0.9, reported, not a gate | Not run | No Neo4j instance was available without credentials |

All latencies include the Bolt round trip on the loopback interface and are
measured by the client. The "without index" commit is a second label with no
index on the same server, written in alternation. Query samples are 40 rare and
mixed queries and 20 of each common class, five timed rounds after one warm
round. Each query returned 10 hits. Loading the 1M documents with their ACLs took 114 s.

An earlier run, at `3847717`, measured 2.40x disk, 5.7 s more on open and a
2.04x restricted ratio. Most of the disk and the open time was write-ahead log:
every commit writes the small `meta` family, which rarely flushed and so kept
every log file alive. The WAL is now capped at twice the memtable budget.

## Run the benchmark

```sh
cargo build --release --locked -p brainwire-server
python3 -m venv .venv && .venv/bin/pip install 'neo4j>=5.28,<7'
.venv/bin/python scripts/bench_fulltext.py --docs 1000000 > fulltext-bench.json
```

The script creates a temporary store, loads the seeded corpus (Portuguese and
English, Zipf vocabulary, a title of 8 tokens, a body of about 200 tokens), sets
node ACLs so that the `reader` principal sees 10% of the documents, and prints
one JSON report. Do not run anything else heavy while it runs.
