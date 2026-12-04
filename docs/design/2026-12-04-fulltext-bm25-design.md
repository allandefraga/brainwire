# Native full-text search with BM25

Status: **V1 implemented**, 2026-12-04 (owner decisions below); the user guide is
[docs/fulltext.md](../fulltext.md), which also records the measured benchmark.
Roadmap item [#14](../../ROADMAP-v2.md#3-graph-for-ai) (hybrid retrieval)
depends on it. The numbers in this note are the **targets**; the measurements
are in the guide.

## Why

Search in Brainwire is not real today. `search_text` in the
[context API](../context-api.md) and `brainwire_search_text` in the
[agent MCP](../agent-mcp.md) apply a substring filter to at most 100 IDs the
caller already holds. `knowledge.rank` matches an exact `term` property. An
application that wants "the 10 most relevant tickets for *falha no deploy*"
must run a second search engine. That engine has a different snapshot, a second
copy of the data and a second permission model. Users are application
platforms whose text is Portuguese and English.

This design adds ranked full-text search inside the database: an inverted
index kept current by every write, BM25 scoring and the per-node ACL that every
other read uses. The surface is the Neo4j one, so existing drivers and code work
unchanged where the semantics agree.

## Goals, non-goals and anti-goals

**Goals**

1. `CREATE FULLTEXT INDEX … FOR (n:L) ON EACH [n.a, n.b]`, an ontology
   declaration, `DROP INDEX` and `SHOW INDEXES` with type `FULLTEXT`.
2. `CALL db.index.fulltext.queryNodes(index, query[, options]) YIELD node, score`.
3. Exact governed top-K. A restricted reader gets K *visible* results when they
   exist. A hidden node never takes a result slot.
4. Incremental maintenance in the writing transaction, with no rebuild jobs.
   The only background job is the first build over existing data.
5. A v1 analyzer that handles Portuguese accents and English. Unsupported query
   syntax returns a stable error that names the construct.

**Non-goals (V1):** phrases, prefixes, fuzzy matching, field boosts, stemming,
relationship indexes, vector search and fusion (#13, #14), virtual graphs.

**Anti-goals:** silently truncated or partial rankings; a second permission
model; an approximate ranking presented as exact; any background rebuild that
writes need to wait for.

## Prior art

| System | What we take | What we avoid |
|---|---|---|
| Neo4j 5 full-text (Lucene) | DDL, `queryNodes`, analyzer names `standard-folding` / `standard-no-stop-words`, BM25 with k1 = 1.2 and b = 0.75 | Lucene's full query parser in V1; eventually consistent mode |
| Lucene / Elasticsearch | BM25 with a smoothed IDF, document-at-a-time evaluation, MaxScore/WAND in later phases. Elasticsearch document-level security computes statistics over all documents, as V1 does | Segments and merges: RocksDB already provides LSM compaction |
| Tantivy | Shows how much work a full engine is | An embedded second storage engine that does not share our snapshot, WAL, replication or checkpoints |

## Architecture

```mermaid
flowchart LR
  W[merge_node / SET / detach_delete] --> H[update_node_indexes<br/>old row, new row]
  H --> S[scalar index keys<br/>existing]
  H --> A[analyzer<br/>tokens per field]
  A --> P[posting + doc entries<br/>idx CF, FT namespace]
  A --> D[stats delta<br/>staged in Txn]
  P --> C[commit: one RocksDB batch + WAL]
  D --> C
  C --> M[in-memory stats<br/>updated under committer lock]
  R[replicated apply] --> M
  C --> K[fulltext-stats keys<br/>same batch, no conflict]
  O[open / recovery] -->|one key per index| M
```

### 1. Declaration and catalog

`NodeType` gets `fulltext: Vec<FulltextIndex { id: u32, name, fields, analyzer, state }>`.
`state` is `Populating` or `Ready`. Names share the namespace that scalar and
relationship indexes use. The `id` is the smallest one not used by a declared
index or a pending drop job. Keys of a finished drop are already gone, so an id
can be reused safely. With fresh ids, a new index on the same fields does not
have to wait for the old cleanup, as the scalar path must.

- **Cypher:** `CREATE FULLTEXT INDEX name [IF NOT EXISTS] FOR (n:Label) ON EACH [n.a, n.b]
  [OPTIONS {indexConfig: {`fulltext.analyzer`: 'standard-folding'}}]`.
  The permissions match `CREATE INDEX`: graph write and instance admin, on a
  standalone server. Cluster transactions refuse catalog changes today, and so
  does this one.
- **Ontology:** `NodeSpec.fulltext_fields: ["title", "body"]` declares one index
  per label named `fulltext_<Label>` with the default analyzer. On data that
  already exists, the index is always built by the online job and never by the
  atomic backfill, whose 100,000-key cap (`MAX_ATOMIC_BACKFILL_KEYS`) a postings
  build would exceed.
- **Refused in V1, each with a stable message:** several labels (`n:A|B`),
  relationship targets, `acl_*` and `entity_id` fields, more than 16 fields,
  more than 32 full-text indexes per graph, `fulltext.eventually_consistent: true`,
  unknown analyzers, and the Neo4j 4 `db.index.fulltext.createNodeIndex`
  procedure (the hint names the DDL instead).
- `drop_property` refuses while a full-text index covers the property.

**Analyzers in V1:** `standard-folding` is the Brainwire default.
`standard-no-stop-words` is the same pipeline without folding. Neo4j defaults
to `standard-no-stop-words`. Brainwire chooses folding because Portuguese users
type *acao* as often as *ação*. The compatibility table lists this difference.

### 2. Storage layout

**Decision: keys live in the existing `idx` column family under a reserved
namespace.** Scalar index keys start with a big-endian `u16` type id, and types
are below 4096, so their first byte is at most `0x0F`. Full-text keys start with
`0xFF 'f'`:

| Entry | Key | Value |
|---|---|---|
| Posting | `FF 'f' <index u32> 'p' <term: put_bytes> <node u64 BE>` | `[(field u8, tf varint, field_len varint)]` for each field that holds the term |
| Document | `FF 'f' <index u32> 'd' <node u64 BE>` | `[(field u8, len varint)]` plus a `truncated` flag |

`put_bytes` (core `keys.rs`) is order-preserving and ends each term with
`00 01`. A term's posting list is therefore one contiguous range sorted by node
id, which document-at-a-time evaluation needs, and ranges over terms remain
possible for V2 prefix queries. Each posting carries the field lengths, so
scoring does no extra read per candidate. The cost: when a document's length
changes, every one of its postings is rewritten.

Rejected:
- **A new column family**, as relationship indexes use. It needs a format
  opt-in, quorum replicas refuse it, and older binaries cannot open the store.
  V1 has no tuning needs that would pay for this.
- **An embedded Tantivy or Lucene-style segment store.** It needs a second WAL
  and a second snapshot, and replication and checkpoints would have to learn it.
- **Bitmap postings (Roaring) per term.** One value per term becomes a hot key:
  every writer of a common term would conflict on it.

**Conflicts.** A posting key is derived from the row that the same transaction
writes under the `node` key. Two writers of the same node already conflict on
that key. Writers of different nodes never share a full-text key. Posting
keys are therefore **excluded from the committer's conflict history**. Without
the exclusion, a 1,000-document batch writes on the order of 10^5 keys, which
would evict the 1,000,000-key history quickly and make unrelated long-running
transactions fail closed. Document keys (one per node and index) stay in the
history, and writers read them with `get_for_update`: the online build writes
a node's document without writing its row, so a build batch and an in-flight
writer of the same node must conflict on the document key. The build also
reads nodes with `get_for_update`, as `build_batch` does today.

**Statistics.** BM25 needs N (documents), and per field the document count and
the total length (for avgdl), plus df per term.

- **df is not stored.** It is counted from the term's posting range in the
  query's snapshot. The count is exact, never conflicts, and costs one
  key-only pass. A stored per-term counter would be a hot key for every common
  word.
- **N and the per-field totals live in memory, per index.** Each write stages
  its delta in the `Txn`. The transaction knows the old and new document entry,
  and its write-write check guarantees the old value is the committed one. The
  committer adds the delta after a successful write while it holds its lock. A
  conflict or rollback discards the delta.
- **Replicated apply** computes the same delta by point-reading the document
  keys a batch touches before it applies them. Apply is serialized, and reads
  are bounded by batch entries.
- **Persisted by the committer.** In the same RocksDB batch as each commit
  that changes them, the committer writes the new totals of each touched index
  to `fulltext-stats/<id>` in `meta`, while it holds its lock. These keys are
  not in the transaction's writes, so they are not in the conflict history and
  writers of different nodes never conflict on them; a user transaction cannot
  write them, and a replicated batch that carries one is refused. Since they
  land atomically with the keys they count, they are current after a crash, an
  ambiguous write (`unknown_write`), a checkpoint or a replicated apply.
  Rejected: a RocksDB merge operator (a custom operator, and still a recount
  to validate it) and a periodic snapshot tagged with its sequence (a replay
  log on mismatch).
- **On open** the stats are read from those keys, one per index. A key that is
  missing or unreadable (a store written before they were persisted) is
  recounted from the document entries and persisted. Replication refuses
  full-text keys, declarations and a catalog declaring one, like typed
  properties, since cluster graphs refuse full-text. `db check` compares the in-memory and the persisted
  stats with a recount, for populating indexes too. A store written by a
  binary from before the stats were persisted, after a newer one has
  persisted them, keeps stale values until `db check` reports them; this is
  acceptable only because the full-text format is unreleased.
- **Rejected: a persisted counter key** (it serializes every indexed writer),
  **sharded counters** (batch writers touch every shard and conflict anyway),
  and **a RocksDB merge operator** (the `Txn` overlay, conflict checker,
  replication `Mutation` and every open path would have to learn merges, and
  older binaries would corrupt on open).

**Consistency of statistics.** Postings and df come from the snapshot. N and
avgdl are the latest committed values plus the transaction's own staged delta.
A query can therefore see N and avgdl a few commits newer than its snapshot.
This changes scores slightly and never changes which documents match. In a
quiet store, results are exact, and the differential oracle checks them there.
If exact snapshot statistics are ever required, keep a short version ring of
`(commit_seq, stats)` (V2, only on demand).

### 3. Analyzer (V1)

Indexing and querying use the same pipeline. Its name and version are frozen
in the declaration, so a different pipeline is a new analyzer name and a
recreated index.

1. Split words with UAX #29 (`unicode-segmentation`, already in `Cargo.lock`
   through the TUI; it becomes a direct dependency of `brainwire-core`).
   *e-mail* becomes `e`, `mail`; *3.14* and *don't* stay whole. CJK splits
   into single ideographs, which is documented and not tuned.
2. Lowercase with `char::to_lowercase`.
3. Fold (`standard-folding` only): a frozen table for Latin-1 Supplement and
   Latin Extended-A (`ç→c`, `ã→a`, `ß→ss`, `æ→ae`, `ø→o`, `œ→oe`, …), then drop
   combining marks U+0300–U+036F. NFC and NFD inputs then produce the same
   terms (`São` and `São` both become `sao`). Rejected:
   `unicode-normalization` for full NFKD, a new dependency for scripts our
   users do not have (deferred), and ICU (too heavy).
4. Drop tokens longer than 128 bytes after folding, such as base64 or long URLs.
5. **Stopwords: off.** BM25's IDF already down-weights *de*, *o* and *the*, and
   Portuguese stopword lists remove *não*, which carries meaning. Matches Neo4j's
   default analyzer.
6. **Stemming: off in V1.** Snowball `brazilian` and `english` analyzers come in
   V2 as opt-in, per-index analyzers. They change recall in ways users must
   choose, and they break the "one frozen pipeline" oracle until they have
   their own fixtures.

### 4. Write path

```mermaid
sequenceDiagram
  participant Q as Cypher write
  participant G as graph.rs
  participant T as Txn overlay
  participant K as Committer
  participant R as RocksDB
  Q->>G: merge_node / SET / detach_delete
  G->>G: read old row (already done today)
  G->>G: update_node_indexes(old, new)
  alt any field of a full-text index changed
    G->>G: analyze old and new fields (bounded)
    G->>T: delete old postings, put new postings and doc entry
    G->>T: stage stats delta (N, per-field count and length)
  end
  Q->>K: COMMIT
  K->>K: conflict check (node and document keys; postings excluded)
  K->>R: one synchronous batch: rows + scalar + FT + commit sequence
  K->>K: apply stats delta under lock
```

The hook is `update_node_indexes`. It already receives the old and new row
from its three callers (`merge_node`, `detach_delete`,
`detach_delete_with_control`). Postings are **removed immediately, not
tombstoned**: the old row is in hand, so the exact old keys are known. With
tombstones, queries would need a liveness check per posting and a compaction
job, and this design rules out such jobs. If no field of the index changed, the
transaction writes nothing for it. Otherwise it reads the document entry with
`get_for_update`, deletes all the old document's
postings and writes the new ones; the overlay folds a delete and a later put of
the same key into the put. ACL changes write no postings, because visibility is
checked when the query runs. Populating indexes are maintained by writers too,
as scalar ones are.

### 5. Query syntax (V1)

`queryNodes(indexName, query, {skip, limit})`. The query text goes through the
index analyzer.

| Supported | Meaning |
|---|---|
| `falha deploy` | Terms, combined with OR (Lucene's default operator) |
| `+deploy` | Required term |
| `-rollback` | Excluded term |
| `\+`, `\"`, `\\` … | A Lucene escape: the character is treated as text |

Anything else is refused before any read, with the error
`fulltext query syntax not supported: <construct> at offset <n>; supported: terms, +term, -term`.
`<construct>` is one of `phrase`, `prefix/wildcard`, `fuzzy`, `boost`,
`field`, `group`, `range` or `boolean keyword`. They are detected from
unescaped `"`, `*`/`?`, `~`, `^`, `name:`, `(`/`)`, `[`/`{`, and `AND`/`OR`/`NOT`
in uppercase. Other refusals:
- a query with no positive term;
- query text over 4 KiB, or more than 32 distinct terms after analysis;
- options other than `skip`/`limit`;
- `limit` outside 1..10,000, or `skip + limit` over 10,000;
- an index that is not ready (`index <name> is populating (<p>%)`). There is
  nothing to fall back to: a scan would score against partial statistics.

Duplicate query terms count once. Lucene counts them twice; this is
documented. **`limit` defaults to 1,000.** Neo4j returns every hit by default,
which cannot be done within a bounded top-K budget. This deviation is listed
in the compatibility table; see [owner decisions](#owner-decisions).

### 6. Scoring

BM25 with k1 = 1.2 and b = 0.75, the Lucene and Neo4j values. They are fixed in
V1 and stored in the declaration for later tuning. IDF uses Lucene's always
positive form, `ln(1 + (N − df + 0.5)/(df + 0.5))`.

Fields share one IDF (df counts documents that have the term in any field).
Their saturations add up:
`score(d) = Σ_t idf(t) · Σ_f tf_f(k1+1) / (tf_f + k1(1 − b + b·len_f/avgdl_f))`.
This is BM25F with unit field weights and per-field length normalization.
Rejected: separate BM25 per field with separate IDFs, which needs posting keys
per field (F times as many iterators) for no ranking benefit users asked for.
Field boosts are V2. Scores are not equal to Neo4j's, because the IDF and
length encodings differ. Rank order on the compatibility fixtures should match
in most cases (target, measured in the plan below).

**IDF and avgdl are computed over all documents in the index, visible or not.**
Reasons: per-reader statistics would need a visibility check on every posting
and an O(corpus) pass for N and avgdl in each query, which costs seconds at 1M
documents. A node's score would also differ by reader, so cached and shared
results could not be compared.

**Leak.** A restricted reader can learn approximate **aggregate** frequencies of
a term in documents it cannot see. Example: keep one visible document that
contains *aquisição*, watch its score, and the score reveals how many hidden
documents contain the word. Content, identities and counts of individual
hidden documents never leak. Elasticsearch document-level security has the
same property. Mitigations in V1: index creation requires instance admin,
`SHOW INDEXES` returns `documents` as `null` to readers under read visibility
(the precedent is `graph.project` refusing `scannedRelationshipCount`), and
the guide states the channel. A per-index `statistics: 'visible'` mode,
exact and slow, for small sensitive corpora, is an owner decision.

### 7. Top-K evaluation and ACL

```mermaid
flowchart TD
  A[analyze query; refuse unsupported] --> B[pass 1: df per term<br/>key-only count over posting range]
  B --> C[open one iterator per term<br/>must / should / must-not]
  C --> D{next doc id<br/>min over iterators}
  D --> E[skip if a must is missing<br/>or a must-not matches]
  E --> F[score from posting values]
  F --> G{heap has K and<br/>score ≤ min?}
  G -- yes --> D
  G -- no --> H[visible? node + ACL point read<br/>ReadVisibility::is_visible]
  H -- hidden --> D
  H -- visible --> I[push; evict min if over K]
  I --> D
  D -- exhausted --> J[sort: score desc, node id asc<br/>apply skip; YIELD node, score]
```

**V1 is exhaustive document-at-a-time evaluation with a bounded heap.** Pass 1
counts df. A single-term query skips that pass: ranking does not depend on IDF,
so the IDF is applied at the end. Pass 2 merges the posting iterators in node
id order. Memory is O(query terms + K): the heap is charged `K × 64` bytes up
front, and posting decoding runs inside `budget.scope()`. Time is O(Σ df). The
loop calls `budget.tick()` and `check_deadline()`. A timeout or memory refusal
returns the error and **no partial ranking**, the precedent from
`knowledge.rank`.

**ACL is checked inside the loop, only for candidates that would enter the
heap.** The check is `node_visible_with_control`, the same helper `graph::visible`
uses for every read. The heap only ever holds visible nodes, so a reader gets K
visible results whenever K exist. It is never a fixed K filtered afterwards.
The number of visibility checks is about the number of heap admissions: small
for broad readers, up to df for a reader who sees almost nothing. That case
is the [ACL bitmap pushdown](../../ROADMAP-v2.md#2-query-engine) (#12) problem
and is measured, not hidden. Readers without a visibility policy skip the
check.

Rejected for V1: **WAND / BlockMax-WAND**, which needs per-block maximum
scores that deletes make stale and that a write would have to maintain.
**MaxScore** comes in V2. It needs no stored data, because the bound
`idf(t)·(k1+1)·F` holds for any document. It is correct with the ACL heap,
because the threshold comes from visible documents only, and it pays off on
mixed rare and common queries. It ships when the benchmark shows exhaustive
evaluation misses the targets. **Term-at-a-time accumulators** were rejected
because their memory is O(union of postings).

Ties break on lower node id, which is deterministic and what the oracle
compares.

### 8. Online build, states, drop

- Create writes the declaration as `Populating` plus a job key
  `fulltext-build/<id>`. `Database::index_step` gains the tag next to the
  existing four. Each batch reads nodes of the label by id range with
  `get_for_update`, like `build_batch`. It stops at 1,024 nodes or 262,144
  posting keys, whichever comes first, and writes postings, document entries
  and the stats delta. It reads and analyzes in waves of 16 rows per thread,
  so it reads at most one wave past the posting budget, on
  `server.fulltext_build_threads` threads (default half the cores, at most 4),
  and hands the commit its postings already in key order, outside the ordered
  overlay. The last batch moves the index to `Ready`. The job
  resumes after a restart. Writers maintain populating indexes, so the index is
  complete at the moment it becomes ready.
- Drop removes the declaration and the in-memory stats on commit. The job
  `fulltext-drop/<id>` deletes the index id's key range with one RocksDB range
  tombstone in one commit, so it never delays a build. Nothing writes under a
  dropped id: the id is not reused while the job exists, a writer holding the
  old catalog conflicts on its declaration key, and a build batch of the id
  conflicts on its deleted build job. A native checkpoint carries the
  tombstone; replication never sees one, since cluster graphs refuse
  full-text.
- States in `SHOW INDEXES`: `populating`, `fulltext_ready`. The build cannot fail
  on values, because oversized text is truncated (below), so there is no
  `failed` state.

### 9. Limits (V1 values; the cost of each is a target to measure)

| Limit | Value | When exceeded |
|---|---|---|
| Tokens analyzed per field | 32,768 | Rest ignored; doc flagged `truncated`, counted in `SHOW INDEXES` |
| Distinct terms per document per index | 4,096 | Same flag; bounds write amplification to about 4k puts per document |
| Token length | 128 bytes | Token dropped |
| Fields per index / indexes per graph | 16 / 32 | DDL refused |
| Query text / distinct query terms | 4 KiB / 32 | Query refused |
| `skip + limit` | 10,000 | Query refused |

Quorum: a replicated batch is capped at 100,000 entries (`ApplyLimits`).
Full-text writes multiply entries per document, so the guide tells cluster
writers to use smaller batches, and an over-limit batch is refused as today.

### 10. Virtual graphs, replication, checkpoints

- **Virtual graphs: refused in V1.** `CREATE FULLTEXT INDEX` and `queryNodes` on
  a virtual graph return `full-text indexes are not available on virtual graphs`.
  The [virtual graph design](2026-12-02-virtual-graphs.md) lists full-text
  search as a non-goal. A materialized virtual graph (#47) is a stored graph
  and supports it.
- **Quorum replication:** postings and document entries are ordinary `idx`
  mutations and replicate unchanged. Followers update stats in the apply
  hook. Indexes are created offline before bootstrap, like other catalog
  changes.
- **Checkpoints and backups** need nothing new. The persisted stats are copied
  with `meta`.
- **Downgrade:** an older binary ignores the unknown catalog field and stops
  maintaining postings. This matches the scalar v2 precedent ("do not
  downgrade"). `db check` detects the result; see owner decision 3.

### 11. Observability

- `SHOW INDEXES` / `db.showIndexes` gain the columns `type` (`RANGE` for the
  existing scalar and relationship indexes, `FULLTEXT`), `populationPercent`
  (the build cursor over the label's id range), `options` (analyzer, k1, b),
  `documents` and `truncatedDocuments`. The last two are `null` under read
  visibility. `db.indexes` keeps its five columns and does not list full-text
  indexes, so a client built before full-text keeps working.
- `db.index.fulltext.listAvailableAnalyzers()` returns
  `YIELD analyzer, description, stopwords`.
- `db.memory` is unchanged. Query reservations appear in the pool counters.
  Server-side metrics, never sent to the client, record postings scanned,
  visibility checks and hidden candidates skipped per query.
- `storage_metrics` cannot split `idx` by prefix. `db check NAME` gains a
  full-text audit: it rebuilds each index from the rows and compares the key
  sets and stats exactly.

## Compatibility with Neo4j

| Behaviour | Neo4j 5 | Brainwire V1 |
|---|---|---|
| DDL, `DROP INDEX`, shared index names | yes | same |
| `queryNodes(... ) YIELD node, score` | yes | same |
| Default analyzer | `standard-no-stop-words` | `standard-folding` |
| Default result count | all hits | default `limit` of 1,000, maximum 10,000 |
| Query syntax | full Lucene | terms, `+`, `-`, escapes; the rest refused |
| Score values | Lucene BM25 | BM25F with unit weights: rank is comparable, values are not |
| `queryRelationships`, multiple labels | yes | refused |
| Eventually consistent mode | optional | always consistent at commit |

## Delivery

| Phase | Scope | Exit gate |
|---|---|---|
| **V1 Search** | Catalog and ontology declarations, two analyzers, postings in `idx`, write hook, online build and drop, `queryNodes` (terms, `+`, `-`), exhaustive top-K with ACL inside the loop, `SHOW INDEXES`, `db check` audit, refusal of virtual graphs | Differential oracle green; ACL matrix; build equals incremental; targets below measured and recorded |
| **V1.1 Consumers** | `context.search_text(label, text, index=…)` and the MCP `brainwire_search_text` without `entity_ids` call `queryNodes`; the explicit-IDs mode stays | Context and MCP tests, docs updated |
| **V2 Query** | Phrases (positions in posting values, new format version), prefixes over term ranges, field boosts, MaxScore, `brazilian` / `english` stemmers, `LIMIT` pushdown into K, `db.awaitIndex`, relationship indexes | Oracle extended with each construct |
| **V3 Hybrid** | Item #14: vector (#13) and BM25 fused by RRF with per-stage explain; ACL bitmap pushdown (#12); optional `statistics: 'visible'` | Hybrid recall fixtures in Portuguese and English |

Follow-up outside the phases: record the analyzer's Unicode versions
(segmentation, normalization, lowercase) in each declaration and rebuild the
index when an opened store's build differs. Until then the crates are pinned
exactly in `crates/core/Cargo.toml` and a bump needs a manual rebuild.

## Test strategy

- **Analyzer fixtures** in Portuguese and English: NFC equals NFD, `ç`/`ã`/`õ`,
  *São Paulo*, hyphens, apostrophes, numbers, emoji, overlong tokens, and a
  frozen golden file of terms so that any change to the pipeline fails loudly.
- **Differential oracle (the main gate).** A brute-force scorer in the test
  crate re-analyzes every row with the same analyzer and computes N, df and
  avgdl from scratch. It scores every document, filters with
  `ReadVisibility::is_visible`, sorts by (score desc, id asc) and takes skip and
  limit. Proptest generates graphs, ACLs (allow, deny, connectors, knowledge
  grants) and interleaved create, update, delete, ACL and drop or recreate
  operations, then queries. Node ids must match exactly and scores within 1e-9
  relative. The comparison also runs after reopen, after opening a checkpoint
  and after a replicated apply.
- **Build equals incremental:** the key set after an online build matches the
  key set kept current by writes over the same history, byte for byte.
- **Concurrency:** N threads write disjoint nodes with no full-text conflicts,
  and the stats then equal a recount. A conflict or rollback leaves the stats
  unchanged.
- **ACL:** hidden documents that outrank visible ones never cost a slot. A
  `deny_all` reader gets an empty result. A reader seeing 1% of documents still
  gets K results.
- **Budget:** a tiny budget returns `MemoryLimit` and a short deadline returns
  `TimedOut`, with no partial rows. Each refusal message is pinned.
- **Compatibility:** the Python `neo4j` driver runs the DDL, `queryNodes`,
  `SHOW INDEXES` and the refusals over Bolt.

## Benchmark plan (all **not measured**)

Corpus: 1,000,000 generated documents with a seed, Zipf vocabulary,
Portuguese and English mixed, a title of about 8 tokens and a body of about 200
tokens, plus an ACL model in which a restricted reader sees 10%. Optionally a
public Portuguese and English abstracts corpus, kept outside the repo.
Conditions follow [BENCHMARKS.md](../../BENCHMARKS.md).

| Measure | Target |
|---|---|
| Online build, 1M docs | ≥ 20,000 docs/s on 8 vCPU, local NVMe |
| Write overhead | p95 commit latency of a 200-token document ≤ 2× the same write without the index |
| Disk | Full-text keys ≤ 1.5× the raw indexed text bytes after compaction |
| Rare and mixed queries (2–3 terms, df ≤ 1%) | p95 ≤ 20 ms warm, limit 10 |
| Common term (df ≥ 30%) | p95 ≤ 150 ms warm; this is the MaxScore trigger |
| Restricted reader (10% visible) | p95 ≤ 2× the unrestricted p95 on the same query |
| Stats rebuild on open | ≤ 0.5 s for 1M documents |
| Rank agreement with Neo4j on the fixtures | ≥ 0.9 overlap@10, reported, not a gate |

## Owner decisions

1. **Score side channel:** global statistics, with the aggregate leak documented
   in the guide (a restricted reader can infer approximate counts of a term in
   documents it cannot see, never their content or identity).
   `statistics: 'visible'` is deferred.
2. **Default `limit`:** 1,000 hits, maximum 10,000 (an explicit larger `limit`
   is refused with a message asking for `skip`/`limit` paging). 100 would
   silently cut applications that expect Neo4j's "all hits"; 1,000 keeps the
   heap small.
3. **Downgrade:** documented "no downgrade", as with scalar v2.
4. **Default analyzer:** `standard-folding` (accent folding), stated as a
   difference from Neo4j.
5. **Oversized text:** text past the per-field token limit or the per-document
   distinct-term limit is ignored, and the document is flagged and counted in
   `SHOW INDEXES`; the write is not refused.

## Left to the builder

Varint layout, the exact folding table, batch sizes within the stated bounds,
iterator read-ahead, and the error code mapping, provided that the oracle, ACL
and refusal gates hold.
