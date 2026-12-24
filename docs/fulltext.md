# Full-text search with BM25

A full-text index answers "the 10 most relevant tickets for *falha no deploy*"
inside the database, matching on the same snapshot and under the same per-node
ACL as every other read; scores use reader-specific statistics (see
[below](#statistics-and-the-snapshot)). The surface is Neo4j's:
`CREATE FULLTEXT INDEX` and `CALL db.index.fulltext.queryNodes`. The design,
with the owner decisions, is in
[the design note](design/2026-12-04-fulltext-bm25-design.md).

It ranks words, phrases, prefixes and words with typing errors over node properties. It does
not support wildcards inside a word, field boosts, stemming, relationship
indexes or fusion with [vector search](vectors.md).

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

The words can come from the row, and later clauses can read or write what was found.
The search runs once per row:

```cypher
MATCH (t:Topic)
CALL db.index.fulltext.queryNodes('ticket_text', t.words, {limit: 5}) YIELD node
MERGE (t)-[:ABOUT]->(node)
```

`limit` defaults to **1,000**. The maximum is 10,000, and `skip + limit` must not
exceed 10,000. Neo4j returns every hit by default, which cannot be done within a
bounded top-K budget.

| Syntax | Meaning |
| --- | --- |
| `falha deploy` | Terms, combined with OR |
| `"falha no deploy"` | The words side by side, in this order, in one field |
| `depl*` | Every word that starts with `depl` |
| `deplyo~` | Every word at most 2 edits away: a letter added, removed or changed, or two neighbours swapped. `deplyo~1` allows 1 |
| `+deploy` | The term is required |
| `-rollback` | The term excludes a document |
| `\+`, `\"`, `\\` | A Lucene escape: the character is text |

The query text goes through the index's analyzer, so `Ação` and `acao` are the
same term under the default analyzer. A term repeated in the query counts
**once** (Lucene counts it twice). A query needs at least one term that is not
excluded. `+` and `-` also go before a phrase, a prefix and a fuzzy word. Inside quotes only `\`
has a meaning, and one word in quotes is that word.

A phrase, a prefix or a fuzzy word scores as one term: its frequency is how often the phrase
occurs, or how many words of the field start with the prefix, and its IDF counts the
documents where it does. Their cost is not that of a word:

- **A prefix** reads the postings of every word it starts, and keeps them in memory
  for the query. A short one (`a*`) on a large index can pass `memory.query`, which
  refuses it.
- **A fuzzy word** does the same with every word close to it, and first finds them in the
  sorted words of the index, skipping each start that is already too far. An exact word and
  a close one count the same; for the exact ones first, ask for both: `deploy deploy~`.
- **A phrase** reads the text of each document that holds all its words in one
  field, because the index keeps no positions. A phrase with one rare word is fast.
  Text past the limits below is not matched.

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
  G -- no --> H[visible to this reader? ACL row]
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

### Statistics and the snapshot

A restricted reader's scores are measured on the documents it can see that hold a
term of the query: the document count, the document frequencies and the mean field
lengths all come from those, in the transaction snapshot. Hidden text cannot change
these scores, and the cost follows the number of matches, not the size of the index:
a rare term is fast on an index of any size. The scores of a restricted reader and an
unrestricted one are therefore not on the same scale; compare them within one result.

Unrestricted readers use the latest committed totals plus their own writes.
A concurrent commit can move a score without changing the matching nodes.
`SHOW INDEXES` hides document and truncation counts under node visibility.

## Analyzers

| Name | Pipeline |
| --- | --- |
| `standard-folding` (default) | Split words with Unicode UAX #29, lowercase, decompose (NFD), drop combining marks, recompose (NFC), then map letters that do not decompose (`ø`, `æ`, `œ`, `ß`, `ł`, `đ`, `ŧ`, `þ`, ...) to ASCII. `São` in NFC or NFD becomes `sao`; `acao` finds `ação`. |
| `standard-no-stop-words` | The same split and lowercase, no folding. NFC and NFD spellings are different terms. |
| `standard-emoji` | `standard-folding`, and each emoji is a term too (`🚀`), whatever its skin tone. The other two drop emoji. A store with such an index does not open in a version before 0.46. |

None removes stop words or stems. The default differs from Neo4j's, which is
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
indexes; use `SHOW FULLTEXT INDEXES`, `SHOW INDEXES YIELD *` or `CALL db.showIndexes()`
to see them.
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
| Query syntax | `fulltext query syntax not supported: <construct> at offset <n>; supported: words, "a phrase", prefix*, fuzzy~, +required, -excluded` where `<construct>` is `wildcard`, `phrase inside a word`, `phrase without its closing quote`, `text right after a phrase`, `fuzzy without a word`, `fuzzy other than ~0, ~1 or ~2`, `boost`, `field`, `group`, `range` or `boolean keyword` |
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
| DDL | `unknown full-text analyzer <name>; available: standard-folding, standard-no-stop-words, standard-emoji` |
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
| Query syntax | full Lucene | words, phrases, `prefix*`, `fuzzy~`, `+`, `-`, escapes; the rest refused |
| Repeated query term | counted twice | counted once |
| Score values | Lucene BM25 | BM25F with unit weights: rank is comparable, values are not |
| `queryRelationships`, multiple labels | yes | refused |
| Eventually consistent mode | optional | always consistent at commit |
| Bare `SHOW INDEXES` | lists every index, full-text included | lists scalar and relationship indexes only (kept for older clients); use `SHOW ALL INDEXES` or `SHOW INDEXES YIELD *` |
