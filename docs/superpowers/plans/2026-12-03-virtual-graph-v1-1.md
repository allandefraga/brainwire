# Virtual graph V1.1 (application compatibility) Implementation Plan

> **For agentic workers:** execute phase by phase; each phase is implemented by
> one worker and reviewed by a fresh reviewer before the next starts.

**Goal:** Let an application adapter that already works on stored graphs read a
virtual graph: discovery procedures, the `labels()` forms, label inference from
typed edges, undirected relationships, and — where a pattern is genuinely
ambiguous — untyped relationships and unlabeled nodes.

**Why now:** a compatibility run against a real application's adapter (synthetic
data, 2026-12-03) found every V1 virtual result correct where it ran, but 5 of 9
read-query families refused: discovery `CALL`s, `-[r]-`, `MATCH (n)`,
`'Event' IN labels(x)`, `labels(n)[0]`, `any(lbl IN labels(n) WHERE …)`.

**Spec:** [`docs/design/2026-12-02-virtual-graphs.md`](../../design/2026-12-02-virtual-graphs.md)
§4 "Cypher coverage" (each construct added with differential tests) and the
V1 implementation notes. **Previous plan:** [V1](2026-12-02-virtual-graph-v1.md).

## Global constraints
- All V1 global constraints still hold (bind-only values, quoted identifiers
  from the mapping, one ACL semantics through `bw_visible` + Rust recheck,
  read-only, default build unchanged, English, organization-agnostic, synthetic
  data, commits as `Allan <hi.allanfraga@gmail.com>`, explicit staging, no push).
- **Oracle:** every new construct is covered in
  `crates/server/tests/virtual_differential.py` and must return the same rows
  on the virtual graph and on the same data loaded into a stored graph, for
  the unrestricted, restricted and see-nothing readers. Add a second fixture
  in the "per-type table" layout (one table per label `n_<Label>`, one per
  relationship `e_<TYPE>__<From>__<To>`, string `entity_id`/`edge_id`,
  `from_id`/`to_id`, ACL list columns with neutral names) and a corpus of
  adapter-style queries: per-label node reads, keyset paging, typed and
  untyped edge existence, a timeline with `NOT 'Event' IN labels(x)` and
  `r.event_type IN $types`, a neighbourhood query
  `MATCH (e:L {entity_id:$id})-[r]-(n) RETURN type(r), labels(n)[0], count(*)`,
  a two-hop schema query, `MATCH (n) WHERE any(lbl IN labels(n) WHERE lbl IN $types)`,
  and an untyped `-[r]->` between two id sets.
- Out-of-scope constructs keep the stable `NotSupported` error; a pattern
  whose expansion exceeds 64 table combinations is refused as
  `"ambiguous pattern (too many table combinations)"`.

## Phase 1 — static resolution (no unions)
- `labels(n)` folds to a constant one-element list when `n`'s label is known;
  `'X' IN labels(n)`, `labels(n)[k]` (integer literal `k`, Cypher out-of-range
  → null), `size(labels(n))`, and `any/all/none/single(v IN labels(n) WHERE …)`
  fold over that list; `x IN <list>` already expands per R9.
- Label inference: an unlabeled node bound only through typed relationships
  takes the endpoint label(s) the edge tables allow; when exactly one label
  remains it is a plain labeled node.
- Undirected typed relationships `(a)-[r:T]-(b)`: enumerate the edge table's
  two orientations, prune those whose endpoint labels contradict known labels;
  if exactly one orientation remains translate it as directed; if both remain
  (self-typed edges) translate as a symmetric read, preserving Cypher's
  semantics for self-loops (compare with the stored graph). The case of
  unknown endpoints with different labels moved to Phase 3 (union expansion).
- Tests: translator unit tests for each fold and inference; executor tests;
  harness cases.

## Phase 2 — read-only discovery procedures on virtual graphs
- Support `CALL dbms.components()`, `db.labels()`, `db.relationshipTypes()`,
  `db.propertyKeys()`, `db.schema()`, `db.indexes()`, `db.showIndexes()` and
  plain `SHOW INDEXES` on a virtual graph, answered from the mapping (and the
  source's column types) with exactly the field names, row shapes and types
  the stored graph returns for an equivalent graph, including `YIELD`/`WHERE`/
  `RETURN` forms the stored graph accepts. Virtual graphs have no indexes
  (empty results with the stored shape). Access rules (which principals and
  visibility contexts may call each procedure, and the error otherwise) match
  the stored graph exactly. Every other `CALL` stays `NotSupported`.
- Tests: for each procedure, the same call on the stored copy and on the
  virtual graph returns the same rows (harness) and the same errors per reader.

## Phase 3 — union expansion for genuinely ambiguous patterns
- Untyped (`-[r]-`, `-[r]->`), multi-type (`[:A|B]`) relationships and
  unlabeled nodes that remain ambiguous after Phase 1 expand to the set of
  compatible (vertex table, edge table, orientation) combinations, compiled as
  `UNION ALL` of per-combination selects with one common column layout:
  per union-typed variable a label (or type) discriminator column, the
  canonical `entity_id` text, and the union of property columns (NULL where a
  table lacks the property), plus ACL columns when filtering.
- New output column variants (or a label/type discriminator on the existing
  ones) so the executor builds each row's node/relationship with its own label
  or type; `labels(n)`, `type(r)`, `n:Label` read the discriminator; later
  clauses that re-match a union-typed carried node join on the discriminator
  and `entity_id` text.
- Visibility: every vertex reference in every branch goes through the
  filtered CTE (R8); edges visible only with both endpoints visible.
- Tests: translator tests for expansion and the 64-combination cap; executor
  tests for mixed-label results; harness cases above (neighbourhood,
  `MATCH (n)` with label filter, untyped edges between id sets) equal to the
  stored graph for all readers.

## Phase 4 — docs
Guide (supported/refused table, discovery procedures), CHANGELOG `Unreleased`,
ROADMAP #46 evidence where relevant.

## Phase 5 — identity comparison and keys()
**Why:** a compatibility retest against a real application adapter (synthetic
data) left two gaps: comparing two node variables (`neighbor <> e` in a 2-hop
neighbourhood query) was refused as "node or relationship used as a value", and
`keys(n)` / `keys(r)`, which the adapter uses to sample property keys, was
refused.
- `=` / `<>` between node (or relationship) variables of the same kind compare
  the label (type) and the canonical entity id text, so they work for static,
  union-typed and `WITH`-carried variables; `IS NULL` / `IS NOT NULL` work on
  entity variables. An absent `OPTIONAL MATCH` side gives null, as in the stored
  graph. A node against a relationship or a scalar is never equal (`<>` is
  true), also as stored. Ordering comparisons stay refused.
- `keys(n)` / `keys(r)` return what the stored graph returns: the non-null
  properties sorted by name, without `entity_id` and `acl_*`; for a union the
  keys come from the row's own table. Property names are binds.
- Oracle: the adapter shapes (`keys(n)` sampling with `__schema_marker IS NULL`,
  `keys(r)`), identity comparisons (static, union, OPTIONAL-null, the 2-hop
  query with `neighbor <> e`) on both fixtures, all readers. The harness drops
  the oracle-only `edge_key` from the stored side's key lists.
