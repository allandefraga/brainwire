# Virtual graph V1 (Translate) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A named, read-only virtual graph whose Cypher queries run as one DuckDB SQL query over DuckDB or DuckLake tables described by a mapping, with stored-graph ACL semantics, a pinned snapshot, `EXPLAIN` and a stable error for everything outside the V1 scope.

**Architecture:** A new workspace crate `crates/virtual` (`brainwire-virtual`) holds the mapping model, a SQL/PGQ DDL subset parser, a small SQL AST with a DuckDB renderer, and a translator from the existing Cypher AST (`brainwire_cypher::ast::Query`). The DuckDB source and the executor sit behind the crate feature `duckdb`, so the default workspace build compiles no C++. The server gains the feature `virtual-duckdb`, a registry of virtual graphs under `data_dir/.vgraphs/`, a virtual transaction loop in the engine worker, and `brainwire vgraph create|status|drop`.

**Tech Stack:** Rust 2021 (workspace), `duckdb` crate (bundled, optional), existing `brainwire-core`, `brainwire-cypher`, `brainwire-server`; Python harness using the in-repo `brainwire` client and `duckdb==2.0.1`.

**Spec:** [`docs/design/2026-12-02-virtual-graphs.md`](../../design/2026-12-02-virtual-graphs.md), phase **V1 Translate**, sections 1, 2, 4 (V1 pushdown scope), 5, 6, 8.

## Global Constraints

- Code, comments, docs and commit messages in English; organization-agnostic; synthetic data only (`AGENTS.md`).
- Commits on `codex/virtual-graph-design` as `Allan <hi.allanfraga@gmail.com>`; stage files explicitly; `git diff --cached --check` before each commit; no push.
- Default build unchanged: `cargo test --workspace --locked --offline`, `cargo clippy --workspace --all-targets --locked --offline -- -D warnings` and `cargo fmt --all -- --check` pass **without** any new feature. The `duckdb` dependency is `optional = true`.
- Feature checks: `cargo test -p brainwire-virtual --features duckdb --locked` and `cargo test -p brainwire-server --features virtual-duckdb --locked`, plus clippy with the same features and `-D warnings`.
- Pin the `duckdb` crate to the release whose bundled DuckDB equals CI's Python `duckdb==2.0.1`, so one cached DuckLake extension loads in both. If no such crate release exists, bump CI's Python pin to the crate's DuckDB version in the same task.
- No runtime extension download: DuckLake loads only from `server.virtual_duckdb_extension_dir`; `INSTALL`/autoload stay disabled.
- Every value reaches DuckDB as a bind parameter (`$1…$n`), including Cypher literals. Identifiers come only from the validated mapping and are double-quoted.
- Virtual graphs are read-only. Writes, `CALL`, and every construct outside the V1 scope return `Neo.ClientError.Statement.NotSupported` with a message naming the construct.
- V1 scope (design §4): fixed-length directed `MATCH` with one relationship type per hop, `OPTIONAL MATCH`, `WHERE`, `WITH`/`RETURN` with aggregates, `DISTINCT`, `ORDER BY`, `SKIP`/`LIMIT`, `UNION`/`UNION ALL`, `CASE`. Refused: variable-length, path variables, undirected or untyped or multi-type relationships, multi-label node patterns, `UNWIND`, `EXISTS`/`exists()`, list comprehension, `reduce`, quantifiers, map projection, regex `=~`, index/slice, `id()`.
- Out of V1: the pushdown cost guard (§8, arrives with warehouse sources in V3) and the `latest`/`wait(t)` freshness modes (§5); V1 pins one snapshot per Bolt transaction (`snapshot` mode).
- ACL semantics are exactly `brainwire_core::acl::ReadVisibility::is_visible`; no second implementation in SQL.
- Design deviations recorded in the design's "V1 implementation notes": hand-written SQL AST (DataFusion arrives in V2), ACL through a DuckDB scalar function that calls the Rust rule, oracle loader inside the differential harness, undirected relationships refused, graphs loaded at server start, results materialised per RUN within the query budget.

## Review Focus

- A source table changes after `vgraph create` (column dropped, renamed or retyped): the query fails with an error naming graph, table and column; never wrong rows. Test in Task 11.
- A parameter whose type does not match the column (string vs integer, null, list for `IN`): Cypher semantics (equality `false`, ordering `null`), never a DuckDB cast error. Tests in Tasks 4 and 11.
- A result larger than the query budget: refused with the existing memory error before the process grows; DuckDB's own `memory_limit` holds. Test in Task 11.
- Two sessions with different principals on the same virtual graph at the same time: each sees only its own rows; the visibility state of one never leaks into the other. Test in Task 12.
- Keys with Unicode, quotes, colons and composite keys: `entity_id`, element ids and `{entity_id: $x}` anchors round-trip exactly. Tests in Tasks 1 and 11.

---

### Task 1: Crate, mapping model and structural validation

**Files:**
- Create: `crates/virtual/Cargo.toml`, `crates/virtual/src/lib.rs`, `crates/virtual/src/mapping.rs`
- Modify: `Cargo.toml` (workspace `members`), `Cargo.lock`
- Test: `crates/virtual/src/mapping.rs` (`#[cfg(test)]`)

**Interfaces:**
- Produces (`brainwire_virtual::mapping`):
  - `pub struct VirtualMapping { pub version: String, pub source: SourceSpec, pub governed: bool, pub nodes: Vec<VertexTable>, pub edges: Vec<EdgeTable> }`
  - `pub enum SourceSpec { DuckDb { path: PathBuf }, DuckLake { catalog: String, data_path: Option<String>, snapshot: SnapshotSpec } }`; `pub enum SnapshotSpec { Latest, Version(u64) }`
  - `pub struct VertexTable { pub label: String, pub table: String, pub key: Vec<String>, pub properties: BTreeMap<String, String>, pub acl: Option<AclColumns> }` (property name → column)
  - `pub struct AclColumns { pub allow: String, pub deny: Option<String>, pub connector_ids: Option<String>, pub source_table: Option<String>, pub sources: Option<String>, pub document_id: Option<String> }`
  - `pub struct EdgeTable { pub rel_type: String, pub table: String, pub key: Vec<String>, pub source: Endpoint, pub target: Endpoint, pub properties: BTreeMap<String, String> }`; `pub struct Endpoint { pub label: String, pub columns: Vec<String> }`
  - `impl VirtualMapping { pub fn from_json(text: &str) -> Result<Self, MappingError>; pub fn validate(&self) -> Result<(), MappingError>; pub fn vertex(&self, label: &str) -> Option<&VertexTable>; pub fn edge(&self, rel_type: &str) -> Option<&EdgeTable> }`
  - `pub fn entity_id(key: &[Value]) -> String` — one key: integers as decimal text, strings verbatim, booleans `true`/`false`; several: compact JSON array of the values.
  - `#[derive(thiserror::Error)] #[error("{0}")] pub struct MappingError(pub String)`
- JSON shape: serde with `deny_unknown_fields`; `source` is `{"kind":"duckdb","path":…}` or `{"kind":"ducklake","catalog":…,"data_path":…,"snapshot":"latest"|<u64>}`; edges use `"type"` for `rel_type`.

- [ ] **Step 1: Write the failing tests** — `parses_the_design_example` (two vertex tables, one edge table, `governed: true`, ACL columns on both vertices; asserts every field), `rejects_duplicate_label`, `rejects_label_on_two_tables`, `rejects_unknown_endpoint_label`, `rejects_endpoint_arity_mismatch` (endpoint `columns.len()` ≠ referenced vertex `key.len()`), `rejects_reserved_property_names` (`entity_id`, any `acl_` prefix), `rejects_non_identifier_names` (label, type, table and column must match `[A-Za-z_][A-Za-z0-9_]*`; table may be `schema.table`), `rejects_governed_without_acl_columns`, `entity_id_is_canonical` (`[Int(7)]`→`"7"`, `[Str("a:b\"é")]`→`"a:b\"é"`, `[Str("x"), Int(1)]`→`["x",1]`).
- [ ] **Step 2: Run** `cargo test -p brainwire-virtual` — expected: FAIL (crate missing).
- [ ] **Step 3: Implement** the crate (deps: `brainwire-core`, `serde`, `serde_json`, `thiserror`; no `duckdb` yet) and add `"crates/virtual"` to workspace members.
- [ ] **Step 4: Run** `cargo test -p brainwire-virtual` and `cargo test --workspace --locked --offline` — expected: PASS.
- [ ] **Step 5: Commit** `feat(virtual): add the virtual graph mapping model`.

### Task 2: SQL/PGQ DDL subset

**Files:**
- Create: `crates/virtual/src/ddl.rs`
- Test: `crates/virtual/src/ddl.rs` (`#[cfg(test)]`)

**Interfaces:**
- Consumes: Task 1 types.
- Produces: `pub fn from_ddl(ddl: &str, companion_json: &str) -> Result<(String, VirtualMapping), MappingError>` returning the graph name and a validated mapping. Companion JSON: `{"version","source","governed","acl":{"<Label>":AclColumns}}` with `deny_unknown_fields`.
- Grammar: `CREATE PROPERTY GRAPH name VERTEX TABLES ( t KEY (c,…) LABEL L [PROPERTIES (c,…)] , … ) [EDGE TABLES ( t [AS alias] KEY (c,…) SOURCE KEY (c,…) REFERENCES vt (c,…) DESTINATION KEY (c,…) REFERENCES vt (c,…) LABEL T [PROPERTIES (c,…)] , … )] [;]`. Keywords case-insensitive. `NODE TABLES` accepted as a synonym of `VERTEX TABLES`. `PROPERTIES (c)` maps property `c` to column `c`.

- [ ] **Step 1: Write the failing tests** — `ddl_matches_json_for_design_example` (the DDL in design §1 plus a companion equals the JSON mapping of Task 1), `node_tables_synonym`, `references_must_name_a_vertex_table`, `rejects_multiple_labels_per_table` (error text contains `LABEL`), `rejects_unknown_clause_with_offset` (error contains the byte offset).
- [ ] **Step 2: Run** `cargo test -p brainwire-virtual ddl` — expected: FAIL.
- [ ] **Step 3: Implement** a hand-written tokenizer and recursive-descent parser in `ddl.rs`; no new dependency.
- [ ] **Step 4: Run** `cargo test -p brainwire-virtual` — expected: PASS.
- [ ] **Step 5: Commit** `feat(virtual): parse a SQL/PGQ property graph subset`.

### Task 3: SQL AST and DuckDB renderer

**Files:**
- Create: `crates/virtual/src/sql.rs`
- Test: `crates/virtual/src/sql.rs` (`#[cfg(test)]`)

**Interfaces:**
- Produces (`pub(crate)`): `SqlQuery` (a `WITH` list of named `Select`s, a body `Select`, and `unions: Vec<(bool /*all*/, Select)>`), `Select` (`distinct`, items with aliases, `from: TableRef`, joins `Inner|Left` with `ON` expression, `where_`, `group_by`, `having`, `order: Vec<(SqlExpr, bool /*desc*/)>`, `limit`, `offset`), `TableRef { name: String, alias: String, at_version: Option<u64> }`, `SqlExpr` (column, bind, null, comparison, boolean, arithmetic, function call, `CASE`, `IS NULL`, `IN` list, `EXISTS`-free).
- `pub(crate) fn render(query: &SqlQuery, binds: &[Value]) -> String`.
- Rules: identifiers double-quoted with `"` doubled; `schema.table` quoted per part; `at_version` renders `AT (VERSION => n)` after the table; ascending order renders `NULLS LAST`, descending `NULLS FIRST`; binds render `$1…$n` in `binds` order; no literal value is ever rendered inline except `NULL`, `TRUE`, `FALSE`.

- [ ] **Step 1: Write the failing tests** — `quotes_identifiers` (`a"b` → `"a""b"`), `renders_at_version`, `orders_nulls_like_cypher`, `renders_left_join_and_union_all`, `binds_are_positional` (three binds → `$1,$2,$3` in order).
- [ ] **Step 2: Run** `cargo test -p brainwire-virtual sql` — expected: FAIL.
- [ ] **Step 3: Implement** the AST and renderer.
- [ ] **Step 4: Run** — expected: PASS.
- [ ] **Step 5: Commit** `feat(virtual): render DuckDB SQL from a small AST`.

### Task 4: Translator — patterns, filters and plain projections

**Files:**
- Create: `crates/virtual/src/translate.rs`
- Modify: `crates/virtual/Cargo.toml` (dep `brainwire-cypher`)
- Test: `crates/virtual/tests/translate.rs`

**Interfaces:**
- Consumes: `brainwire_cypher::ast::{Query, Clause, Pattern, NodePat, RelPat, Direction, Projection, Expr}`, Task 1 mapping, Task 3 AST.
- Produces:
  - `pub struct TranslateOptions { pub visibility_filter: bool, pub snapshot: Option<u64> }`
  - `pub struct Translation { pub sql: String, pub binds: Vec<Value>, pub columns: Vec<OutputColumn> }`
  - `pub enum OutputColumn { Scalar { name: String }, Node { name: String, label: String, key_width: usize, props: Vec<String>, acl: bool }, Rel { name: String, rel_type: String, key_width: usize, props: Vec<String>, source_label: String, target_label: String } }` — the ordered SQL result columns per output field: a node is `key… , props…, [acl columns]`; a relationship is `edge key…, source key…, target key…, props…`.
  - `pub fn translate(query: &Query, mapping: &VirtualMapping, params: &BTreeMap<String, Value>, options: &TranslateOptions) -> Result<Translation, TranslateError>`
  - `pub enum TranslateError { Unsupported { construct: &'static str }, Semantic(String) }`
- Rules: each node variable joins its vertex table; each hop joins its edge table on the endpoint columns, `Out` = source→target, `In` = target→source; inline property maps become equality conjuncts; `entity_id` compares against the canonical key text (Task 1 `entity_id` format, built in SQL); rows with a NULL key never match; relationship variables of the same type inside one `MATCH` are pairwise distinct by edge key; Cypher literals and params become binds; equality between incompatible scalar types (from mapping column types, literal and param types) is `FALSE`, ordering between them is `NULL`; integer/float compare numerically; functions allowed: `toLower`, `toUpper`, `trim`, `size` (string or list), `coalesce`, `abs`, `toString`, `toInteger`, `toFloat`, `labels(n)` (constant list), `type(r)` (constant), `elementId(n)`; any other construct returns `Unsupported` with its name (`"variable-length relationship"`, `"path variable"`, `"undirected relationship"`, `"untyped relationship"`, `"multiple relationship types"`, `"multiple labels"`, `"UNWIND"`, `"EXISTS"`, `"list comprehension"`, `"reduce"`, `"quantifier"`, `"map projection"`, `"regular expression"`, `"index or slice"`, `"id()"`, `"CALL"`, `"write clause"`, unknown function `"function <name>"`).

- [ ] **Step 1: Write the failing tests** — fixture mapping = design example. `one_hop_sql_is_stable` (golden SQL and binds for `MATCH (c:Customer {customer_id:$id})-[b:BOUGHT]->(p:Product) RETURN c, b, p.name`), `incoming_hop_swaps_endpoints`, `same_type_relationships_are_distinct`, `string_param_against_integer_column_is_false` (equality becomes `FALSE`, no cast), `entity_id_anchor_uses_canonical_key`, `literals_are_bound_not_inlined` (the rendered SQL contains no `'x'`), and one `refuses_<construct>` test per refused construct above asserting the exact construct string.
- [ ] **Step 2: Run** `cargo test -p brainwire-virtual --test translate` — expected: FAIL.
- [ ] **Step 3: Implement** `translate` for `MATCH`/`WHERE`/`RETURN` without aggregation, `DISTINCT`, `ORDER BY`, `SKIP`, `LIMIT`.
- [ ] **Step 4: Run** — expected: PASS.
- [ ] **Step 5: Commit** `feat(virtual): translate fixed-length MATCH to SQL`.

### Task 5: Translator — WITH, aggregates, OPTIONAL MATCH, UNION, CASE

**Files:**
- Modify: `crates/virtual/src/translate.rs`
- Test: `crates/virtual/tests/translate.rs`

**Interfaces:**
- Consumes/Produces: Task 4 (no new public names).
- Rules: each `WITH` becomes a named CTE; grouping keys are the non-aggregate items (a node item groups by its key and carries its other columns with `any_value`); `count(*)`, `count(x)`, `count(DISTINCT x)`; `sum` of no rows is `0` (`coalesce`); `avg` returns a float; `min`/`max`; `collect(x)` skips nulls (`list(x) FILTER (WHERE x IS NOT NULL)`, empty list when no rows); `OPTIONAL MATCH` is a `LEFT JOIN` to a subquery that contains its pattern and its own `WHERE`, joined on the already-bound variables' keys; `UNION` / `UNION ALL` require identical field names (else `Semantic`); simple and generic `CASE`.

- [ ] **Step 1: Write the failing tests** — `with_aggregate_then_filter`, `node_grouping_carries_properties`, `sum_of_no_rows_is_zero`, `collect_skips_nulls`, `optional_match_keeps_unmatched_rows` (golden SQL has `LEFT JOIN` and the optional `WHERE` inside the subquery), `union_requires_same_fields`, `case_both_forms`.
- [ ] **Step 2: Run** — expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `cargo test -p brainwire-virtual` — expected: PASS.
- [ ] **Step 5: Commit** `feat(virtual): translate WITH, aggregates, OPTIONAL MATCH and UNION`.

### Task 6: Visibility filter in translated SQL

**Files:**
- Modify: `crates/virtual/src/translate.rs`
- Test: `crates/virtual/tests/translate.rs`

**Interfaces:**
- Produces: the SQL function name contract `bw_visible(allow, deny, connector_ids, source_table, sources, has_document_id) -> BOOLEAN` (absent ACL columns render as `NULL`; `has_document_id` renders `document_id IS NOT NULL` or `FALSE`). Implemented in Task 7.
- Rules: when `options.visibility_filter` is true and the mapping is governed, every vertex table reference is replaced by a CTE `SELECT * FROM t WHERE bw_visible(…)`, so joins, `OPTIONAL MATCH`, counts and aggregates only ever see visible nodes and an edge survives only with both endpoints visible; `OutputColumn::Node.acl` is true and the node's ACL columns are appended for the fail-closed recheck. When false, no filter and no ACL columns.

- [ ] **Step 1: Write the failing tests** — `governed_wraps_every_vertex_reference` (count of `bw_visible(` equals the number of vertex references, including inside `OPTIONAL MATCH`), `count_is_after_visibility` (the aggregate reads the filtered CTE), `open_graph_has_no_filter`.
- [ ] **Step 2: Run** — expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** — expected: PASS.
- [ ] **Step 5: Commit** `feat(virtual): filter vertex tables by node visibility in SQL`.

### Task 7: DuckDB source

**Files:**
- Create: `crates/virtual/src/duck.rs` (`#[cfg(feature = "duckdb")]`)
- Modify: `crates/virtual/Cargo.toml` (`duckdb = { version = "=<pinned>", features = ["bundled", "vscalar"], optional = true }`, `[features] duckdb = ["dep:duckdb"]`), `Cargo.lock`
- Test: `crates/virtual/tests/duck.rs` (`#![cfg(feature = "duckdb")]`)

**Interfaces:**
- Produces:
  - `pub struct DuckOptions { pub memory_limit_mib: u64, pub threads: u16, pub extension_dir: Option<PathBuf> }`
  - `pub struct DuckSource` — `pub fn open(spec: &SourceSpec, options: &DuckOptions) -> Result<DuckSource, VirtualError>` (DuckDB files open `READ_ONLY`; DuckLake attaches `READ_ONLY` after `LOAD` from `extension_dir`; `autoinstall_known_extensions` and `autoload_known_extensions` off; `memory_limit` and `threads` set)
  - `pub fn begin(&self, visibility: Option<&ReadVisibility>) -> Result<SourceTxn, VirtualError>` — a fresh connection (`try_clone`), `BEGIN TRANSACTION`, `bw_visible` registered with this transaction's `ReadVisibility` captured, DuckLake snapshot resolved once (`SnapshotSpec::Latest` → current snapshot id)
  - `pub struct SourceTxn` — `pub fn snapshot(&self) -> Option<u64>`; `pub fn query(&mut self, sql: &str, binds: &[Value], charge: &mut dyn FnMut(usize) -> Result<(), VirtualError>) -> Result<Vec<Vec<Value>>, VirtualError>` (converts DuckDB types to `Value`; `DATE`/`TIMESTAMP` → ISO-8601 `Str`; lists → `List`; charges the estimated bytes of each row before keeping it); `pub fn interrupt_handle(&self) -> Arc<duckdb::InterruptHandle>`; `pub fn columns(&self, table: &str) -> Result<Vec<(String, ColumnType)>, VirtualError>`
  - `pub enum ColumnType { Boolean, Integer, Float, String, StringList, Other(String) }`
  - `pub enum VirtualError { Unsupported { construct: String }, Semantic(String), Mapping(String), ReadOnly, Source(String), Memory(ExecError), TimedOut, Cancelled, AclRecheck }` in `crates/virtual/src/error.rs` (non-gated), with `pub fn code(&self) -> &'static str`: `Unsupported`/`ReadOnly` → `Neo.ClientError.Statement.NotSupported`; `Semantic` → `Neo.ClientError.Statement.SemanticError`; `Mapping`/`Source` → `Neo.TransientError.General.DatabaseUnavailable`; `TimedOut` → `Neo.ClientError.Statement.ExecutionTimedOut`; `Cancelled` → `Neo.TransientError.Transaction.Terminated`; `AclRecheck` → `Neo.DatabaseError.General.UnknownError`; `Memory` keeps the existing memory error code and marker.
- `bw_visible` builds a `NodeAcl` from its arguments and returns `visibility.is_visible(Some(&acl), has_document_id)`; a NULL `allow` list means no ACL (denied).

- [ ] **Step 1: Write the failing tests** — `opens_read_only` (a write through `query` fails), `reads_typed_values` (boolean, integer, double, varchar, varchar[], date→ISO string), `visibility_function_matches_rust_rule` (proptest over `NodeAcl` and `ReadVisibility` values: `SELECT bw_visible(…)` equals `is_visible` for each case), `two_transactions_keep_their_own_visibility` (two `SourceTxn` from one source with different principals return different rows for the same SQL), `interrupt_stops_a_long_query` (cross join of `range(1e9)` interrupted from another thread within 2 s → `Cancelled`), `memory_limit_is_enforced` (a 1 MiB `memory_limit` with a large sort → `Memory` or `Source` error, never a panic), `charge_refusal_stops_reading`, `ducklake_snapshot_is_pinned` (skipped with a message unless `BRAINWIRE_TEST_DUCKLAKE_EXTENSION_DIR` is set: rows inserted after `begin` are invisible to that transaction).
- [ ] **Step 2: Run** `cargo test -p brainwire-virtual --features duckdb --test duck` — expected: FAIL.
- [ ] **Step 3: Implement**; if the pinned crate lacks `vscalar` or `InterruptHandle`, stop and report (do not substitute a SQL-only ACL predicate).
- [ ] **Step 4: Run** the test, then `cargo test --workspace --locked --offline` (default build still has no DuckDB) — expected: PASS.
- [ ] **Step 5: Commit** `feat(virtual): read DuckDB and DuckLake tables with pinned snapshots`.

### Task 8: Source validation and the on-disk catalog

**Files:**
- Create: `crates/virtual/src/catalog.rs` (file I/O non-gated), `crates/virtual/src/check.rs` (`#[cfg(feature = "duckdb")]`)
- Test: `crates/virtual/tests/catalog.rs`, `crates/virtual/tests/check.rs` (`#![cfg(feature = "duckdb")]`)

**Interfaces:**
- Produces:
  - `pub fn definitions_dir(data_dir: &Path) -> PathBuf` → `data_dir/.vgraphs`
  - `pub fn save(data_dir: &Path, name: &str, mapping: &VirtualMapping) -> Result<(), MappingError>` (name must satisfy the stored-graph name rule; refuses an existing file; writes a temp file, `fsync`, then renames; directory and file mode `0700`/`0600` on Unix)
  - `pub fn load_all(data_dir: &Path) -> Result<Vec<(String, VirtualMapping)>, MappingError>`; `pub fn remove(data_dir: &Path, name: &str) -> Result<(), MappingError>`
  - `pub struct SourceReport { pub snapshot: Option<u64>, pub rows: BTreeMap<String, u64>, pub dangling_edges: BTreeMap<String, u64> }`
  - `pub fn check_source(mapping: &VirtualMapping, source: &DuckSource) -> Result<SourceReport, VirtualError>` — tables and columns exist; column types map to `ColumnType` (ACL list columns must be `StringList`; `Other` is refused naming table and column); keys non-null and unique (`count(*) = count(DISTINCT key)`); counts rows per table and dangling edge endpoints (dangling edges are reported, not fatal: they simply never match).

- [ ] **Step 1: Write the failing tests** — `save_then_load_round_trips`, `save_refuses_existing_and_bad_names`, `check_reports_duplicate_keys`, `check_reports_null_keys`, `check_refuses_unsupported_column_type`, `check_counts_dangling_edges`, `check_accepts_composite_keys`.
- [ ] **Step 2: Run** — expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** both test files (the second with `--features duckdb`) — expected: PASS.
- [ ] **Step 5: Commit** `feat(virtual): validate sources and store virtual graph definitions`.

### Task 9: Element ids for detached values

**Files:**
- Modify: `crates/cypher/src/exec.rs` (`NodeOut`, `RelationshipOut`), `crates/cypher/src/exec/graph.rs:108`, `crates/server/src/engine.rs` (`node_to_pack` ~:1241, relationship encoding in `out_to_pack` ~:1253), test constructors at `crates/cypher/src/exec/budget.rs:1379` and `crates/server/src/engine.rs:1639`
- Test: `crates/server/src/engine.rs` (`#[cfg(test)]`)

**Interfaces:**
- Produces: `NodeOut { id, label, props, element_id: Option<String> }`; `RelationshipOut { …, start_element_id: Option<String>, end_element_id: Option<String> }`. When `Some`, Bolt encoding uses these strings; when `None`, the existing `NodeId::element_id()` form. Stored-graph paths set `None`.

- [ ] **Step 1: Write the failing tests** — `detached_node_uses_given_element_id`, `detached_relationship_uses_given_endpoint_ids`, `stored_values_keep_numeric_element_ids`.
- [ ] **Step 2: Run** `cargo test -p brainwire-server detached_` — expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `cargo test --workspace --locked --offline` — expected: PASS.
- [ ] **Step 5: Commit** `feat(cypher): carry explicit element ids on detached values`.

### Task 10: Public query budget for external executors

**Files:**
- Modify: `crates/cypher/src/exec/budget.rs`, `crates/cypher/src/lib.rs` (export)
- Test: `crates/cypher/tests/external_budget.rs`

**Interfaces:**
- Produces: `pub struct ExternalQueryBudget` with `pub fn begin(limits: &ExecutionLimits, pool: &Arc<QueryMemoryPool>, cancellation: Arc<AtomicBool>) -> Result<Self, ExecError>`, `pub fn charge(&mut self, bytes: usize) -> Result<(), ExecError>` (same refusal and error as the internal `Budget::charge`), `pub fn check(&self) -> Result<(), ExecError>` (cancellation and deadline), `pub fn deadline(&self) -> Option<Instant>`. Dropping it releases its pool reservation.

- [ ] **Step 1: Write the failing tests** — `charge_beyond_limit_is_the_memory_error` (same `error_code` as an internal refusal), `cancel_is_reported`, `deadline_is_reported`, `drop_releases_the_pool`.
- [ ] **Step 2: Run** `cargo test -p brainwire-cypher --test external_budget` — expected: FAIL.
- [ ] **Step 3: Implement** as a thin wrapper over the existing `Budget`/`Reservation`.
- [ ] **Step 4: Run** `cargo test -p brainwire-cypher` — expected: PASS.
- [ ] **Step 5: Commit** `feat(cypher): expose a query budget to external executors`.

### Task 11: Virtual executor

**Files:**
- Create: `crates/virtual/src/graph.rs` (`#[cfg(feature = "duckdb")]`)
- Modify: `crates/virtual/src/lib.rs`
- Test: `crates/virtual/tests/graph.rs` (`#![cfg(feature = "duckdb")]`)

**Interfaces:**
- Consumes: Tasks 1–10.
- Produces:
  - `pub struct VirtualGraph` — `pub fn open(name: &str, mapping: VirtualMapping, options: &DuckOptions) -> Result<Self, VirtualError>`; `pub fn name(&self) -> &str`; `pub fn begin(&self, visibility: Option<&ReadVisibility>) -> Result<VirtualTxn, VirtualError>`
  - `pub struct VirtualTxn` — `pub fn run(&mut self, query: &str, params: &BTreeMap<String, Value>, budget: &mut ExternalQueryBudget) -> Result<QueryOutput, VirtualError>`; `pub fn interrupt_handle(&self) -> Arc<duckdb::InterruptHandle>`
- Behavior: a leading `EXPLAIN` (case-insensitive) returns one row with fields `tier`, `source`, `snapshot`, `sql` (`"pushdown"`, the source kind, the pinned snapshot or null, the rendered SQL) without executing; parse errors map to `Semantic`/syntax with the parser message; write clauses → `ReadOnly`; translation errors → `Unsupported`/`Semantic`; a source error caused by a missing table or column names graph, table and column; result rows become `Out` values from `OutputColumn` (nodes: virtual `NodeId` with partition `1023`, the label's index as type, a per-RUN interned sequence; props include `entity_id`; `element_id = "v:<Label>:<entity_id>"`; relationships: per-RUN interned id, `element_id = "v:<TYPE>:<edge entity_id>"`, endpoint element ids); every returned node whose ACL columns were fetched is re-checked with `is_visible` and a failure is `AclRecheck` (the whole RUN fails); `budget.check()` runs before the query and the interrupt fires on cancellation or deadline.

- [ ] **Step 1: Write the failing tests** (temp DuckDB file with the design example plus repeated `(customer, sku)` pairs, NULL properties, Unicode and composite keys) — `returns_nodes_with_stable_element_ids`, `repeated_pairs_are_distinct_relationships`, `governed_reader_sees_only_visible_rows` (allow/deny/connector cases; counts match), `explain_returns_sql_without_running`, `writes_are_read_only`, `unsupported_construct_is_named`, `dropped_column_is_reported_by_name`, `mismatched_param_type_follows_cypher` (`WHERE c.customer_id = '1'` returns no rows, no error), `oversized_result_is_the_memory_error`, `timeout_interrupts_the_source`, `entity_id_anchor_round_trips_unicode_and_composite_keys`.
- [ ] **Step 2: Run** `cargo test -p brainwire-virtual --features duckdb --test graph` — expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `cargo test -p brainwire-virtual --features duckdb` — expected: PASS.
- [ ] **Step 5: Commit** `feat(virtual): execute translated queries against DuckDB`.

### Task 12: Server integration and CLI

**Files:**
- Modify: `crates/server/Cargo.toml` (dep `brainwire-virtual`; `[features] virtual-duckdb = ["brainwire-virtual/duckdb"]`), `crates/server/src/config.rs` (keys `virtual_duckdb_memory_mib` default `256`, `virtual_duckdb_threads` default `2`, `virtual_duckdb_extension_dir` default unset — field, `Default`, `KEYS`, `FileServerSection`, `apply_file`, `apply_env`, `validate` (> 0), `default_file`, `describe`), `crates/server/src/databases.rs` (`virtuals: BTreeMap<String, Arc<VirtualGraph>>`, `pub fn virtual_graph(&self, name: &str) -> Option<Arc<VirtualGraph>>`, loaded in `open` from `load_all`; a name equal to a stored graph is a startup error; a graph whose source fails to open is skipped with a logged error and listed as failed by `vgraph status`; without the feature, a non-empty `.vgraphs` logs one warning and nothing loads), `crates/server/src/engine.rs` (Begin arm before `databases.get` ~:461: resolve `virtual_graph(name)`, reuse `graph_access` and `transaction_visibility`, run a `virtual_transaction` loop answering Run/Pull/Commit/Rollback with `output_to_bolt`, honoring the transaction deadline and setting the cancellation flag that drives `interrupt_handle`), `crates/server/src/main.rs` and `crates/server/src/admin.rs` (`Commands::Vgraph { VgraphCommands::{Create { name, mapping: PathBuf, ddl: Option<PathBuf>, config }, Status { name: Option<String>, json: bool, config }, Drop { name, config }} }`; handlers never call `open_registry`)
- Test: `crates/server/tests/virtual_graph.rs` (`#![cfg(feature = "virtual-duckdb")]`)

**Interfaces:**
- Consumes: Tasks 7, 8, 11.
- Produces: `brainwire vgraph create <name> --mapping m.json [--ddl g.sql]` (with `--ddl`, `--mapping` is the companion; validates with `check_source` and prints the `SourceReport`), `vgraph status [name] [--json]`, `vgraph drop <name>`; Bolt sessions selecting a virtual graph by name.

- [ ] **Step 1: Write the failing tests** (spawned `brainwire` binary as in `crates/server/tests/connected_graph.rs`, temp DuckDB source) — `create_status_drop_round_trip`, `create_refuses_invalid_mapping_and_name_clash`, `bolt_reads_virtual_nodes`, `bolt_write_is_not_supported`, `two_principals_in_parallel_see_their_own_rows` (two delegated `brainwire_visibility` policies, interleaved transactions), `bolt_timeout_interrupts`, `missing_source_does_not_block_other_graphs`, `stored_graphs_unchanged` (the default graph still answers and `db list` does not show `.vgraphs`).
- [ ] **Step 2: Run** `cargo test -p brainwire-server --features virtual-duckdb --test virtual_graph` — expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** the test, then the default `cargo test --workspace --locked --offline` and both clippy variants — expected: PASS.
- [ ] **Step 5: Commit** `feat(server): serve read-only virtual graphs over Bolt`.

### Task 13: Differential oracle harness

**Files:**
- Create: `crates/server/tests/virtual_differential.py`, `crates/server/tests/test_virtual_differential.py` (unit tests of its normaliser and loader)

**Interfaces:**
- Consumes: the `brainwire` binary built with `virtual-duckdb`; the Python client `brainwire.connect`; `norm` semantics of `crates/server/tests/differential.py:145` (nodes by label and `entity_id`, relationships by type and properties, floats to 6 decimals, multiset unless ordered).
- Produces: `python3 crates/server/tests/virtual_differential.py --binary <path>` exit 0 on equality. It builds a synthetic DuckDB file (customers, products, order lines with repeated pairs, NULLs, Unicode and composite keys, ACL lists), starts a server, creates the virtual graph, loads a stored oracle graph from the same tables through the client (nodes with the canonical `entity_id`; each edge row as a keyed relationship using an ontology with `merge_key_fields: ["edge_key"]` and the edge key as a property; ACLs through `db.setNodeAcls`; dangling edges skipped), then runs the corpus on both graphs under three readers (unrestricted, restricted delegated policy, a policy seeing nothing). Corpus: every query of `differential.py` `QUERIES` inside the V1 scope, rewritten to the synthetic labels, plus virtual-specific cases (repeated pairs, NULL ordering, `sum`/`collect` of no rows, `OPTIONAL MATCH` with an invisible target, type-mismatched params). Every out-of-scope query must return `Neo.ClientError.Statement.NotSupported` on the virtual graph.

- [ ] **Step 1: Write the failing unit tests** — `normaliser_matches_differential_py`, `loader_keys_edges_by_edge_key`.
- [ ] **Step 2: Run** `python3 -m unittest crates/server/tests/test_virtual_differential.py` — expected: FAIL.
- [ ] **Step 3: Implement** the harness.
- [ ] **Step 4: Run** the unit tests, then `cargo build -p brainwire-server --features virtual-duckdb --bins` and the harness — expected: PASS, with the per-reader query counts printed.
- [ ] **Step 5: Commit** `test(virtual): compare virtual and stored graphs on one corpus`.

### Task 14: CI job

**Files:**
- Modify: `.github/workflows/ci.yml`

**Interfaces:**
- Produces: a separate `virtual` job (the `verify` job is unchanged): `cargo fetch --locked`, `cargo test -p brainwire-virtual --features duckdb --locked`, `cargo test -p brainwire-server --features virtual-duckdb --locked --test virtual_graph`, clippy for both features with `-D warnings`, the DuckLake test with `BRAINWIRE_TEST_DUCKLAKE_EXTENSION_DIR` pointing at the extension CI already installs, and the differential harness.

- [ ] **Step 1: Add the job**; reuse the existing Python and DuckLake setup steps.
- [ ] **Step 2: Validate** the YAML locally (`python3 -c "import yaml,sys;yaml.safe_load(open('.github/workflows/ci.yml'))"`) and run the job's commands locally in order — expected: PASS.
- [ ] **Step 3: Commit** `ci: test virtual graphs in a separate job`.

### Task 15: Documentation and roadmap evidence

**Files:**
- Create: `docs/virtual-graphs.md`
- Modify: `README.md` (`## Bring your data` row "Virtual graph (DuckDB, DuckLake)"; `## Current limits` bullet on V1 scope and the build feature), `docs/README.md` (import/update table row), `CHANGELOG.md` (`## Unreleased`), `ROADMAP-v2.md` (#45 → **Partial**, evidence links to the guide, tests and harness), `docs/design/2026-12-02-virtual-graphs.md` (status line: V1 implemented, unreleased)
- Test: `python3 scripts/check_docs_links.py`, `python3 scripts/build_docs_site.py` (or the site check it documents)

**Interfaces:**
- Guide structure (model: `docs/duckdb-sync.md`): title; scope and caveats (read-only, pushdown only, build feature `virtual-duckdb`, restart after `vgraph create`, results materialised per RUN, no runtime extension download); `## 1. Build with virtual graphs`; `## 2. Describe the graph` (JSON and DDL + companion); `## 3. Create and check`; `## 4. Query over Bolt`; `## 5. Read the SQL with EXPLAIN`; `## 6. Permissions`; `## 7. Supported Cypher` (supported/refused table matching the Global Constraints); `## 8. Limits`. Synthetic example only.

- [ ] **Step 1: Write the guide and the edits.**
- [ ] **Step 2: Run** the docs link check and site build — expected: PASS with the new page listed.
- [ ] **Step 3: Commit** `docs: document virtual graphs`.

---

Final gate before reporting: the default workspace test/clippy/fmt trio, both feature test runs and clippy variants, the differential harness, and the docs checks, all from a clean build of the branch head; no test server left running.
