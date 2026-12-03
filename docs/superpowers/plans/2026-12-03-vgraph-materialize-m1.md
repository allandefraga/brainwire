# Materialize a virtual graph (M1) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `brainwire vgraph materialize <virtual> --into <stored>` loads a virtual graph's tables into a stored graph once, then on every later run writes only the keys whose content changed.

**Architecture:** The virtual crate builds, per mapped table, one DuckDB query that returns each row's canonical identity, a content hash and (on demand) its properties and ACL, using the same conversions the translator uses. The server's offline `materialize` command compares the hashes with the ones kept from the last run in a side DuckDB file, fetches full rows only for changed keys, and writes them straight into the RocksDB store in batched transactions (`merge_node`, `set_node_acl`, `merge_keyed_edge`, `detach_delete`). The hash file is rewritten only after the graph writes commit, so a crash replays idempotent writes.

**Tech Stack:** Rust, DuckDB 1.5.5 (`duckdb` crate, feature `virtual-duckdb`), RocksDB store (`brainwire-store`), Python harness (`crates/server/tests/virtual_differential.py`).

**Spec:** [`docs/design/2026-12-03-materialized-virtual-graphs.md`](../../design/2026-12-03-materialized-virtual-graphs.md) (approved by the owner on 2026-12-03: "evolua tudo"). M1 only; M2 (in-server refresh) and M3 (warehouse sources) are out of scope.

## Global Constraints

- Default build unchanged: everything is behind the server feature `virtual-duckdb`.
- Offline command: it opens the target store with exclusive access, like `brainwire db` commands; the server must be stopped. It refuses a target that is a virtual graph name.
- Identity equals the virtual graph's: node `entity_id` = `mapping::entity_id` of the key (one key: its text; several: compact JSON array), relationship property `edge_key` = `mapping::entity_id` of the edge key; the edge type's merge key field is `edge_key`.
- Properties equal the virtual graph's: the declared properties plus every key column under its own name (except a key named `entity_id`), values converted as the translator converts them (dates and timestamps as ISO text). A NULL source value removes the property.
- ACL (governed mappings only): `NodeAcl { allow, deny, connector_ids, source_table, sources }` from the mapped columns; a NULL `allow` means no ACL is stamped (the node stays invisible to restricted readers, as on the virtual graph); missing optional columns are empty.
- Change detection: content hash per key, for every source kind (DuckDB file, directory, DuckLake). No change feed in M1.
- An edge whose source or target key is not a current row of its node table is not written, is counted as `dangling`, and is deleted from the graph if a previous run wrote it.
- Side state: `<data_dir>/.vgraphs/materialized/<virtual>@<target>.duckdb`, private (0700 dir, 0600 file); rewritten after the graph writes of a run commit. `--full` ignores it (rewrites every row and deletes graph nodes of mapped labels whose keys are not in the source).
- Batches: `--batch-size` rows per store transaction, default 2000, 1..=100000.
- Output: one JSON report on stdout: per table `{upserted, deleted, unchanged, dangling}`, plus `seconds`.
- Commits as `Allan <hi.allanfraga@gmail.com>`, English, organization-agnostic, synthetic test data, explicit staging, no push.

## Review Focus

1. A run that crashes after some batches committed and before the side file is rewritten: the next run must converge to the source (re-applied upserts are no-ops, deletes of absent keys are no-ops). Task 2 test `a_run_interrupted_before_the_state_file_converges_on_the_next_run`.
2. A node deleted in the source whose edges stay in the edge table: the edge run must not fail; edges count as dangling. Task 2 test `edges_of_a_deleted_node_are_dangling_not_fatal`.
3. An edge whose endpoint changed (same `edge_key`, new target): the old relationship disappears and the new one exists. Task 2 test `a_moved_edge_is_deleted_and_recreated`.
4. A property set to NULL in the source disappears from the stored node (not left stale). Task 2 test `a_property_set_to_null_is_removed`.
5. A second run with no source change writes nothing and reports every row unchanged. Task 2 test `a_run_without_changes_writes_nothing`.

---

### Task 1: Export queries and ontology in the virtual crate

**Files:**
- Create: `crates/virtual/src/export.rs` (register in `crates/virtual/src/lib.rs`, behind `#[cfg(feature = "duckdb")]` like `duck`/`graph`)
- Test: `crates/virtual/tests/export.rs`

**Interfaces:**
- Consumes: `VirtualMapping`, `VertexTable`, `EdgeTable` (`mapping.rs`), `mapping::entity_id`, `DuckSource`/`SourceTxn::query` (`duck.rs`), the translator's conversion of temporal columns (`bw_iso`) and of the canonical id (`translate.rs::entity_id_sql` — make it `pub(crate)` or move it to a shared place; do not duplicate the rule).
- Produces:
  - `pub fn ontology(mapping: &VirtualMapping, types: &PropertyTypes) -> GraphMapping` — labels with their exposed properties and `property_types`; relationship types with `edge_key` plus their exposed properties, `merge_key_fields: ["edge_key"]`; same shape as the harness's `oracle_ontology`.
  - `pub struct KeyRow { pub key: String, pub hash: u64, pub source: Option<String>, pub target: Option<String> }` (source/target only for edges).
  - `pub fn keys(txn: &mut SourceTxn, mapping: &VirtualMapping, table: Table<'_>) -> Result<Vec<KeyRow>, VirtualError>` — one row per source row with a non-NULL key; the hash covers every exported property, the ACL columns and, for edges, both endpoint keys.
  - `pub enum Table<'a> { Vertex(&'a VertexTable), Edge(&'a EdgeTable) }`
  - `pub struct FullRow { pub key: String, pub props: BTreeMap<String, Value>, pub acl: Option<NodeAcl>, pub source: Option<String>, pub target: Option<String> }`
  - `pub fn rows(txn: &mut SourceTxn, mapping: &VirtualMapping, table: Table<'_>, keys: &[String]) -> Result<Vec<FullRow>, VirtualError>` — full rows for the given keys only (load them into a TEMP table in the source transaction and join on the canonical id expression).

- [ ] **Step 1: Write the failing tests** in `crates/virtual/tests/export.rs` on a DuckDB fixture with a composite-key vertex table, a DATE and a TIMESTAMPTZ column, a list ACL column and an edge table:
  - `keys_use_the_virtual_graph_identity`: the `key` of a composite-key row equals the `entity_id` the virtual graph returns for it (`MATCH (n:Store) RETURN n.entity_id`), and of a one-column string key equals the value.
  - `hash_changes_only_when_content_changes`: after `UPDATE` of a mapped property the hash of that key changes and the others do not; after `UPDATE` of an unmapped column nothing changes.
  - `rows_convert_like_the_virtual_graph`: `rows()` of one key gives the same property map as `MATCH (n:L {entity_id:$k}) RETURN n` on the virtual graph (dates as ISO text, NULL properties absent).
  - `rows_carry_acl_and_endpoints`: governed vertex rows carry `NodeAcl` from the columns, a NULL `allow` gives `acl: None`; edge rows carry `source`/`target` keys.
  - `ontology_matches_the_oracle_shape`: `ontology()` declares `edge_key` and `merge_key_fields == ["edge_key"]` for each type and exposes key columns as properties.
- [ ] **Step 2: Run them and see them fail** — `cargo test -p brainwire-virtual --features duckdb --test export` (compile error: module missing).
- [ ] **Step 3: Implement `export.rs`.** Build SQL with the `sql.rs` renderer and quoted identifiers from the mapping only; values only as binds. Hash with DuckDB `hash(...)` over the converted expressions (cast to `UBIGINT`).
- [ ] **Step 4: Run the tests and the crate suite** — `cargo test -p brainwire-virtual --features duckdb`: all pass.
- [ ] **Step 5: Commit** — `feat(virtual): export queries and ontology for materialization`.

### Task 2: The materialize engine in the server

**Files:**
- Create: `crates/server/src/materialize.rs` (`#[cfg(feature = "virtual-duckdb")]`, declared in `main.rs` next to `virtual_engine`)
- Test: unit tests inside `crates/server/src/materialize.rs` (the server is a binary crate; the CLI-level tests come in Task 3). Open the target store with the same helper `admin.rs` uses for exclusive `db` commands.

**Interfaces:**
- Consumes: Task 1's `export::{ontology, keys, rows, Table, KeyRow, FullRow}`; store `graph::{merge_node, set_node_acl, merge_keyed_edge, find_typed_entity_id, detach_delete}`; `brainwire_cypher` in-process execution for edge deletes (`MATCH (a:A {entity_id:$s})-[r:T {edge_key:$k}]->(b:B {entity_id:$t}) DELETE r`); `Databases`/`databases::duck_options` for opening the source; `catalog::load_all` for the mapping.
- Produces:
  - `pub struct MaterializeOptions { pub full: bool, pub batch_size: usize }`
  - `pub struct TableReport { pub upserted: u64, pub deleted: u64, pub unchanged: u64, pub dangling: u64 }`
  - `pub struct Report { pub tables: BTreeMap<String, TableReport>, pub seconds: f64 }` (serde `Serialize`)
  - `pub fn materialize(config: &Config, virtual_name: &str, target: &str, options: &MaterializeOptions) -> Result<Report, String>`

- [ ] **Step 1: Write the failing unit tests** in `materialize.rs` (temp data dir, DuckDB fixture of two labels and one edge type, governed):
  - `a_first_run_loads_every_row`: counts per label/type equal the source; a node's properties and ACL equal the source row.
  - `a_run_without_changes_writes_nothing`: second run reports `upserted == deleted == 0` and `unchanged ==` row count for every table.
  - `a_property_set_to_null_is_removed`.
  - `a_moved_edge_is_deleted_and_recreated`.
  - `edges_of_a_deleted_node_are_dangling_not_fatal`: delete a node row, keep its edge rows; the run succeeds, the node and its edges are gone, `dangling` counts those edge rows.
  - `a_run_interrupted_before_the_state_file_converges_on_the_next_run`: run, change the source, run with a test hook that stops after the first committed batch without writing the state file, run again: graph equals source.
  - `full_deletes_keys_missing_from_the_source`: add a stray node of a mapped label directly to the store; `--full` removes it.
- [ ] **Step 2: Run them and see them fail.**
- [ ] **Step 3: Implement.** Order per run: (1) open source, one pinned source transaction for the whole run; (2) for each vertex table: `keys`, diff against the state (new/changed/deleted), `rows` for new+changed in chunks of `batch_size`, write each chunk in one store transaction (`merge_node` with NULLs for absent properties, then `set_node_acl` when governed and `acl` is `Some`; remove a stale ACL when it became `None`); (3) for each edge table: `keys`, drop rows whose endpoint key is not among the current keys of the endpoint label (dangling), diff, delete removed or moved edges (old endpoints come from the state), then upsert new/changed with `merge_keyed_edge` (`either_direction: false`); (4) delete removed nodes with `detach_delete`; (5) write the new state file (`CREATE OR REPLACE TABLE` per mapped table: `key, hash, source, target`) through a temp file renamed into place. Create the target graph with `export::ontology` when it does not exist; when it exists, require every mapped label/type and the `edge_key` merge key, else fail with a clear message.
- [ ] **Step 4: Run** `cargo test -p brainwire-server --features virtual-duckdb --bin brainwire materialize`: all pass.
- [ ] **Step 5: Commit** — `feat(server): materialize a virtual graph into a stored graph`.

### Task 3: CLI, integration test and docs

**Files:**
- Modify: `crates/server/src/main.rs` (`VgraphCommands::Materialize { name, into, full, batch_size, config }`), `crates/server/src/admin.rs` (dispatch; built without the feature: the same "built without virtual graph support" error as the other `vgraph` commands)
- Test: `crates/server/tests/virtual_graph.rs` (new tests)
- Modify: `docs/virtual-graphs.md` (new section "Materialize into a stored graph"), `CHANGELOG.md` (Unreleased), `ROADMAP-v2.md` (#47 → Partial with evidence), `docs/design/2026-12-03-materialized-virtual-graphs.md` (status: approved; M1 implemented)

**Interfaces:**
- Consumes: Task 2's `materialize`, `MaterializeOptions`, `Report`.
- Produces: `brainwire vgraph materialize <NAME> --into <GRAPH> [--full] [--batch-size N] [--config FILE]`, printing the `Report` as JSON.

- [ ] **Step 1: Failing tests** in `virtual_graph.rs`: `materialize_cli_loads_then_applies_changes` (create virtual graph, materialize, serve, Bolt read of the stored graph equals the virtual graph for `MATCH (c:Customer) RETURN c.entity_id, c.name ORDER BY c.entity_id`; change the source, materialize again, report shows the changes, reads match again) and `materialize_refuses_a_virtual_target_name`.
- [ ] **Step 2: Run, see them fail.**
- [ ] **Step 3: Implement the subcommand and docs.** Docs: a mermaid diagram of the run, the command, the report, the state file, the guarantees and limits (offline, exclusive target ownership, content hashes read the whole key set each run).
- [ ] **Step 4: Run** `cargo test -p brainwire-server --features virtual-duckdb --test virtual_graph`, `cargo fmt --all --check`, `cargo clippy -p brainwire-server -p brainwire-virtual --features brainwire-server/virtual-duckdb,brainwire-virtual/duckdb --all-targets -- -D warnings`, `python3 scripts/check_docs_links.py`.
- [ ] **Step 5: Commit** — `feat(cli): brainwire vgraph materialize`.

### Task 4: The oracle on a materialized graph

**Files:**
- Modify: `crates/server/tests/virtual_differential.py`, `crates/server/tests/test_virtual_differential.py`, `.github/workflows/ci.yml` (job `virtual`: one more harness run)

**Interfaces:**
- Consumes: the CLI from Task 3.
- Produces: `virtual_differential.py --oracle materialize`: instead of `load_oracle` over Bolt, the stored graphs are built by `brainwire vgraph materialize` from the same virtual mappings (before the server starts); then a change cycle (update, delete with dangling edges, insert, endpoint move) is applied to the source files, the server is stopped, `materialize` runs again, the server restarts and the whole corpus is compared again.

- [ ] **Step 1:** Unit test in `test_virtual_differential.py` for the new argument handling.
- [ ] **Step 2:** Implement; both comparisons must report 0 failures and clean canaries on all fixtures (governed and ungoverned, three readers). The Bolt loader stays the default oracle.
- [ ] **Step 3:** CI: add the `--oracle materialize` run after the existing harness run.
- [ ] **Step 4:** Run both harness modes locally; paste the summaries in the task report.
- [ ] **Step 5: Commit** — `test(virtual): prove a materialized graph equals its virtual graph`.

### Task 5: Measure on 1M-row per-element tables

**Files:**
- Modify: `docs/virtual-graphs.md` (numbers), `docs/design/2026-12-03-materialized-virtual-graphs.md` (M1 measurement next to M0)

- [ ] **Step 1:** Release build; on a directory of 8 per-element tables of 1,000,000 rows (kept outside the repo), time: first run, a run after changing 10% / deleting 1% / inserting 1% of one node table and moving 2% of one edge table, and a run without changes; record peak RSS.
- [ ] **Step 2:** Compare with M0 (125 s first load, 3.9 s incremental, 0.6–0.9 s per table without changes) and write both tables in the docs. State the machine and that it is one local run.
- [ ] **Step 3: Commit** — `docs(virtual): measure materialize at 1M rows per table`.

### Task 6: Make materialize faster than the Python sync at 1M rows

**Why:** the first measurement (8 tables x 1,000,000 rows, release build) was slower than the Python DuckLake sync it replaces and ran out of the default 1 GiB source memory: first load 307 s (M0 125 s), no-change run 17.9 s (M0 ~6 s), incremental 25.8 s (M0 5.5 s), peak RSS 4.5 GB (it succeeded only with 12 GiB of source memory). Causes: `rows()` joins a TEMP key table against the whole source table once per chunk (hundreds of full scans per table on a first load), and every key and hash of every table is held in Rust next to the previous state.

**Files:**
- Modify: `crates/server/src/materialize.rs`, `crates/virtual/src/export.rs` (and its tests), `docs/virtual-graphs.md`, the design doc's M1 measurement

**Interfaces:**
- Keep `materialize(config, virtual_name, target, &MaterializeOptions) -> Result<Report, String>`, the CLI, the report, the marker/refusal semantics and every existing test.
- The diff runs inside DuckDB: the state becomes one Parquet file per mapped table (`key, hash, source, target`) under the same private state directory; each run first writes the current `key, hash, source, target` of a table to a temporary Parquet file with `COPY (…) TO`, then computes new/changed keys, deleted keys (with their old endpoints) and dangling edges with joins between the current and previous Parquet files (node key sets for dangling detection come from the node tables' current Parquet files). Only changed and deleted keys reach Rust. The temporary files are renamed into place after the graph writes commit, under the same in-progress marker rule.
- Full rows: a first load (no previous state) or a table where most keys changed streams the whole table once; otherwise all changed keys go into one TEMP table and the joined rows are read in one streaming query, consumed `batch_size` rows at a time. No per-chunk full scans.

- [ ] **Step 1:** Keep all existing tests green; add a test that a table with 50,000 rows materializes with `memory_limit_mib: 64` and that a run without changes reads no full rows (count calls or rows).
- [ ] **Step 2:** Implement.
- [ ] **Step 3:** Measure on the 1M-row per-element tables (outside the repo) with the default settings: targets first load < 125 s, no-change < 5 s for all 8 tables, incremental (10% / 1% / 1% / 2% cycle) < 10 s, peak RSS < 2 GB. Record the numbers in `docs/virtual-graphs.md` and the design doc next to M0, whatever they are.
- [ ] **Step 4: Commit** — `perf(server): diff materialize state inside DuckDB`.
