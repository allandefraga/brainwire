# Paged results for virtual graphs Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A virtual-graph RUN returns its first page and streams the rest on PULL, so a result of any size uses the memory of one page, as on a stored graph.

**Architecture:** The Bolt session and the engine worker already support lazy results (`Run` replies with a deferred count `LAZY_OPEN`, `Pull(n, discard)` returns the next rows). The virtual serve loop (`crates/server/src/virtual_engine.rs`) materialises every result today. A producer thread per RUN takes the virtual transaction, streams DuckDB rows with `SourceTxn::for_each`, converts them with the existing `convert_row` (ACL recheck included) and sends pages through a bounded channel; the serve loop answers PULL from that channel and gets the transaction back when the result ends or is discarded.

**Tech Stack:** Rust, DuckDB 1.5.5 (`duckdb` crate), Bolt engine in `crates/server/src/engine.rs`.

**Spec:** [`docs/design/2026-12-02-virtual-graphs.md`](../../design/2026-12-02-virtual-graphs.md) (results must behave like a stored graph's; the query budget applies) and [`docs/design/memory-error-contract.md`](../../design/memory-error-contract.md).

## Global Constraints

- Results identical to today's (rows, order, fields, errors): only delivery changes.
- One source snapshot per Bolt transaction: every page of a result, and every later RUN of the transaction, reads the same pinned snapshot.
- Memory: each page is charged to the query pool when produced and released when the session has written it (`OutputMemory`), never the whole result at once. At most two pages in flight (one queued, one being written).
- Interruption: a deadline, a DISCARD, a new command while producing (reset, commit, abort, a new RUN in the same transaction) or a dropped session stops DuckDB through the existing interrupt handle and returns the transaction to the serve loop; no thread outlives the transaction.
- EXPLAIN and discovery procedures keep returning complete results (they are small).
- Default build unchanged; English; organization-agnostic; commits as `Allan <hi.allanfraga@gmail.com>`; no push.

## Review Focus

1. A client that reads one page and then commits: the producer stops, DuckDB is interrupted, the commit succeeds, no thread is left. Test `commit_after_one_page_stops_the_producer`.
2. A result larger than the query pool is no longer refused when read page by page (it was before). Test `a_result_larger_than_the_pool_streams_in_pages`.
3. A page that would exceed the per-query limit by itself is refused with the stored graph's memory error, and the transaction can still roll back. Test `an_oversized_page_is_the_memory_error`.
4. A deadline that passes between pulls ends the transaction with the timeout error. Test `a_deadline_between_pulls_is_a_timeout`.
5. Two RUNs in one transaction where the first is not fully pulled: the first result is discarded as on a stored graph (match the stored engine's behaviour; read `engine.rs` Run handling of an open lazy result) and the second sees the same snapshot. Test `a_second_run_discards_the_first_and_sees_the_same_snapshot`.

---

### Task 1: A streaming run in the virtual crate

**Files:**
- Modify: `crates/virtual/src/graph.rs` (new `VirtualTxn::start`), `crates/virtual/src/duck.rs` only if `for_each` needs a stop signal
- Test: `crates/virtual/tests/graph.rs`

**Interfaces:**
- Produces:
  - `pub struct Page { pub rows: Vec<Vec<Out>>, pub bytes: usize }`
  - `pub struct Streaming { … }` with `pub fn fields(&self) -> &[String]`, `pub fn next(&mut self) -> Result<Option<Page>, VirtualError>` (blocks for the next page; `None` at the end), `pub fn stop(self) -> VirtualTxn` (interrupts DuckDB if still running, joins the producer and returns the transaction), `pub fn finish(self) -> Result<VirtualTxn, VirtualError>` (after `None`).
  - `impl VirtualTxn { pub fn start(self, query: &str, params: &BTreeMap<String, Value>, budget: ExternalQueryBudget, page_rows: usize) -> Result<Streaming, (VirtualTxn, VirtualError)> }` — EXPLAIN, discovery and write refusals keep the current complete path (the returned `Streaming` then yields one page).
- [ ] Step 1: failing tests — pages concatenate to exactly `run()`'s rows for a scan, an ORDER BY + LIMIT, an OPTIONAL MATCH and a governed read with a restricted reader; `stop()` after the first page returns a usable transaction (a following `run` works and sees the same snapshot); a budget smaller than the whole result but larger than one page succeeds.
- [ ] Step 2: implement (producer thread owns the `VirtualTxn`; bounded `sync_channel(1)`; `convert_row` per row with one `Interner` per result; each page charged with `budget.charge(page.bytes)` before it is sent).
- [ ] Step 3: `cargo test -p brainwire-virtual --features duckdb` green; fmt; clippy.
- [ ] Step 4: commit `feat(virtual): stream a run in pages`.

### Task 2: Lazy results in the virtual serve loop

**Files:**
- Modify: `crates/server/src/virtual_engine.rs`
- Test: unit tests in `virtual_engine.rs` (wait for the worker to release the stores before returning, see `settle`), `crates/server/tests/virtual_graph.rs`

**Interfaces:**
- Consumes: Task 1's `VirtualTxn::start`, `Streaming::{next, stop, finish, fields}`.
- Produces: `Command::Run` replies with the first page and `LAZY_OPEN` while more may follow; `Command::Pull(n, discard)` returns up to `n` rows (buffering a page's remainder), `0` left at the end; DISCARD stops the producer. Page size: the session's `PULL_PAGE` (1000).
- [ ] Step 1: failing tests — the five Review Focus tests, plus a Bolt test in `virtual_graph.rs` reading 50,000 nodes with a query pool too small for the whole result.
- [ ] Step 2: implement; reuse `run_watched`'s interrupt/deadline logic for both the first page and each pull.
- [ ] Step 3: `cargo test -p brainwire-server --features virtual-duckdb` green; the differential harness (both oracle modes) 0 failures; fmt; clippy.
- [ ] Step 4: commit `feat(server): page virtual-graph results`.

### Task 3: Docs and the 1M-node measurement

**Files:** `docs/virtual-graphs.md` (limits and numbers: the "1M whole nodes is refused" statement goes), CHANGELOG, ROADMAP #45 evidence.
- [ ] Step 1: release build; on the 1M-row per-element tables (outside the repo), time `MATCH (n:Label) RETURN n` read to the end through the Python driver and record peak RSS; rerun the application adapter suite that had 203/205 (`read_nodes` of 1M nodes should now pass).
- [ ] Step 2: update the docs with the numbers, whatever they are.
- [ ] Step 3: commit `docs(virtual): paged results and measurements`.
