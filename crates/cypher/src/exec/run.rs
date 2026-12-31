//! Execute a plan. Each query part runs as segments of streaming operators
//! (MATCH, UNWIND, read procedures, non-blocking WITH) separated by blocking
//! operators: aggregating/sorting/limited projections and writes, which see
//! every row of their segment before the next segment starts. LIMIT without
//! ORDER BY stops the underlying scans as soon as enough rows exist.
use super::eval::{eval, predicate};
use super::onward::Following;
use super::plan::*;
use super::spill;
use super::val::{Key, Val};
use super::*;
use brainwire_core::{ids::TypeId, schema::RelationshipIndexState};
use brainwire_store::graph::{self as store, EdgeRef};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

mod pieces;
mod topk;

pub(super) type Row = Vec<Val>;

pub(super) enum Flow {
    Stop,
    Error(ExecError),
}
impl From<ExecError> for Flow {
    fn from(value: ExecError) -> Self {
        Self::Error(value)
    }
}
impl From<GraphError> for Flow {
    fn from(value: GraphError) -> Self {
        Self::Error(value.into())
    }
}
impl From<StoreError> for Flow {
    fn from(value: StoreError) -> Self {
        Self::Error(value.into())
    }
}
pub(super) type Emit<'e> = dyn FnMut(Row) -> Result<(), Flow> + 'e;
type NodeCandidate<'a> = dyn FnMut(NodeId, Option<&[u8]>) -> Result<(), Flow> + 'a;
type Walk<'a> = &'a mut dyn FnMut(&mut NodeCandidate<'_>) -> Result<(), Flow>;

pub(super) fn finish(result: Result<(), Flow>) -> Result<(), ExecError> {
    match result {
        Ok(()) | Err(Flow::Stop) => Ok(()),
        Err(Flow::Error(error)) => Err(error),
    }
}

/// Shared, immutable execution settings; a `Context` is rebuilt around them
/// whenever the transaction is borrowed immutably between writes.
pub(super) struct Env<'a> {
    /// What the query was planned with: read it through [`Env::catalog`].
    pub planned: &'a Catalog,
    /// The catalog now, when indexes changed under the batches of `CALL { } IN TRANSACTIONS`.
    pub newer: std::cell::OnceCell<Catalog>,
    pub params: &'a BTreeMap<String, Value>,
    pub budget: &'a Budget<'a>,
    pub visibility: Option<&'a Arc<ReadVisibility>>,
    pub checkpoint_dir: Option<&'a std::path::Path>,
    pub vars: &'a Vars,
    pub cache: NodeCache,
    pub param_vals: &'a BTreeMap<String, Val>,
    pub in_sets: super::eval::InSets,
    pub hybrid: Option<&'a super::hybrid::Run>,
}

impl<'a> Env<'a> {
    pub(super) fn catalog(&self) -> &Catalog {
        self.newer.get().unwrap_or(self.planned)
    }

    pub(super) fn ctx<'t, 'db>(&'t self, txn: &'t Txn<'db>) -> Context<'t, 'db> {
        Context {
            txn,
            catalog: self.catalog(),
            params: self.params,
            budget: self.budget,
            visibility: self.visibility,
            checkpoint_dir: self.checkpoint_dir,
            vars: self.vars,
            cache: Some(&self.cache),
            param_vals: Some(self.param_vals),
            in_sets: Some(&self.in_sets),
            partition: None,
            hybrid: self.hybrid,
        }
    }
}

pub(super) fn execute(
    txn: &mut Txn<'_>,
    env: &Env<'_>,
    plan: &Plan,
) -> Result<(QueryOutput, bool), ExecError> {
    let (fields, rows, wrote) = execute_rows(txn, env, plan)?;
    let output = output_rows(&env.ctx(txn), env.budget, fields, rows)?;
    Ok((output, wrote))
}

/// Run every part and keep the projected rows, entities as handles (`NodeId`,
/// `Relationship`): what `execute` holds before it reads any node's properties.
pub(super) fn execute_rows(
    txn: &mut Txn<'_>,
    env: &Env<'_>,
    plan: &Plan,
) -> Result<(Vec<String>, Vec<Row>, bool), ExecError> {
    let mut wrote = false;
    let mut rows: Vec<Row> = vec![];
    let mut seen: Option<HashSet<Key>> = None;
    for (index, part) in plan.parts.iter().enumerate() {
        let distinct = index > 0 && !plan.union_all[index - 1];
        if distinct && seen.is_none() {
            // A plain UNION deduplicates everything, including the first branch.
            let mut set = HashSet::new();
            let mut error = None;
            rows.retain_mut(|row| {
                if error.is_some() {
                    return false;
                }
                match retain_union_key(&mut set, std::mem::take(row), env.budget) {
                    Ok(Some(kept)) => {
                        *row = kept;
                        true
                    }
                    Ok(None) => false,
                    Err(failed) => {
                        error = Some(failed);
                        false
                    }
                }
            });
            if let Some(error) = error {
                return Err(error);
            }
            seen = Some(set);
        }
        let produced = run_part(txn, env, part, &mut wrote)?;
        if part.columns.is_empty() {
            continue;
        }
        for mut projected in produced {
            if let Some(set) = seen.as_mut() {
                let Some(kept) = retain_union_key(set, projected, env.budget)? else {
                    continue;
                };
                projected = kept;
            }
            rows.push(projected);
        }
    }
    Ok((plan.parts[0].columns.clone(), rows, wrote))
}

pub(super) fn retain_union_key(
    seen: &mut HashSet<Key>,
    row: Row,
    budget: &Budget<'_>,
) -> Result<Option<Row>, ExecError> {
    let key = Key(row);
    if seen.contains(&key) {
        return Ok(None);
    }
    budget.retain_row(&key.0)?;
    let row = key.0.clone();
    seen.insert(key);
    Ok(Some(row))
}

/// The one part of a plan that can run lazily: write-free, no UNION, and no operator
/// that needs every row first (aggregation, ORDER BY, DISTINCT, SKIP/LIMIT, writes,
/// catalog procedures). Its rows can go to the client as they are produced; a hybrid
/// graph's fragments then run while the client pulls.
pub(super) fn lazy_part(plan: &Plan) -> Option<&Part> {
    let [part] = plan.parts.as_slice() else {
        return None;
    };
    (!part.columns.is_empty() && !part.ops.iter().any(|op| op.blocking() || op.is_write()))
        .then_some(part)
}

/// Runs a [`lazy_part`] and hands each output row, materialized under the read
/// visibility, to *sink* as soon as it exists; nothing is retained. *sink* returns
/// false to stop. Time inside *sink* (a consumer waiting for PULL) is not charged to
/// the RUN deadline. Sequential: the parallel scan would collect every row first.
pub(super) fn stream_part(
    ctx: &Context<'_, '_>,
    env: &Env<'_>,
    part: &Part,
    sink: &mut dyn FnMut(Vec<Out>, usize) -> bool,
) -> Result<(), ExecError> {
    if let Some(run) = ctx.hybrid {
        run.set_lazy(&part.ops);
    }
    let input = Rows::from(vec![vec![Val::Null; env.vars.len()]]);
    stream_tail(ctx, env, part, 0, input, sink)
}

/// [`stream_part`] from operator `start` on, over the rows [`run_blocking`] left for it.
fn stream_tail(
    ctx: &Context<'_, '_>,
    env: &Env<'_>,
    part: &Part,
    start: usize,
    mut input: Rows,
    sink: &mut dyn FnMut(Vec<Out>, usize) -> bool,
) -> Result<(), ExecError> {
    clear_caches(env);
    let ops = &part.ops[start..];
    let outputs = output_slots(&part.outputs);
    let mut emit = |row| {
        let row = project_output(row, &outputs);
        let out = graph::output_row(ctx, row)?;
        let bytes = Budget::output_bytes(&out);
        // Materialized output exists during the callback even when it is streamed.
        // Output retained by the sink takes its own lease before this scope ends.
        let _output_scope = ctx.budget.scope();
        ctx.budget.charge(bytes)?;
        let waited = std::time::Instant::now();
        let more = sink(out, bytes);
        ctx.budget.extend_deadline(waited.elapsed());
        if more {
            Ok(())
        } else {
            Err(Flow::Stop)
        }
    };
    while let Some(row) = input.next(ctx.budget)? {
        match stream(ctx, ops, row, &mut emit) {
            Ok(()) => {}
            other => return finish(other),
        }
    }
    finish(super::hybrid::flush(ctx, ops, &mut emit))
}

/// Sequential lazy rows with owned output accounting. Only the callback owns
/// retained rows; it must keep the supplied lease until delivery or discard.
pub(super) fn stream_part_leased(
    ctx: &Context<'_, '_>,
    env: &Env<'_>,
    part: &Part,
    sink: &mut dyn FnMut(Vec<Out>, usize, QueryOutputLease) -> bool,
) -> Result<(), ExecError> {
    leased(ctx, sink, |sink| stream_part(ctx, env, part, sink))
}

/// [`stream_tail`] with owned output accounting, for a result that is on disk.
pub(super) fn stream_tail_leased(
    ctx: &Context<'_, '_>,
    env: &Env<'_>,
    part: &Part,
    start: usize,
    input: Rows,
    sink: &mut dyn FnMut(Vec<Out>, usize, QueryOutputLease) -> bool,
) -> Result<(), ExecError> {
    leased(ctx, sink, |sink| {
        stream_tail(ctx, env, part, start, input, sink)
    })
}

fn leased(
    ctx: &Context<'_, '_>,
    sink: &mut dyn FnMut(Vec<Out>, usize, QueryOutputLease) -> bool,
    stream: impl FnOnce(&mut dyn FnMut(Vec<Out>, usize) -> bool) -> Result<(), ExecError>,
) -> Result<(), ExecError> {
    let mut error = None;
    stream(&mut |row, bytes| match ctx.budget.output_lease(bytes) {
        Ok(lease) => sink(row, bytes, lease),
        Err(failed) => {
            error = Some(failed);
            false
        }
    })?;
    error.map_or(Ok(()), Err)
}

/// Materialize *rows* (read each entity's record and properties) as output, charging
/// what is retained. The deferred path calls it one PULL page at a time.
pub(super) fn output_rows(
    ctx: &Context<'_, '_>,
    budget: &Budget<'_>,
    fields: Vec<String>,
    rows: impl IntoIterator<Item = Row>,
) -> Result<QueryOutput, ExecError> {
    let rows = rows.into_iter();
    // The outer vector owns each row's Vec header. Admit its requested capacity
    // before allocating, and keep it separate from the row's payload credit.
    let capacity = rows.size_hint().0;
    budget.retain(capacity.saturating_mul(std::mem::size_of::<Vec<Out>>()))?;
    let mut output = QueryOutput {
        fields,
        rows: Vec::with_capacity(capacity),
    };
    for row in rows {
        let row = graph::output_row(ctx, row)?;
        budget.output(&row)?;
        if output.rows.len() == output.rows.capacity() {
            let capacity = output.rows.capacity();
            let next = capacity.saturating_mul(2).max(4);
            budget.retain(
                next.saturating_sub(capacity)
                    .saturating_mul(std::mem::size_of::<Vec<Out>>()),
            )?;
            let _growth_scope = budget.scope();
            // Reallocation can hold the old block while allocating its replacement.
            budget.charge(capacity.saturating_mul(std::mem::size_of::<Vec<Out>>()))?;
            output
                .rows
                .reserve_exact(next.saturating_sub(output.rows.len()));
        }
        output.rows.push(row);
    }
    budget.check_deadline()?;
    Ok(output)
}

// Terminal output no longer needs working slots. Move each final occurrence
// so large strings/lists are not duplicated while compacting the output row.
pub(super) fn output_slots(outputs: &[usize]) -> Vec<(usize, bool)> {
    let mut seen = HashSet::new();
    let mut slots: Vec<_> = outputs
        .iter()
        .rev()
        .map(|&slot| (slot, seen.insert(slot)))
        .collect();
    slots.reverse();
    slots
}

pub(super) fn project_output(mut row: Row, outputs: &[(usize, bool)]) -> Row {
    outputs
        .iter()
        .map(|&(slot, last)| {
            if last {
                std::mem::replace(&mut row[slot], Val::Null)
            } else {
                row[slot].clone()
            }
        })
        .collect()
}

// Writes between segments may change any cached node.
pub(super) fn clear_caches(env: &Env<'_>) {
    *env.cache.0.borrow_mut() = None;
    env.cache.1.borrow_mut().clear();
    env.cache.2.borrow_mut().clear();
    env.cache.5.borrow_mut().edge = None;
    env.cache.6.take();
    env.cache.7.clear(env.budget);
    env.cache.8.clear();
    env.cache.9.clear();
    env.cache.10.clear();
    env.cache.12.take();
    env.budget.release_cache(env.cache.3.take());
}

fn run_part(
    txn: &mut Txn<'_>,
    env: &Env<'_>,
    part: &Part,
    wrote: &mut bool,
) -> Result<Vec<Row>, ExecError> {
    let (start, input) = run_blocking(txn, env, part, wrote)?;
    run_tail(&env.ctx(txn), env, part, start, input)
}

/// Runs the segments of `part` up to and including its last blocking operator. Returns where
/// the rest starts and the rows it reads.
pub(super) fn run_blocking(
    txn: &mut Txn<'_>,
    env: &Env<'_>,
    part: &Part,
    wrote: &mut bool,
) -> Result<(usize, Rows), ExecError> {
    let ops = &part.ops;
    let mut input = Rows::from(vec![vec![Val::Null; env.vars.len()]]);
    let mut start = 0;
    while let Some(end) = (start..ops.len()).find(|&i| ops[i].blocking()) {
        clear_caches(env);
        let segment = &ops[start..end];
        if let Op::Project(projection) = &ops[end] {
            input = topk::project(&env.ctx(txn), segment, projection, input)?;
        } else if let Some(plan) = ops[end].batched() {
            let keep = end + 1 < ops.len();
            input = super::subquery::in_transactions(txn, env, segment, plan, input, keep)?;
        } else {
            let mut rows = vec![];
            {
                let ctx = env.ctx(txn);
                let mut sink = |row: Row| {
                    env.budget.retain_row(&row)?;
                    rows.push(row);
                    Ok(())
                };
                while let Some(row) = input.next(ctx.budget)? {
                    finish(stream(&ctx, segment, row, &mut sink))?;
                }
                finish(super::hybrid::flush(&ctx, segment, &mut sink))?;
            }
            input = write::apply(txn, env, &ops[end], rows, wrote)?.into();
        }
        start = end + 1;
    }
    Ok((start, input))
}

/// Runs `segment` over `input`, into the projection that ends it, on several threads if it can.
fn project_rows(
    ctx: &Context<'_, '_>,
    segment: &[Op],
    projection: &ProjectPlan,
    mut input: Rows,
) -> Result<Rows, ExecError> {
    if let Some(rows) = parallel::project(ctx, segment, projection, input.held())? {
        return Ok(rows);
    }
    let acc = accumulate(ctx, segment, projection, &mut || input.next(ctx.budget))?;
    // The rows it replaces, and their spill files, go first.
    drop(input);
    acc.finish(ctx)
}

/// Runs `segment` over the rows `next` hands out, into the projection that ends it.
pub(super) fn accumulate<'p>(
    ctx: &Context<'_, '_>,
    segment: &[Op],
    projection: &'p ProjectPlan,
    next: &mut dyn FnMut() -> Result<Option<Row>, ExecError>,
) -> Result<Accumulator<'p>, ExecError> {
    let mut acc = Accumulator::new(projection, ctx)?;
    while let Some(row) = next()? {
        match stream(ctx, segment, row, &mut |row| acc.push(ctx, row)) {
            Ok(()) => {}
            Err(Flow::Stop) => return Ok(acc),
            Err(Flow::Error(error)) => return Err(error),
        }
    }
    finish(super::hybrid::flush(ctx, segment, &mut |row| {
        acc.push(ctx, row)
    }))?;
    Ok(acc)
}

/// Runs the streaming operators after [`run_blocking`] and keeps every output row.
pub(super) fn run_tail(
    ctx: &Context<'_, '_>,
    env: &Env<'_>,
    part: &Part,
    start: usize,
    input: Rows,
) -> Result<Vec<Row>, ExecError> {
    let segment = &part.ops[start..];
    let outputs = output_slots(&part.outputs);
    let mut input = match input {
        // Already retained by the operator that made them.
        Rows::Held(rows) if start > 0 && segment.is_empty() => {
            return Ok(rows.map(|row| project_output(row, &outputs)).collect());
        }
        input => input,
    };
    clear_caches(env);
    if let Some(rows) = parallel::collect(ctx, segment, input.held())? {
        return Ok(rows
            .into_iter()
            .map(|row| project_output(row, &outputs))
            .collect());
    }
    let mut rows = vec![];
    let mut sink = |row| {
        let row = project_output(row, &outputs);
        env.budget.retain_row(&row)?;
        rows.push(row);
        Ok(())
    };
    while let Some(row) = input.next(env.budget)? {
        finish(stream(ctx, segment, row, &mut sink))?;
    }
    finish(super::hybrid::flush(ctx, segment, &mut sink))?;
    Ok(rows)
}

/// One row for each of `items`, in `slot`.
fn unwind(
    ctx: &Context<'_, '_>,
    rest: &[Op],
    row: Row,
    slot: usize,
    items: &mut dyn Iterator<Item = Val>,
    emit: &mut dyn FnMut(Row) -> Result<(), Flow>,
) -> Result<(), Flow> {
    // Prefetch one chunk at a time: rows reach the client after the first chunk's lookup, not
    // after the whole list's, and what a chunk pins is bounded.
    const CHUNK: usize = 1024;
    loop {
        let chunk: Vec<Val> = (&mut *items).take(CHUNK).collect();
        if chunk.is_empty() {
            return Ok(());
        }
        let prefetched = match prefetch_unwind_keys(ctx, rest, slot, &chunk) {
            Ok(prefetched) => prefetched,
            Err(error) => {
                release_unwind_cache(ctx);
                return Err(error);
            }
        };
        let result: Result<(), Flow> = (|| {
            for item in chunk {
                let _row_scope = ctx.budget.scope();
                let mut next = row.clone();
                next[slot] = item;
                ctx.budget.row(&next)?;
                stream(ctx, rest, next, emit)?;
            }
            Ok(())
        })();
        if prefetched {
            release_unwind_cache(ctx);
        }
        result?;
    }
}

/// Run streaming operators for one row, calling `emit` for each result.
pub(super) fn stream(
    ctx: &Context<'_, '_>,
    ops: &[Op],
    row: Row,
    emit: &mut Emit<'_>,
) -> Result<(), Flow> {
    let Some((op, rest)) = ops.split_first() else {
        return emit(row);
    };
    ctx.budget.tick()?;
    match op {
        Op::Match(plan) => run_match(ctx, plan, row, &mut |row| stream(ctx, rest, row, emit)),
        Op::Remote(remote) => super::hybrid::remote(ctx, remote, rest, row, &mut |row| {
            stream(ctx, rest, row, emit)
        }),
        Op::Alternatives(alt) => super::hybrid::alternatives(ctx, alt, rest, row, emit),
        Op::Unwind { expr, slot, spent } => {
            let _scope = ctx.budget.scope();
            // The numbers of a range() are made as they are read: a long one takes no memory.
            if let Expr::Call { name, args, .. } = expr {
                if name == "range" {
                    let mut values = super::eval::range(args, &row, ctx)?;
                    return unwind(ctx, rest, row, *slot, &mut values, emit);
                }
            }
            let list = eval(expr, &row, ctx)?;
            let mut row = row;
            spent.iter().for_each(|slot| row[*slot] = Val::Null);
            match list {
                Val::Null => Ok(()),
                Val::List(items) => unwind(ctx, rest, row, *slot, &mut items.into_iter(), emit),
                other => {
                    let mut next = row;
                    next[*slot] = other;
                    stream(ctx, rest, next, emit)
                }
            }
        }
        Op::Call {
            name,
            args,
            yields,
            slots,
            where_,
        } => {
            let _scope = ctx.budget.scope();
            for produced in procedures::run_in_row(name, args, yields, ctx, &row)? {
                let _row_scope = ctx.budget.scope();
                ctx.budget.row(&row)?;
                let mut next = row.clone();
                for (value, slot) in produced.into_iter().zip(slots) {
                    next[*slot] = value;
                }
                if let Some(test) = where_ {
                    if !predicate(test, &next, ctx)? {
                        continue;
                    }
                }
                stream(ctx, rest, next, emit)?;
            }
            Ok(())
        }
        Op::Project(projection) => {
            let _scope = ctx.budget.scope();
            let values = projection
                .items
                .iter()
                .map(|(expr, _)| eval(expr, &row, ctx))
                .collect::<Result<Vec<_>, _>>()?;
            let mut next = row;
            for ((_, slot), value) in projection.items.iter().zip(values) {
                next[*slot] = value;
            }
            if let Some(test) = &projection.where_ {
                if !predicate(test, &next, ctx)? {
                    return Ok(());
                }
            }
            stream(ctx, rest, next, emit)
        }
        Op::Subquery(plan) => {
            super::subquery::join(ctx, plan, row, &mut |row| stream(ctx, rest, row, emit))
        }
        _ => unreachable!("blocking operators end a segment"),
    }
}

// -- projection --------------------------------------------------------------

enum AggState {
    Count(i64),
    Sum {
        /// Wide enough for any number of rows: whether the sum fits is asked of the whole of it,
        /// so it does not depend on the order of the rows or on how threads share them.
        int: i128,
        float: f64,
        floats: bool,
    },
    Avg {
        sum: f64,
        n: i64,
    },
    Min(Option<Val>),
    Max(Option<Val>),
    Collect(Vec<Val>),
    /// Original numeric values for the discrete percentile.
    Discrete(Vec<Val>),
    /// Numbers for stdev and the continuous percentile.
    Stdev(Vec<f64>),
}

struct Group {
    key: Vec<Val>,
    /// Position of the group's first row (worker in the high bits), so a spilled
    /// aggregation emits groups in the same order as an in-memory one.
    first: u64,
    states: Vec<AggState>,
    seen: Vec<Option<HashSet<Key>>>,
}

/// Spill files of an accumulator that outgrew its budget: per partition, finished runs in
/// write order and the open writer, which is always newer than every run.
struct Spilled {
    runs: Vec<Vec<spill::Run>>,
    writers: Vec<Option<spill::Writer>>,
    /// Writer buffers charged to the query.
    buffers: usize,
}

impl Spilled {
    fn writer(&mut self, partition: usize) -> Result<&mut spill::Writer, ExecError> {
        let slot = &mut self.writers[partition];
        if slot.is_none() {
            *slot = Some(spill::Writer::create()?);
        }
        Ok(slot.as_mut().expect("created above"))
    }
    /// Finish every open writer so later records go to newer runs.
    fn close(&mut self) -> Result<(), ExecError> {
        for (runs, writer) in self.runs.iter_mut().zip(&mut self.writers) {
            if let Some(writer) = writer.take() {
                runs.push(writer.finish()?);
            }
        }
        Ok(())
    }
}

/// Accumulator memory below this is never worth spilling.
const MIN_SPILL_BYTES: usize = 1 << 20;

fn memory_error(error: &ExecError) -> bool {
    matches!(
        error,
        ExecError::MemoryLimit { .. }
            | ExecError::MemoryPoolExhausted { .. }
            | ExecError::ProcessMemoryLimit { .. }
    )
}

fn encode_states(out: &mut Vec<u8>, states: &[AggState], seen: &[Option<HashSet<Key>>]) {
    spill::put_u64(out, states.len() as u64);
    for state in states {
        match state {
            AggState::Count(n) => {
                out.push(0);
                spill::put_u64(out, *n as u64);
            }
            AggState::Sum { int, float, floats } => {
                out.push(1);
                spill::put_u64(out, (*int >> 64) as u64);
                spill::put_u64(out, *int as u64);
                spill::put_u64(out, float.to_bits());
                out.push(u8::from(*floats));
            }
            AggState::Avg { sum, n } => {
                out.push(2);
                spill::put_u64(out, sum.to_bits());
                spill::put_u64(out, *n as u64);
            }
            AggState::Min(v) | AggState::Max(v) => {
                out.push(if matches!(state, AggState::Min(_)) {
                    3
                } else {
                    4
                });
                match v {
                    None => out.push(0),
                    Some(v) => {
                        out.push(1);
                        spill::put_val(out, v);
                    }
                }
            }
            AggState::Collect(items) => {
                out.push(5);
                spill::put_vals(out, items);
            }
            AggState::Discrete(items) => {
                out.push(6);
                spill::put_vals(out, items);
            }
            AggState::Stdev(items) => {
                out.push(7);
                spill::put_u64(out, items.len() as u64);
                for x in items {
                    spill::put_u64(out, x.to_bits());
                }
            }
        }
    }
    for set in seen {
        match set {
            None => out.push(0),
            Some(set) => {
                out.push(1);
                spill::put_u64(out, set.len() as u64);
                for key in set {
                    spill::put_val(out, &key.0[0]);
                }
            }
        }
    }
}

type Decoded = (Vec<AggState>, Vec<Option<Vec<Val>>>);

fn decode_states(input: &mut spill::Cursor<'_>) -> Result<Decoded, ExecError> {
    let n = input.u64()? as usize;
    let mut states = Vec::with_capacity(n.min(64));
    for _ in 0..n {
        states.push(match input.u8()? {
            0 => AggState::Count(input.u64()? as i64),
            1 => AggState::Sum {
                int: (i128::from(input.u64()? as i64) << 64) | i128::from(input.u64()?),
                float: f64::from_bits(input.u64()?),
                floats: input.u8()? != 0,
            },
            2 => AggState::Avg {
                sum: f64::from_bits(input.u64()?),
                n: input.u64()? as i64,
            },
            tag @ (3 | 4) => {
                let v = if input.u8()? == 0 {
                    None
                } else {
                    Some(input.val()?)
                };
                if tag == 3 {
                    AggState::Min(v)
                } else {
                    AggState::Max(v)
                }
            }
            5 => AggState::Collect(input.vals()?),
            6 => AggState::Discrete(input.vals()?),
            7 => {
                let n = input.u64()? as usize;
                AggState::Stdev(
                    (0..n)
                        .map(|_| input.u64().map(f64::from_bits))
                        .collect::<Result<_, _>>()?,
                )
            }
            _ => return Err(ExecError::Spill("corrupt aggregate state".into())),
        });
    }
    let mut seen = Vec::with_capacity(n.min(64));
    for _ in 0..n {
        seen.push(if input.u8()? == 0 {
            None
        } else {
            let n = input.u64()? as usize;
            Some((0..n).map(|_| input.val()).collect::<Result<_, _>>()?)
        });
    }
    Ok((states, seen))
}

/// Bytes an operator must hold before it spills.
fn min_spill(ctx: &Context<'_, '_>) -> usize {
    MIN_SPILL_BYTES.min(ctx.budget.limit() / 16)
}

/// Whether an operator that holds `held` bytes should move them to disk now.
fn short(ctx: &Context<'_, '_>, held: usize) -> bool {
    // Grow the pool share in steps, so a full pool is seen before a value needs it.
    const STEP: usize = 64 << 10;
    held >= min_spill(ctx)
        && spill::enabled()
        && (ctx.budget.remaining()
            < (ctx.budget.limit() / 4).max(4 * spill::PARTITIONS * spill::BUFFER)
            || !ctx.budget.has_room(STEP))
}

/// Retains `bytes`. `false` means short of memory: spill the `held` bytes and ask again. An
/// operator with nothing worth spilling waits in the pool's line instead.
fn retained(ctx: &Context<'_, '_>, held: usize, bytes: usize) -> Result<bool, ExecError> {
    if held < min_spill(ctx) || !spill::enabled() {
        return ctx.budget.retain(bytes).map(|()| true);
    }
    match ctx.budget.at_once(|| ctx.budget.retain(bytes)) {
        Err(error) if memory_error(&error) => Ok(false),
        result => result.map(|()| true),
    }
}

/// A row with its ORDER BY values and its position, which is unique: worker, then row number.
type Placed = (Vec<Val>, u64, Row);

fn placed_bytes((order, _, row): &Placed) -> usize {
    budget::Budget::row_bytes(row) + budget::Budget::row_bytes(order)
}

fn placed_cmp(a: &Placed, b: &Placed, descending: &[bool]) -> std::cmp::Ordering {
    eval::keys_cmp(&a.0, &b.0, descending).then_with(|| a.1.cmp(&b.1))
}

/// Output rows of a projection: put in order, cut to SKIP + LIMIT as they arrive, and written
/// to sorted runs when memory is short.
#[derive(Default)]
struct Sorter {
    rows: Vec<Placed>,
    keep: usize,
    descending: Vec<bool>,
    /// Rows may arrive out of output order.
    unordered: bool,
    /// The first `keep` rows are the best so far, in order: the last of them is the row to beat.
    full: bool,
    /// Bytes retained for `rows`.
    bytes: usize,
    runs: Vec<spill::Run>,
    page: Option<std::sync::Arc<Page>>,
}

impl Sorter {
    /// Whether a row with these ORDER BY values is past SKIP + LIMIT already.
    fn beaten(&self, order: &[Val], position: u64) -> bool {
        self.full && {
            let last = &self.rows[self.keep - 1];
            let by = eval::keys_cmp(&last.0, order, &self.descending);
            by.then_with(|| last.1.cmp(&position)).is_lt()
        }
    }

    fn arrange(&mut self, ctx: &Context<'_, '_>) {
        if self.unordered {
            let descending = &self.descending;
            self.rows.sort_by(|a, b| placed_cmp(a, b, descending));
        }
        for row in self.rows.drain(self.keep.min(self.rows.len())..) {
            let bytes = placed_bytes(&row);
            ctx.budget.release(bytes);
            self.bytes -= bytes;
        }
        self.full = self.unordered && self.keep > 0 && self.rows.len() == self.keep;
        if let (true, Some(page), Some(cache)) = (self.full, &self.page, ctx.cache) {
            // A long text is not worth keeping twice.
            let last = &self.rows[self.keep - 1].0[0];
            if last.bytes() <= 256 {
                *cache.12.borrow_mut() = Some((page.clone(), last.clone()));
            }
        }
    }

    fn push(&mut self, ctx: &Context<'_, '_>, row: Placed) -> Result<(), ExecError> {
        let bytes = placed_bytes(&row);
        if short(ctx, self.bytes) {
            // Rows past SKIP + LIMIT go first. A run is written only when they are not at
            // least half: a small top-k needs no disk, nor buffers to merge it back.
            self.arrange(ctx);
            if self.bytes >= min_spill(ctx) / 2 {
                self.spill(ctx)?;
            }
        }
        if !retained(ctx, self.bytes, bytes)? {
            self.spill(ctx)?;
            ctx.budget.retain(bytes)?;
        }
        self.bytes += bytes;
        self.rows.push(row);
        if self.unordered
            && self.keep != usize::MAX
            && self.rows.len() >= self.keep.saturating_mul(2).max(64)
        {
            self.arrange(ctx);
        }
        Ok(())
    }

    /// Writes the rows held as one sorted run.
    fn spill(&mut self, ctx: &Context<'_, '_>) -> Result<(), ExecError> {
        self.arrange(ctx);
        self.full = false;
        let mut run = spill::Writer::create()?;
        for row in std::mem::take(&mut self.rows) {
            ctx.budget.tick()?;
            write_placed(&mut run, &row)?;
        }
        self.runs.push(run.finish()?);
        ctx.budget.release(std::mem::take(&mut self.bytes));
        ctx.budget.spilled()?;
        Ok(())
    }

    fn finish(mut self, ctx: &Context<'_, '_>, skip: usize) -> Result<Rows, ExecError> {
        if self.runs.is_empty() {
            self.arrange(ctx);
            let rows: Vec<Row> = self
                .rows
                .into_iter()
                .skip(skip)
                .map(|(_, _, row)| row)
                .collect();
            return Ok(rows.into());
        }
        if !self.rows.is_empty() {
            self.spill(ctx)?;
        }
        // Each input keeps a buffer and a row in memory.
        while self.runs.len() > spill::PARTITIONS {
            let first = self.runs.drain(..spill::PARTITIONS).collect();
            let mut merge = Merge::open(ctx.budget, first, &self.descending, self.keep)?;
            let mut run = spill::Writer::create()?;
            while let Some(row) = merge.next(ctx.budget)? {
                write_placed(&mut run, &row)?;
            }
            self.runs.push(run.finish()?);
        }
        let mut merge = Merge::open(ctx.budget, self.runs, &self.descending, self.keep)?;
        for _ in 0..skip {
            if merge.next(ctx.budget)?.is_none() {
                break;
            }
        }
        Ok(Rows::Sorted(merge))
    }
}

fn write_placed(run: &mut spill::Writer, (order, position, row): &Placed) -> Result<(), ExecError> {
    run.record(|out| {
        spill::put_vals(out, order);
        spill::put_u64(out, *position);
    })?;
    run.record(|out| spill::put_vals(out, row))
}

/// Merges sorted runs: the next sort key of each is in memory, and one row. A row can be large
/// (a `collect()` list), so 32 of them may not fit. Its files go when it is dropped.
pub(super) struct Merge {
    heads: Vec<(spill::Decoder, Placed)>,
    _runs: Vec<spill::Run>,
    descending: Vec<bool>,
    left: usize,
    buffers: usize,
}

impl Merge {
    fn open(
        budget: &Budget<'_>,
        runs: Vec<spill::Run>,
        descending: &[bool],
        keep: usize,
    ) -> Result<Self, ExecError> {
        let buffers = runs.len() * spill::BUFFER;
        budget.retain(buffers)?;
        let mut heads = Vec::with_capacity(runs.len());
        for run in &runs {
            let mut input = run.reader()?;
            if let Some(row) = read_key(budget, &mut input)? {
                heads.push((input, row));
            }
        }
        Ok(Self {
            heads,
            _runs: runs,
            descending: descending.to_vec(),
            left: keep,
            buffers,
        })
    }

    // ponytail: compares every head (at most 32) for each row; a heap if merges show in profiles.
    fn next(&mut self, budget: &Budget<'_>) -> Result<Option<Placed>, ExecError> {
        budget.tick()?;
        let first = (0..self.heads.len())
            .min_by(|&a, &b| placed_cmp(&self.heads[a].1, &self.heads[b].1, &self.descending))
            .filter(|_| self.left > 0);
        let Some(first) = first else {
            // Nothing more is read: give back what the rest would still hold.
            for (_, row) in self.heads.drain(..) {
                budget.release(budget::Budget::row_bytes(&row.0));
            }
            budget.release(std::mem::take(&mut self.buffers));
            return Ok(None);
        };
        self.left -= 1;
        let (input, (_, _, row)) = &mut self.heads[first];
        // Asked for before it is read: a row can be a list of the size of the limit.
        let encoded = input.next_bytes()?;
        budget.retain(encoded)?;
        let Some(record) = input.next_record()? else {
            return Err(ExecError::Spill("truncated sorted run".into()));
        };
        *row = spill::Cursor(&record).vals()?;
        drop(record);
        budget.release(encoded);
        let bytes = budget::Budget::row_bytes(row);
        budget.retain(bytes)?;
        budget.release(bytes);
        let (order, _, _) = &self.heads[first].1;
        budget.release(budget::Budget::row_bytes(order));
        let next = read_key(budget, &mut self.heads[first].0)?;
        Ok(Some(match next {
            Some(next) => std::mem::replace(&mut self.heads[first].1, next),
            None => self.heads.swap_remove(first).1,
        }))
    }
}

/// The sort key and position of the next row; the row itself is the record after it.
fn read_key(budget: &Budget<'_>, input: &mut spill::Decoder) -> Result<Option<Placed>, ExecError> {
    let Some(record) = input.next_record()? else {
        return Ok(None);
    };
    let mut cursor = spill::Cursor(&record);
    let key = (cursor.vals()?, cursor.u64()?, vec![]);
    budget.retain(budget::Budget::row_bytes(&key.0))?;
    Ok(Some(key))
}

/// What a blocking operator hands to the next one.
pub(super) enum Rows {
    Held(std::vec::IntoIter<Row>),
    Sorted(Merge),
}

impl From<Vec<Row>> for Rows {
    fn from(rows: Vec<Row>) -> Self {
        Self::Held(rows.into_iter())
    }
}

impl Rows {
    pub(super) fn on_disk(&self) -> bool {
        matches!(self, Self::Sorted(_))
    }
    /// The rows in memory; none for a result on disk.
    pub(super) fn held(&self) -> &[Row] {
        match self {
            Self::Held(rows) => rows.as_slice(),
            Self::Sorted(_) => &[],
        }
    }
    pub(super) fn next(&mut self, budget: &Budget<'_>) -> Result<Option<Row>, ExecError> {
        match self {
            Self::Held(rows) => Ok(rows.next()),
            Self::Sorted(merge) => Ok(merge.next(budget)?.map(|(_, _, row)| row)),
        }
    }
}

pub(super) struct Accumulator<'p> {
    plan: &'p ProjectPlan,
    skip: usize,
    limit: usize,
    out: Sorter,
    /// The items ORDER BY reads, when it can be read before the others.
    order_items: Option<Vec<usize>>,
    distinct: HashSet<Key>,
    groups: HashMap<Key, usize>,
    lookup_buffer: Vec<Val>,
    group_list: Vec<Group>,
    /// Worker index in the high bits of every row position.
    origin: u64,
    pushed: u64,
    /// Rows given to `out`, so LIMIT without ORDER BY can stop the scan.
    kept: usize,
    /// Bytes retained by `distinct` or the groups, given back when they spill.
    held: usize,
    spilled: Option<Spilled>,
}

impl<'p> Accumulator<'p> {
    /// Whether some of it is on disk.
    pub(super) fn has_spilled(&self) -> bool {
        self.spilled.is_some()
    }

    /// Whether the order of the rows may show in the last digit of a sum. What is on disk is
    /// not looked at.
    pub(super) fn may_sum_floats(&self) -> bool {
        let float = |state: &AggState| matches!(state, AggState::Sum { floats: true, .. });
        self.spilled.is_some() || self.group_list.iter().any(|g| g.states.iter().any(float))
    }

    pub(super) fn new(plan: &'p ProjectPlan, ctx: &Context<'_, '_>) -> Result<Self, ExecError> {
        let skip = plan
            .skip
            .as_ref()
            .map(|e| eval::limit(e, ctx))
            .transpose()?
            .unwrap_or(0);
        let limit = plan
            .limit
            .as_ref()
            .map(|e| eval::limit(e, ctx))
            .transpose()?
            .unwrap_or(usize::MAX);
        // A transaction that wrote may have deleted what an item reads, which is an error.
        let early = plan.limit.is_some()
            && !plan.order.is_empty()
            && !plan.presorted
            && !plan.distinct
            && plan.aggregate.is_none()
            && plan.where_.is_none()
            && ctx.hybrid.is_none()
            && ctx.txn.estimated_memory_bytes() == 0;
        let order_items = early.then(|| {
            let mut free = BTreeSet::new();
            for (expr, _) in &plan.order {
                super::plan::free_vars(expr, &mut free);
            }
            let slots: Vec<_> = free.iter().map(|name| ctx.vars.slot(name)).collect();
            (0..plan.items.len())
                .filter(|&item| slots.contains(&Some(plan.items[item].1)))
                .collect()
        });
        // Another page starts: what was left out for the last one may be on this.
        if let Some(cache) = ctx.cache.filter(|_| plan.page.is_some()) {
            if cache.12.take().is_some() {
                cache.9.clear();
                cache.10.clear();
            }
        }
        Ok(Self {
            plan,
            skip,
            limit,
            order_items,
            out: Sorter {
                keep: skip.saturating_add(limit),
                descending: plan.order.iter().map(|(_, d)| *d).collect(),
                unordered: !plan.order.is_empty() && !plan.presorted,
                page: plan.page.clone().filter(|_| early),
                ..Sorter::default()
            },
            distinct: HashSet::new(),
            groups: HashMap::new(),
            lookup_buffer: Vec::new(),
            group_list: vec![],
            origin: 0,
            pushed: 0,
            kept: 0,
            held: 0,
            spilled: None,
        })
    }

    /// A parallel worker's accumulator: its rows sort after those of lower workers.
    pub(super) fn with_origin(mut self, worker: usize) -> Self {
        self.origin = (worker as u64) << 40;
        self
    }

    /// Change of the retained bytes in `work`, added to what a spill gives back.
    fn held<T>(
        &mut self,
        ctx: &Context<'_, '_>,
        work: impl FnOnce(&mut Self) -> Result<T, ExecError>,
    ) -> Result<T, ExecError> {
        let before = ctx.budget.retained();
        let result = work(self);
        // A minimum or maximum that gives way to a shorter one gives memory back.
        self.held = self
            .held
            .saturating_add(ctx.budget.retained())
            .saturating_sub(before);
        result
    }

    /// Retains `bytes` for `distinct` or the groups, spilling them first if memory is short.
    fn retain(&mut self, ctx: &Context<'_, '_>, bytes: usize) -> Result<(), ExecError> {
        if !retained(ctx, self.held, bytes)? {
            self.spill(ctx)?;
            ctx.budget.retain(bytes)?;
        }
        self.held = self.held.saturating_add(bytes);
        Ok(())
    }

    fn spill_state(&mut self, ctx: &Context<'_, '_>) -> Result<&mut Spilled, ExecError> {
        if self.spilled.is_none() {
            let buffers = spill::PARTITIONS * spill::BUFFER;
            ctx.budget.retain(buffers)?;
            self.spilled = Some(Spilled {
                runs: (0..spill::PARTITIONS).map(|_| vec![]).collect(),
                writers: (0..spill::PARTITIONS).map(|_| None).collect(),
                buffers,
            });
        }
        Ok(self.spilled.as_mut().expect("created above"))
    }

    /// Writes the in-memory groups (or DISTINCT keys) to the spill partitions and gives
    /// their memory back.
    fn spill(&mut self, ctx: &Context<'_, '_>) -> Result<(), ExecError> {
        self.spill_state(ctx)?;
        let spilled = self.spilled.as_mut().expect("created above");
        if let Some(agg) = &self.plan.aggregate {
            self.groups = HashMap::new();
            for group in std::mem::take(&mut self.group_list) {
                ctx.budget.tick()?;
                let key = Key(group.key);
                let writer = spilled.writer(spill::partition(&key, 0))?;
                let group = (group.first, group.states, group.seen);
                pieces::write(writer, &key, group, &agg.aggs)?;
            }
        } else {
            // Rows of these keys are already in `out`: write markers that suppress
            // their later duplicates.
            for key in std::mem::take(&mut self.distinct) {
                ctx.budget.tick()?;
                spilled.writer(spill::partition(&key, 0))?.record(|out| {
                    spill::put_vals(out, &key.0);
                    spill::put_u64(out, 0);
                    out.push(0);
                })?;
            }
        }
        ctx.budget.release(std::mem::take(&mut self.held));
        ctx.budget.spilled()?;
        Ok(())
    }

    /// A parallel worker that spilled writes its remaining groups too, so its memory is
    /// free before the merge.
    pub(super) fn flush_if_spilled(&mut self, ctx: &Context<'_, '_>) -> Result<(), ExecError> {
        if self.spilled.is_some() {
            self.spill(ctx)?;
            // Its files are done with, and their buffers: the worker may have more pieces to do.
            let spilled = self.spilled.as_mut().expect("spilled");
            spilled.close()?;
            ctx.budget.release(std::mem::take(&mut spilled.buffers));
        }
        if !self.out.runs.is_empty() && !self.out.rows.is_empty() {
            self.out.spill(ctx)?;
        }
        Ok(())
    }

    pub(super) fn push(&mut self, ctx: &Context<'_, '_>, row: Row) -> Result<(), Flow> {
        self.pushed += 1;
        self.push_at(ctx, row, self.origin | self.pushed)
    }

    /// [`Self::push`] of a row whose place among its equals is `position`.
    fn push_at(&mut self, ctx: &Context<'_, '_>, row: Row, position: u64) -> Result<(), Flow> {
        if self.limit == 0 {
            return Err(Flow::Stop);
        }
        let _scope = ctx.budget.scope();
        if (self.plan.aggregate.is_some() || self.plan.distinct) && short(ctx, self.held) {
            self.spill(ctx)?;
        }
        if let Some(agg) = &self.plan.aggregate {
            // Reuse the temporary key on hits. Only a new group retains its values.
            let mut lookup = Key(std::mem::take(&mut self.lookup_buffer));
            for &index in &agg.keys {
                lookup.0.push(eval(&self.plan.items[index].0, &row, ctx)?);
            }
            let index = match self.groups.get(&lookup) {
                Some(index) => {
                    lookup.0.clear();
                    self.lookup_buffer = lookup.0;
                    *index
                }
                None => {
                    let key_bytes = lookup
                        .0
                        .iter()
                        .fold(0usize, |bytes, value| bytes.saturating_add(value.bytes()));
                    let bytes = key_bytes
                        .saturating_mul(2)
                        .saturating_add(128 * agg.aggs.len().max(1));
                    self.retain(ctx, bytes)?;
                    let group = Group {
                        key: lookup.0.clone(),
                        first: position,
                        states: agg.aggs.iter().map(|spec| initial(&spec.func)).collect(),
                        seen: agg
                            .aggs
                            .iter()
                            .map(|spec| spec.distinct.then(HashSet::new))
                            .collect(),
                    };
                    self.group_list.push(group);
                    self.groups.insert(lookup, self.group_list.len() - 1);
                    self.group_list.len() - 1
                }
            };
            for (i, spec) in agg.aggs.iter().enumerate() {
                if let (Some(kind), Some(arg)) = (spec.partial, &spec.arg) {
                    let value = eval(arg, &row, ctx)?;
                    self.held(ctx, |acc| {
                        let group = &mut acc.group_list[index];
                        fold_partial(&mut group.states[i], &mut group.seen[i], kind, value, ctx)
                    })?;
                    continue;
                }
                let value = match &spec.arg {
                    None => {
                        if let AggState::Count(n) = &mut self.group_list[index].states[i] {
                            *n += 1;
                        }
                        continue;
                    }
                    Some(arg) => eval(arg, &row, ctx)?,
                };
                if value.is_null() {
                    continue;
                }
                // COUNT(expr) retains nothing after null handling.
                if !spec.distinct {
                    if let AggState::Count(n) = &mut self.group_list[index].states[i] {
                        *n += 1;
                        continue;
                    }
                }
                self.held(ctx, |acc| {
                    let group = &mut acc.group_list[index];
                    let mut value = value;
                    if let Some(seen) = &mut group.seen[i] {
                        let key = Key(vec![value]);
                        if seen.contains(&key) {
                            return Ok(());
                        }
                        // Admit the retained key copy before cloning its payload.
                        ctx.budget.retain(key.0[0].bytes())?;
                        value = key.0[0].clone();
                        seen.insert(key);
                    }
                    update(&mut group.states[i], value, ctx)
                })?;
            }
            return Ok(());
        }
        let mut row = row;
        if self.out.full && self.past_limit(ctx, &mut row, position)? {
            self.kept += 1;
            return Ok(());
        }
        let mut values = self
            .plan
            .items
            .iter()
            .map(|(expr, _)| eval(expr, &row, ctx))
            .collect::<Result<Vec<_>, _>>()?;
        if self.plan.distinct {
            let key = Key(values);
            if self.distinct.contains(&key) {
                return Ok(());
            }
            let bytes = key
                .0
                .iter()
                .fold(0usize, |bytes, value| bytes.saturating_add(value.bytes()));
            self.retain(ctx, bytes)?;
            values = key.0.clone();
            let plan = self.plan;
            if let Some(spilled) = &mut self.spilled {
                // After a spill, a new key may repeat one written earlier: defer the row
                // to the merge, which keeps the first occurrence.
                let mut next = row;
                for ((_, slot), value) in plan.items.iter().zip(values) {
                    next[*slot] = value;
                }
                spilled.writer(spill::partition(&key, 0))?.record(|out| {
                    spill::put_vals(out, &key.0);
                    spill::put_u64(out, position);
                    out.push(1);
                    spill::put_vals(out, &next);
                })?;
                self.distinct.insert(key);
                return Ok(());
            }
            self.distinct.insert(key);
        }
        let mut next = row;
        for ((_, slot), value) in self.plan.items.iter().zip(values) {
            next[*slot] = value;
        }
        if let Some(test) = &self.plan.where_ {
            if !predicate(test, &next, ctx)? {
                return Ok(());
            }
        }
        let order = self
            .plan
            .order
            .iter()
            .map(|(expr, _)| eval(expr, &next, ctx))
            .collect::<Result<Vec<_>, _>>()?;
        self.out.push(ctx, (order, position, next))?;
        self.kept += 1;
        if !self.out.unordered && self.kept >= self.out.keep {
            return Err(Flow::Stop);
        }
        Ok(())
    }

    /// Whether `row` is already past SKIP + LIMIT, from its ORDER BY values alone: the page
    /// needs no other column of it. Only when those columns cannot fail, which they would say.
    fn past_limit(
        &self,
        ctx: &Context<'_, '_>,
        row: &mut Row,
        position: u64,
    ) -> Result<bool, ExecError> {
        let Some(first) = &self.order_items else {
            return Ok(false);
        };
        let items = &self.plan.items;
        let rest = |item: &usize| !first.contains(item);
        let element = |name: &str| {
            let at = ctx.vars.slot(name);
            at.is_some_and(|at| matches!(row[at], Val::Null | Val::Node(_) | Val::Rel(_)))
        };
        if !(0..items.len())
            .filter(rest)
            .all(|item| cannot_fail(&items[item].0, &element))
        {
            return Ok(false);
        }
        let mut values = first
            .iter()
            .map(|&item| eval(&items[item].0, row, ctx))
            .collect::<Result<Vec<_>, _>>()?;
        // ORDER BY reads the columns first: they take their places while it is evaluated.
        let mut swap = |row: &mut Row| {
            for (&item, value) in first.iter().zip(&mut values) {
                std::mem::swap(&mut row[items[item].1], value);
            }
        };
        swap(row);
        let order = self.plan.order.iter().map(|(expr, _)| eval(expr, row, ctx));
        let order = order.collect::<Result<Vec<_>, _>>();
        swap(row);
        Ok(self.out.beaten(&order?, position))
    }

    /// Fold a parallel worker's partial result into this one. Workers are
    /// merged in scan order, so first-seen group order and collect order
    /// match a sequential scan.
    pub(super) fn merge(
        &mut self,
        ctx: &Context<'_, '_>,
        mut other: Accumulator<'p>,
    ) -> Result<(), ExecError> {
        if let Some(mut theirs) = other.spilled.take() {
            // Keep each partition's runs in row order: ours so far, then theirs.
            if !self.group_list.is_empty() {
                self.spill(ctx)?;
            }
            let mine = self.spill_state(ctx)?;
            mine.close()?;
            theirs.close()?;
            for (runs, incoming) in mine.runs.iter_mut().zip(theirs.runs) {
                runs.extend(incoming);
            }
            ctx.budget.release(theirs.buffers);
        }
        // The worker's memory counts here as it did there, and only once: without this the merge
        // would look short of memory with nothing of its own to spill.
        let share = other.held / other.group_list.len().max(1);
        for group in other.group_list {
            let _scope = ctx.budget.scope();
            if short(ctx, self.held) {
                self.spill(ctx)?;
            }
            let key_bytes = group.key.iter().map(Val::bytes).sum::<usize>();
            ctx.budget.charge(key_bytes)?;
            let lookup = Key(group.key.clone());
            let known = self.groups.get(&lookup).copied();
            if known.is_some() {
                ctx.budget.release(share);
            }
            match known {
                Some(index) => self.held(ctx, |acc| {
                    let mine = &mut acc.group_list[index];
                    for (((state, mine), incoming), theirs) in mine
                        .states
                        .iter_mut()
                        .zip(&mut mine.seen)
                        .zip(group.states)
                        .zip(group.seen)
                    {
                        match (mine, theirs) {
                            (Some(mine), Some(theirs)) => {
                                merge_distinct(state, mine, incoming, theirs, ctx)?
                            }
                            _ => merge_state(state, incoming, ctx.budget)?,
                        }
                    }
                    Ok(())
                })?,
                None => {
                    let bytes = key_bytes
                        .saturating_mul(2)
                        .saturating_add(128 * group.states.len().max(1));
                    self.retain(ctx, bytes)?;
                    self.held = self.held.saturating_add(share);
                    self.group_list.push(group);
                    self.groups.insert(lookup, self.group_list.len() - 1);
                }
            }
        }
        self.out.runs.append(&mut other.out.runs);
        for row in other.out.rows {
            ctx.budget.release(placed_bytes(&row));
            self.out.push(ctx, row)?;
        }
        Ok(())
    }

    /// The output row of one group, or `None` when the WITH ... WHERE drops it.
    fn group_row(
        &self,
        ctx: &Context<'_, '_>,
        key: Vec<Val>,
        states: Vec<AggState>,
    ) -> Result<Option<(Vec<Val>, Row)>, ExecError> {
        let agg = self
            .plan
            .aggregate
            .as_ref()
            .expect("aggregating projection");
        let mut row = vec![Val::Null; ctx.vars.len()];
        for (&index, value) in agg.keys.iter().zip(key) {
            row[self.plan.items[index].1] = value;
        }
        for (spec, state) in agg.aggs.iter().zip(states) {
            row[spec.slot] = result(state, spec, ctx)?;
        }
        let values = self
            .plan
            .items
            .iter()
            .enumerate()
            .filter(|(index, _)| !agg.keys.contains(index))
            .map(|(_, (expr, slot))| Ok((*slot, eval(expr, &row, ctx)?)))
            .collect::<Result<Vec<_>, ExecError>>()?;
        for (slot, value) in values {
            row[slot] = value;
        }
        let mut found = self.order_of(ctx, row)?;
        // Read by now: a collected list would be in the row twice, and copied with it.
        if let Some((_, row)) = &mut found {
            for spec in &agg.aggs {
                if self.plan.items.iter().all(|(_, slot)| *slot != spec.slot) {
                    row[spec.slot] = Val::Null;
                }
            }
        }
        Ok(found)
    }

    fn order_of(
        &self,
        ctx: &Context<'_, '_>,
        row: Row,
    ) -> Result<Option<(Vec<Val>, Row)>, ExecError> {
        if let Some(test) = &self.plan.where_ {
            if !predicate(test, &row, ctx)? {
                return Ok(None);
            }
        }
        let order = self
            .plan
            .order
            .iter()
            .map(|(expr, _)| eval(expr, &row, ctx))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Some((order, row)))
    }

    pub(super) fn finish(mut self, ctx: &Context<'_, '_>) -> Result<Rows, ExecError> {
        let lists = self.plan.aggregate.as_ref().is_some_and(|agg| {
            agg.aggs.iter().any(|spec| {
                matches!(
                    initial(&spec.func),
                    AggState::Collect(_) | AggState::Discrete(_) | AggState::Stdev(_)
                )
            })
        });
        let mut out = std::mem::take(&mut self.out);
        self.finish_groups(ctx, &mut out)
            .map_err(|error| match error {
                ExecError::MemoryLimit { limit, attempted } if lists && spill::enabled() => {
                    ExecError::ListTooLarge { limit, attempted }
                }
                error => error,
            })?;
        out.finish(ctx, self.skip)
    }

    /// Turns the groups and the rows a DISTINCT deferred into output rows.
    fn finish_groups(&mut self, ctx: &Context<'_, '_>, out: &mut Sorter) -> Result<(), ExecError> {
        if self.spilled.is_some() {
            self.spill(ctx)?;
            let mut spilled = self.spilled.take().expect("spilled");
            spilled.close()?;
            // Partitions come in hash order.
            out.unordered = true;
            for runs in std::mem::take(&mut spilled.runs) {
                self.merge_partition(ctx, runs, 0, out)?;
            }
            ctx.budget.release(spilled.buffers);
            return Ok(());
        }
        let Some(agg) = &self.plan.aggregate else {
            return Ok(());
        };
        if self.group_list.is_empty() && agg.keys.is_empty() {
            self.group_list.push(Group {
                key: vec![],
                first: 0,
                states: agg.aggs.iter().map(|spec| initial(&spec.func)).collect(),
                seen: vec![],
            });
        }
        self.groups = HashMap::new();
        // Groups give their memory back as they become rows, so both need not fit: the values
        // move, so first the group gives back, then the row takes.
        let share = self.held / self.group_list.len().max(1);
        for group in std::mem::take(&mut self.group_list) {
            let row = self.group_row(ctx, group.key, group.states)?;
            ctx.budget.release(share);
            if let Some((order, row)) = row {
                out.push(ctx, (order, group.first, row))?;
            }
        }
        self.held = 0;
        Ok(())
    }

    /// Merges one spill partition inside the budget, splitting it again by another hash
    /// seed while it looks too large to hold.
    fn merge_partition(
        &self,
        ctx: &Context<'_, '_>,
        runs: Vec<spill::Run>,
        level: u32,
        out: &mut Sorter,
    ) -> Result<(), ExecError> {
        let bytes: u64 = runs.iter().map(spill::Run::bytes).sum();
        if bytes == 0 {
            return Ok(());
        }
        // The groups need the room more than final rows, which can wait on disk.
        if out.bytes >= min_spill(ctx) && bytes.saturating_mul(6) > ctx.budget.remaining() as u64 {
            out.spill(ctx)?;
        }
        let buffers = spill::PARTITIONS * spill::BUFFER;
        let remaining = ctx.budget.remaining();
        // Split again while it helps: too large to hold, and room for the split's buffers.
        if level < spill::MAX_LEVEL
            && bytes.saturating_mul(3) > (remaining / 2) as u64
            && remaining > 2 * buffers
        {
            ctx.budget.retain(buffers)?;
            let mut split = Spilled {
                runs: (0..spill::PARTITIONS).map(|_| vec![]).collect(),
                writers: (0..spill::PARTITIONS).map(|_| None).collect(),
                buffers,
            };
            let written = (|| {
                for run in &runs {
                    let mut input = run.reader()?;
                    while let Some(record) = input.next_record()? {
                        ctx.budget.tick()?;
                        let key = Key(spill::Cursor(&record).vals()?);
                        split
                            .writer(spill::partition(&key, level + 1))?
                            .record(|out| out.extend_from_slice(&record))?;
                    }
                }
                split.close()
            })();
            drop(runs);
            ctx.budget.release(buffers);
            written?;
            for part in split.runs {
                self.merge_partition(ctx, part, level + 1, out)?;
            }
            return Ok(());
        }
        // Give back the partition's groups, not the final rows kept from them.
        let _scope = ctx.budget.scope();
        let (before, kept) = (ctx.budget.retained(), out.bytes);
        let merged = self.merge_runs(ctx, &runs, out);
        let grown = ctx.budget.retained() as i128 - before as i128;
        let groups = grown - (out.bytes as i128 - kept as i128);
        ctx.budget.release(groups.max(0) as usize);
        merged
    }

    fn merge_runs(
        &self,
        ctx: &Context<'_, '_>,
        runs: &[spill::Run],
        out: &mut Sorter,
    ) -> Result<(), ExecError> {
        let before = ctx.budget.retained();
        let mut groups: HashMap<Key, usize> = HashMap::new();
        let mut list: Vec<Group> = vec![];
        let mut rows: HashMap<Key, Option<(u64, Row)>> = HashMap::new();
        // Records are read in write order, so a key's partials fold in row order.
        for run in runs {
            let mut input = run.reader()?;
            loop {
                let reading = ctx.budget.scope();
                ctx.budget.charge(input.next_bytes()?)?;
                let Some(record) = input.next_record()? else {
                    break;
                };
                drop(reading);
                ctx.budget.tick()?;
                let mut cursor = spill::Cursor(&record);
                let key = Key(cursor.vals()?);
                let first = cursor.u64()?;
                let Some(_) = &self.plan.aggregate else {
                    if rows.contains_key(&key) {
                        continue;
                    }
                    ctx.budget
                        .retain(record.len().saturating_mul(2).saturating_add(128))?;
                    let row = if cursor.u8()? == 0 {
                        None
                    } else {
                        Some((first, cursor.vals()?))
                    };
                    rows.insert(key, row);
                    continue;
                };
                let (states, seen) = decode_states(&mut cursor)?;
                match groups.get(&key) {
                    None => {
                        ctx.budget
                            .retain(record.len().saturating_mul(2).saturating_add(128))?;
                        let seen = seen
                            .into_iter()
                            .map(|set| {
                                set.map(|set| set.into_iter().map(|v| Key(vec![v])).collect())
                            })
                            .collect();
                        list.push(Group {
                            key: key.0.clone(),
                            first,
                            states,
                            seen,
                        });
                        groups.insert(key, list.len() - 1);
                    }
                    Some(&index) => {
                        // Only while it is folded in; what stays is charged by the fold.
                        let _scope = ctx.budget.scope();
                        ctx.budget.charge(record.len())?;
                        let group = &mut list[index];
                        group.first = group.first.min(first);
                        for (((state, mine), incoming), seen) in group
                            .states
                            .iter_mut()
                            .zip(&mut group.seen)
                            .zip(states)
                            .zip(seen)
                        {
                            let Some(mine) = mine else {
                                merge_state(state, incoming, ctx.budget)?;
                                continue;
                            };
                            // A DISTINCT aggregate replays the values it has not seen; a
                            // collect keeps its first-seen order.
                            let values = match incoming {
                                AggState::Collect(items) => items,
                                _ => seen.unwrap_or_default(),
                            };
                            for value in values {
                                let key = Key(vec![value]);
                                if mine.insert(key.clone()) {
                                    update(state, key.0.into_iter().next().expect("one"), ctx)?;
                                }
                            }
                        }
                    }
                }
            }
        }
        if self.plan.aggregate.is_some() {
            let share = ctx.budget.retained().saturating_sub(before) / list.len().max(1);
            for group in list {
                let row = self.group_row(ctx, group.key, group.states)?;
                ctx.budget.release(share);
                if let Some((order, row)) = row {
                    out.push(ctx, (order, group.first, row))?;
                }
            }
        } else {
            for (first, row) in rows.into_values().flatten() {
                if let Some((order, row)) = self.order_of(ctx, row)? {
                    out.push(ctx, (order, first, row))?;
                }
            }
        }
        Ok(())
    }
}

/// Folds a worker's DISTINCT aggregate in by replaying the values not seen yet; a collect
/// keeps its first-seen order.
fn merge_distinct(
    state: &mut AggState,
    mine: &mut HashSet<Key>,
    incoming: AggState,
    theirs: HashSet<Key>,
    ctx: &Context<'_, '_>,
) -> Result<(), ExecError> {
    let mut replay = |key: Key| -> Result<(), ExecError> {
        ctx.budget.tick()?;
        if mine.contains(&key) {
            return Ok(());
        }
        ctx.budget.retain(key.0[0].bytes())?;
        let value = key.0[0].clone();
        mine.insert(key);
        update(state, value, ctx)
    };
    match incoming {
        AggState::Collect(items) => {
            drop(theirs);
            items.into_iter().try_for_each(|v| replay(Key(vec![v])))
        }
        _ => theirs.into_iter().try_for_each(replay),
    }
}

fn merge_state(
    state: &mut AggState,
    incoming: AggState,
    budget: &Budget<'_>,
) -> Result<(), ExecError> {
    match (state, incoming) {
        (AggState::Count(a), AggState::Count(b)) => *a += b,
        (
            AggState::Sum { int, float, floats },
            AggState::Sum {
                int: i2,
                float: f2,
                floats: fl2,
            },
        ) => {
            if !*floats && !fl2 {
                *int += i2;
            } else {
                let mine = if *floats { *float } else { *int as f64 };
                *float = mine + if fl2 { f2 } else { i2 as f64 };
                *floats = true;
            }
        }
        (AggState::Avg { sum, n }, AggState::Avg { sum: s2, n: n2 }) => {
            *sum += s2;
            *n += n2;
        }
        (AggState::Min(a), AggState::Min(b)) => {
            if let Some(b) = b {
                if a.as_ref().is_none_or(|x| val::sort_cmp(&b, x).is_lt()) {
                    keep_one(a, b, budget)?;
                }
            }
        }
        (AggState::Max(a), AggState::Max(b)) => {
            if let Some(b) = b {
                if a.as_ref().is_none_or(|x| val::sort_cmp(&b, x).is_gt()) {
                    keep_one(a, b, budget)?;
                }
            }
        }
        (AggState::Collect(a), AggState::Collect(b))
        | (AggState::Discrete(a), AggState::Discrete(b)) => {
            let growth = merge_capacity_bytes(a, b.len());
            budget.retain(
                b.iter()
                    .map(Val::bytes)
                    .sum::<usize>()
                    .saturating_add(growth),
            )?;
            a.extend(b);
            budget.release(growth);
        }
        (AggState::Stdev(a), AggState::Stdev(b)) => {
            let growth = merge_capacity_bytes(a, b.len());
            budget.retain(
                b.len()
                    .saturating_mul(std::mem::size_of::<f64>())
                    .saturating_add(growth),
            )?;
            a.extend(b);
            budget.release(growth);
        }
        _ => unreachable!("merged states come from the same aggregate"),
    }
    Ok(())
}

/// The value a `min` or `max` holds from now on. Its text or list is retained; the value itself is
/// part of its group.
fn keep_one(held: &mut Option<Val>, value: Val, budget: &Budget<'_>) -> Result<(), ExecError> {
    let payload = |v: &Val| v.bytes() - std::mem::size_of::<Val>();
    let old = held.take().map_or(0, |old| payload(&old));
    budget.release(old);
    budget.retain(payload(&value))?;
    *held = Some(value);
    Ok(())
}

// A Vec extension can grow geometrically; account the replacement buffer
// before extending while the workers' original buffers remain retained. The caller
// gives it back once the old buffer is gone.
fn merge_capacity_bytes<T>(values: &Vec<T>, additional: usize) -> usize {
    let length = values.len().saturating_add(additional);
    if length <= values.capacity() {
        0
    } else {
        length
            .max(4)
            .saturating_mul(2)
            .saturating_mul(std::mem::size_of::<T>())
    }
}

fn initial(func: &str) -> AggState {
    match func {
        "count" => AggState::Count(0),
        "sum" => AggState::Sum {
            int: 0,
            float: 0.0,
            floats: false,
        },
        "avg" => AggState::Avg { sum: 0.0, n: 0 },
        "min" => AggState::Min(None),
        "max" => AggState::Max(None),
        "collect" => AggState::Collect(vec![]),
        "percentiledisc" => AggState::Discrete(vec![]),
        _ => AggState::Stdev(vec![]),
    }
}

fn update(state: &mut AggState, value: Val, ctx: &Context<'_, '_>) -> Result<(), ExecError> {
    let number = |v: &Val| match v {
        Val::Int(i) => Ok(*i as f64),
        Val::Float(f) => Ok(*f),
        other => Err(ExecError::statement(
            TYPE,
            format!("numeric aggregate does not accept {}", other.type_name()),
        )),
    };
    match state {
        AggState::Count(n) => *n += 1,
        AggState::Sum { int, float, floats } => match value {
            Val::Int(i) if !*floats => *int += i128::from(i),
            other => {
                if !*floats {
                    *float = *int as f64;
                    *floats = true;
                }
                *float += number(&other)?;
            }
        },
        AggState::Avg { sum, n } => {
            *sum += number(&value)?;
            *n += 1;
        }
        AggState::Min(current) => {
            if current
                .as_ref()
                .is_none_or(|c| val::sort_cmp(&value, c).is_lt())
            {
                keep_one(current, value, ctx.budget)?;
            }
        }
        AggState::Max(current) => {
            if current
                .as_ref()
                .is_none_or(|c| val::sort_cmp(&value, c).is_gt())
            {
                keep_one(current, value, ctx.budget)?;
            }
        }
        AggState::Collect(items) => {
            ctx.budget.retain(value.bytes())?;
            items.push(value);
        }
        AggState::Discrete(items) => {
            number(&value)?;
            ctx.budget
                .retain(value.bytes().saturating_add(merge_capacity_bytes(items, 1)))?;
            items.push(value);
        }
        AggState::Stdev(items) => {
            ctx.budget.retain(8)?;
            items.push(number(&value)?);
        }
    }
    Ok(())
}

/// Folds one key's partial aggregate from a hybrid fragment (rule 7) into a group: the same
/// result as folding each of the key's rows. A null partial (no value for the key, or an
/// unmatched OPTIONAL row) adds nothing.
fn fold_partial(
    state: &mut AggState,
    seen: &mut Option<HashSet<Key>>,
    kind: Partial,
    value: Val,
    ctx: &Context<'_, '_>,
) -> Result<(), ExecError> {
    let bad = || ExecError::Semantic("malformed partial aggregate".into());
    match (kind, value) {
        (_, Val::Null) => {}
        (Partial::Count, Val::Int(n)) => match state {
            AggState::Count(c) => *c += n,
            _ => return Err(bad()),
        },
        (Partial::Value, value) => update(state, value, ctx)?,
        (Partial::Avg, Val::List(pair)) => match (state, pair.as_slice()) {
            (AggState::Avg { sum, n }, [s, Val::Int(c)]) => {
                *sum += match s {
                    Val::Int(i) => *i as f64,
                    Val::Float(f) => *f,
                    _ => return Err(bad()),
                };
                *n += c;
            }
            _ => return Err(bad()),
        },
        (Partial::Distinct, Val::List(items)) => {
            let seen = seen.as_mut().ok_or_else(bad)?;
            for item in items {
                if item.is_null() {
                    continue;
                }
                let key = Key(vec![item]);
                if seen.contains(&key) {
                    continue;
                }
                ctx.budget.retain(key.0[0].bytes())?;
                let value = key.0[0].clone();
                seen.insert(key);
                update(state, value, ctx)?;
            }
        }
        _ => return Err(bad()),
    }
    Ok(())
}

fn result(state: AggState, spec: &AggSpec, ctx: &Context<'_, '_>) -> Result<Val, ExecError> {
    Ok(match state {
        AggState::Count(n) => Val::Int(n),
        AggState::Sum { int, float, floats } => {
            if floats {
                Val::Float(float)
            } else {
                Val::Int(
                    i64::try_from(int)
                        .map_err(|_| ExecError::statement(ARITHMETIC, "integer overflow in sum"))?,
                )
            }
        }
        AggState::Avg { sum, n } => {
            if n == 0 {
                Val::Null
            } else {
                Val::Float(sum / n as f64)
            }
        }
        AggState::Min(v) | AggState::Max(v) => v.unwrap_or(Val::Null),
        AggState::Collect(items) => Val::List(items.into()),
        AggState::Discrete(mut items) => {
            let fraction = percentile_fraction(spec, ctx)?;
            if items.is_empty() {
                return Ok(Val::Null);
            }
            // Sort original values so large integers and mixed numeric types
            // retain both their exact ordering and the selected input's type.
            items.sort_unstable_by(discrete_cmp);
            let index = ((fraction * items.len() as f64).ceil() as usize).saturating_sub(1);
            items.swap_remove(index.min(items.len() - 1))
        }
        AggState::Stdev(mut items) => match spec.func.as_str() {
            "percentilecont" => {
                let fraction = percentile_fraction(spec, ctx)?;
                if items.is_empty() {
                    return Ok(Val::Null);
                }
                items.sort_unstable_by(f64::total_cmp);
                let position = fraction * (items.len() - 1) as f64;
                let (low, high) = (position.floor() as usize, position.ceil() as usize);
                Val::Float(items[low] + (items[high] - items[low]) * (position - low as f64))
            }
            func => {
                // Welford: a sum divided at the end rounds, and equal values got a deviation.
                let (mut n, mut mean, mut squares) = (0.0, 0.0, 0.0);
                for x in items {
                    n += 1.0;
                    let delta = x - mean;
                    mean += delta / n;
                    squares += delta * (x - mean);
                }
                match n {
                    0.0 => Val::Null,
                    1.0 => Val::Float(0.0),
                    _ => Val::Float((squares / if func == "stdev" { n - 1.0 } else { n }).sqrt()),
                }
            }
        },
    })
}

// Equal numeric values need a deterministic representative regardless of
// input order or parallel merge: integers precede floats, then IEEE total order.
fn discrete_cmp(a: &Val, b: &Val) -> std::cmp::Ordering {
    val::sort_cmp(a, b).then_with(|| match (a, b) {
        (Val::Int(_), Val::Float(_)) => std::cmp::Ordering::Less,
        (Val::Float(_), Val::Int(_)) => std::cmp::Ordering::Greater,
        (Val::Float(a), Val::Float(b)) => a.total_cmp(b),
        _ => std::cmp::Ordering::Equal,
    })
}

fn percentile_fraction(spec: &AggSpec, ctx: &Context<'_, '_>) -> Result<f64, ExecError> {
    let fraction = match spec
        .fraction
        .as_ref()
        .map(|e| eval::constant(e, ctx))
        .transpose()?
    {
        Some(Value::Int(i)) => i as f64,
        Some(Value::Float(f)) => f,
        _ => return Err(ExecError::statement(TYPE, "percentile needs a number")),
    };
    if !(0.0..=1.0).contains(&fraction) {
        return Err(ExecError::statement(
            ARGUMENT,
            "percentile must be between 0.0 and 1.0",
        ));
    }
    Ok(fraction)
}

// -- matching ------------------------------------------------------------------

/// A stored label no node of which this reader can see: its table scope refuses every
/// source-table set the label's node ACLs ever named (`Txn::label_hidden`). Decided from
/// metadata, so a blocked label is never scanned node by node.
fn label_hidden(ctx: &Context<'_, '_>, label: &str) -> Result<bool, Flow> {
    let Some(policy) = ctx.visibility.filter(|p| p.tables_engaged()) else {
        return Ok(false);
    };
    let Some(ty) = ctx.catalog.node_type(label) else {
        return Ok(false);
    };
    Ok(ctx
        .txn
        .label_hidden(ty.id, |tables| policy.reads_tables(tables))?)
}

/// A pattern with an unbound node of a hidden label matches nothing. `false` also when an
/// expression evaluated on the way to that node could fail: a label with nothing in it and one
/// whose nodes are hidden another way must not differ in whether it does.
fn match_hidden(ctx: &Context<'_, '_>, steps: &[Step]) -> Result<bool, Flow> {
    if ctx.visibility.is_none_or(|p| !p.tables_engaged()) {
        return Ok(false);
    }
    let mut nodes = vec![];
    for step in steps {
        let (node, rel_props, anchor) = match &step.kind {
            StepKind::Anchor(node) => (node, [].as_slice(), true),
            StepKind::Expand(expand) => (&expand.to, expand.rel_props.as_slice(), false),
            StepKind::Path { .. } => continue,
            StepKind::Shortest(_) => return Ok(false),
        };
        nodes.push(node.slot);
        let safe = |e: &Expr| safe_value(ctx, &nodes, e);
        if !node.bound {
            for label in &node.labels {
                if label_hidden(ctx, label)? {
                    return Ok(!anchor || node.access.values().into_iter().all(safe));
                }
            }
        }
        if !node.props.iter().chain(rel_props).all(|(_, e)| safe(e))
            || !step.filters.iter().all(|test| safe_test(ctx, &nodes, test))
        {
            return Ok(false);
        }
        if let StepKind::Expand(expand) = &step.kind {
            nodes.extend(expand.length.is_none().then_some(expand.rel));
        }
    }
    Ok(false)
}

/// Whether evaluating `e` cannot fail in a transaction that wrote nothing. `element` tells the
/// variables that are null, a node or a relationship.
pub(super) fn cannot_fail(e: &Expr, element: &dyn Fn(&str) -> bool) -> bool {
    match e {
        Expr::Param(_) | Expr::Literal(_) | Expr::Var(_) => true,
        Expr::Prop(base, _) => matches!(base.as_ref(), Expr::Var(v) if element(v)),
        Expr::Call { name, args, .. } => {
            name == "coalesce" && args.iter().all(|e| cannot_fail(e, element))
        }
        _ => false,
    }
}

/// Whether evaluating `e` cannot fail: a value given, or a property of one of the `elements`.
fn safe_value(ctx: &Context<'_, '_>, elements: &[usize], e: &Expr) -> bool {
    match e {
        Expr::Param(_) | Expr::Literal(_) | Expr::Var(_) => true,
        Expr::Prop(base, _) => {
            matches!(base.as_ref(), Expr::Var(v) if ctx.vars.slot(v).is_some_and(|s| elements.contains(&s)))
        }
        Expr::List(items) => items.iter().all(|e| safe_value(ctx, elements, e)),
        _ => false,
    }
}

/// The same of a condition.
fn safe_test(ctx: &Context<'_, '_>, elements: &[usize], e: &Expr) -> bool {
    let value = |e: &Expr| safe_value(ctx, elements, e);
    match e {
        Expr::Cmp(a, _, b) => value(a) && value(b),
        Expr::Text(a, op, b) => *op != TextOp::Regex && value(a) && value(b),
        Expr::IsNull(e, _) => value(e),
        Expr::In(a, b) => {
            let list = match b.as_ref() {
                Expr::List(_) => value(b),
                Expr::Literal(list) => matches!(list, Value::List(_)),
                Expr::Param(name) => matches!(ctx.params.get(name), Some(Value::List(_))),
                _ => false,
            };
            list && value(a)
        }
        Expr::And(a, b) | Expr::Or(a, b) | Expr::Xor(a, b) => {
            safe_test(ctx, elements, a) && safe_test(ctx, elements, b)
        }
        Expr::Not(e) => safe_test(ctx, elements, e),
        _ => false,
    }
}

pub(super) fn run_match(
    ctx: &Context<'_, '_>,
    plan: &MatchPlan,
    row: Row,
    emit: &mut Emit<'_>,
) -> Result<(), Flow> {
    let mut pre = true;
    for test in &plan.pre {
        if !predicate(test, &row, ctx)? {
            pre = false;
            break;
        }
    }
    if !plan.optional {
        return if pre && !match_hidden(ctx, &plan.steps)? {
            match_steps(ctx, plan, row, emit)
        } else {
            Ok(())
        };
    }
    let mut found = false;
    if pre {
        match_steps(ctx, plan, row.clone(), &mut |row| {
            found = true;
            emit(row)
        })?;
    }
    if !found {
        let mut row = row;
        for slot in &plan.binds {
            row[*slot] = Val::Null;
        }
        emit(row)?;
    }
    Ok(())
}

/// Every step of a `MATCH`, for one row.
fn match_steps(
    ctx: &Context<'_, '_>,
    plan: &MatchPlan,
    row: Row,
    emit: &mut Emit<'_>,
) -> Result<(), Flow> {
    match super::meet::run(ctx, plan, row, emit)? {
        Some(row) => steps(ctx, &plan.steps, row, emit),
        None => Ok(()),
    }
}

/// The steps `range` of a `MATCH` that is not optional, for a row the steps before went through.
pub(super) fn match_to(
    ctx: &Context<'_, '_>,
    plan: &MatchPlan,
    range: std::ops::Range<usize>,
    row: Row,
    emit: &mut Emit<'_>,
) -> Result<(), Flow> {
    if range.start == 0 {
        for test in &plan.pre {
            if !predicate(test, &row, ctx)? {
                return Ok(());
            }
        }
        if match_hidden(ctx, &plan.steps)? {
            return Ok(());
        }
    }
    steps(ctx, &plan.steps[range], row, emit)
}

/// The rest of such a `MATCH`.
pub(super) fn match_from(
    ctx: &Context<'_, '_>,
    plan: &MatchPlan,
    from: usize,
    row: Row,
    emit: &mut Emit<'_>,
) -> Result<(), Flow> {
    steps(ctx, &plan.steps[from..], row, emit)
}

pub(super) fn filters_pass(
    ctx: &Context<'_, '_>,
    filters: &[Expr],
    row: &[Val],
) -> Result<bool, ExecError> {
    for test in filters {
        if !predicate(test, row, ctx)? {
            return Ok(false);
        }
    }
    Ok(true)
}

pub(super) fn steps(
    ctx: &Context<'_, '_>,
    list: &[Step],
    row: Row,
    emit: &mut Emit<'_>,
) -> Result<(), Flow> {
    let Some((step, rest)) = list.split_first() else {
        return emit(row);
    };
    if let StepKind::Anchor(node) = &step.kind {
        if scan_relationship_index(ctx, node, step, rest, &row, emit)? {
            return Ok(());
        }
        if let Some(scan) = edge_scan(ctx, node, step, rest) {
            return scan_edges(ctx, node, scan, row, rest, emit);
        }
    }
    let filters = &step.filters;
    let mut next = |row: Row| -> Result<(), Flow> {
        if filters_pass(ctx, filters, &row)? {
            steps(ctx, rest, row, emit)
        } else {
            Ok(())
        }
    };
    match &step.kind {
        // The anchor tests the step's filters on its own row before copying it.
        StepKind::Anchor(node) => anchor(ctx, node, &step.filters, row, None, &mut |row| {
            steps(ctx, rest, row, emit)
        }),
        StepKind::Expand(expand) => match super::onward::follow(ctx, expand, rest.len()) {
            None => expand_from(ctx, expand, filters, row, None, &mut |row| {
                steps(ctx, rest, row, emit)
            }),
            Some(on) => expand_from(ctx, expand, filters, row, Some(&on), &mut |row| {
                if on.whole.get() {
                    return emit(row);
                }
                steps(ctx, rest, row, &mut |row| {
                    on.note(&row);
                    emit(row)
                })
            }),
        },
        StepKind::Shortest(shortest) => super::shortest::step(ctx, shortest, row, &mut next),
        StepKind::Path { slot, nodes, rels } => {
            let mut ids = vec![];
            for node in nodes {
                match &row[*node] {
                    Val::Node(id) => ids.push(*id),
                    _ => return Ok(()),
                }
            }
            let rels: Vec<Val> = rels.iter().map(|slot| row[*slot].clone()).collect();
            let path = eval::path(&ids, &rels)?;
            let mut row = row;
            row[*slot] = path;
            next(row)
        }
    }
}

/// What a property index is asked for one row.
enum Lookup<'p> {
    Eq(&'p str, Value),
    Has(&'p str, Value),
    Range(&'p str, Option<Value>, Option<Value>),
    /// Asked for a node, relationship or path, which no index holds.
    Entity,
}

impl<'p> Lookup<'p> {
    /// `None` when `access` compares with null, which no node passes.
    fn new(
        ctx: &Context<'_, '_>,
        access: &'p Access,
        row: &[Val],
    ) -> Result<Option<Self>, ExecError> {
        let mut entity = false;
        let mut value = |e: &Expr| match eval(e, row, ctx)? {
            found if found.has_entity() => {
                entity = true;
                Ok(Value::Bool(false))
            }
            found => found.into_value(),
        };
        let lookup = match access {
            Access::IndexEq(field, e) => Lookup::Eq(field, value(e)?),
            Access::IndexHas(field, e) => Lookup::Has(field, value(e)?),
            Access::IndexRange {
                field,
                lower,
                upper,
            } => {
                let mut bound = |b: &Option<(Expr, bool)>| b.as_ref().map(|(e, _)| value(e));
                Lookup::Range(field, bound(lower).transpose()?, bound(upper).transpose()?)
            }
            _ => unreachable!("not an index lookup"),
        };
        Ok(match &lookup {
            _ if entity => Some(Lookup::Entity),
            Lookup::Eq(_, Value::Null) | Lookup::Has(_, Value::Null) => None,
            Lookup::Range(_, Some(Value::Null), _) | Lookup::Range(_, _, Some(Value::Null)) => None,
            _ => Some(lookup),
        })
    }

    /// `false`, without a visit, when no ready index can answer.
    fn visit(
        &self,
        ctx: &Context<'_, '_>,
        ty: &brainwire_core::schema::NodeType,
        visit: &mut dyn FnMut(NodeId) -> Result<(), Flow>,
    ) -> Result<bool, Flow> {
        match self {
            Lookup::Entity => Ok(false),
            Lookup::Eq(field, value) => {
                store::visit_by_indexed_property(ctx.txn, ty, field, value, visit)
            }
            Lookup::Has(field, value) => {
                store::visit_by_list_element(ctx.txn, ty, field, value, visit)
            }
            Lookup::Range(field, lower, upper) => {
                let (lower, upper) = (lower.as_ref(), upper.as_ref());
                store::visit_index_range(ctx.txn, ty, field, lower, upper, None, visit)
            }
        }
    }
}

/// Whether the index of `node`, asked for a constant, cannot answer or names more nodes than
/// `most` says of how many the label has. Counts no further than that. For a page of `page`
/// rows (0: not a page) the last of them must also be among the label's first nodes: a value
/// is named in id order, and one that only the newest nodes hold ends a walk in order last.
pub(super) fn wide_lookup(
    ctx: &Context<'_, '_>,
    node: &NodeStep,
    page: u64,
    most: impl FnOnce(u64) -> u64,
) -> Result<bool, ExecError> {
    let constant = |e: &Expr| matches!(e, Expr::Param(_) | Expr::Literal(_));
    let bound = |b: &Option<(Expr, bool)>| b.as_ref().is_none_or(|(e, _)| constant(e));
    match &node.access {
        Access::IndexEq(_, e) | Access::IndexHas(_, e) if constant(e) => {}
        Access::IndexRange { lower, upper, .. } if bound(lower) && bound(upper) => {}
        _ => return Ok(false),
    }
    let [label] = node.labels.as_slice() else {
        return Ok(false);
    };
    let (Some(ty), Some(counts)) = (ctx.catalog.node_type(label), ctx.txn.counts()?) else {
        return Ok(false);
    };
    let Some(lookup) = Lookup::new(ctx, &node.access, &[])? else {
        return Ok(false);
    };
    let most = most(counts.nodes.get(&ty.id).copied().unwrap_or(0));
    let (mut seen, mut early) = (0, true);
    let counted = lookup.visit(ctx, ty, &mut |id| {
        ctx.budget.tick()?;
        seen += 1;
        if seen == page {
            early = id.seq() <= most.saturating_mul(2);
        }
        if seen > most || !early {
            return Err(Flow::Stop);
        }
        Ok(())
    });
    match counted {
        Ok(answered) => Ok(!answered),
        Err(Flow::Stop) => Ok(early),
        Err(Flow::Error(error)) => Err(error),
    }
}

/// Whether the label read in entity id order fills the page of `projection` before the index of
/// `node` has named all its nodes. With `m` of `n` nodes named, a page of `k` rows reads about
/// `k * n / m` nodes in order: fewer than `m` when `m * m > k * n`.
/// Asked only for a list, which had no index before: a value or a range is often a run of ids
/// (the newest rows), and the walk passes the nodes of every other label too.
pub(super) fn label_first(
    ctx: &Context<'_, '_>,
    node: &NodeStep,
    projection: &ProjectPlan,
) -> bool {
    let rows = |e: &Option<Expr>| e.as_ref().map_or(Ok(0), |e| eval::limit(e, ctx));
    let (Ok(skip), Ok(limit)) = (rows(&projection.skip), rows(&projection.limit)) else {
        return false; // raised where the page is cut
    };
    let page = skip.saturating_add(limit) as u64;
    let most = |nodes: u64| page.saturating_mul(nodes).isqrt();
    wide_lookup(ctx, node, page, most).unwrap_or(false)
}

/// Probe only when an index supplies a conservative set of physical edges.
fn scan_relationship_index(
    ctx: &Context<'_, '_>,
    node: &NodeStep,
    anchor_step: &Step,
    rest: &[Step],
    row: &[Val],
    emit: &mut Emit<'_>,
) -> Result<bool, Flow> {
    if !ctx.txn.database().has_relationship_index_format()
        || ctx.partition.is_some()
        || node.bound
        || !matches!(node.access, Access::Scan)
        || !node.props.is_empty()
        || !anchor_step.filters.is_empty()
    {
        return Ok(false);
    }
    let Some((expand_step, after)) = rest.split_first() else {
        return Ok(false);
    };
    let StepKind::Expand(expand) = &expand_step.kind else {
        return Ok(false);
    };
    if expand.from != node.slot || expand.rel_bound || expand.to.bound || expand.length.is_some() {
        return Ok(false);
    }
    let [type_id] = expand.types.as_slice() else {
        return Ok(false);
    };
    let Some(ty) = ctx.catalog.edge_types.iter().find(|ty| ty.id == *type_id) else {
        return Ok(false);
    };
    let constant = |expr: &Expr| matches!(expr, Expr::Param(_) | Expr::Literal(_));
    let ready = |field: &str| {
        ty.property_indexes
            .iter()
            .any(|idx| idx.property == field && idx.state == RelationshipIndexState::Ready)
    };
    let from_pattern = expand.rel_props.iter().find_map(|(field, expr)| {
        (ready(field) && constant(expr)).then_some((field.as_str(), CmpOp::Eq, expr))
    });
    fn relationship_property<'e>(expr: &'e Expr, vars: &Vars, slot: usize) -> Option<&'e str> {
        match expr {
            Expr::Prop(base, field) if matches!(base.as_ref(), Expr::Var(name) if vars.slot(name) == Some(slot)) => {
                Some(field.as_str())
            }
            _ => None,
        }
    }
    let filters = || {
        expand_step.filters.iter().filter_map(|filter| {
            let Expr::Cmp(left, op, right) = filter else {
                return None;
            };
            if *op == CmpOp::Ne {
                return None;
            }
            if let Some(field) = relationship_property(left, ctx.vars, expand.rel)
                .filter(|field| ready(field) && constant(right))
            {
                return Some((field, *op, right.as_ref()));
            }
            let field = relationship_property(right, ctx.vars, expand.rel)
                .filter(|field| ready(field) && constant(left))?;
            let reversed = match op {
                CmpOp::Eq => CmpOp::Eq,
                CmpOp::Lt => CmpOp::Gt,
                CmpOp::Le => CmpOp::Ge,
                CmpOp::Gt => CmpOp::Lt,
                CmpOp::Ge => CmpOp::Le,
                CmpOp::Ne => return None,
            };
            Some((field, reversed, left.as_ref()))
        })
    };
    let Some((field, op, expr)) = from_pattern.or_else(|| filters().next()) else {
        return Ok(false);
    };
    let _scope = ctx.budget.scope();
    // The one copy of the row at a time below, hidden candidate or not.
    ctx.budget.row(row)?;
    let value = eval(expr, row, ctx)?.into_value()?;
    let mut equality = None;
    let mut lower = None;
    let mut upper = None;
    match op {
        CmpOp::Eq => equality = Some(value),
        CmpOp::Gt | CmpOp::Ge => {
            lower = Some(value);
            if let Some((_, _, expr)) = filters().find(|(candidate, op, _)| {
                *candidate == field && matches!(op, CmpOp::Lt | CmpOp::Le)
            }) {
                upper = Some(eval(expr, row, ctx)?.into_value()?);
            }
        }
        CmpOp::Lt | CmpOp::Le => {
            upper = Some(value);
            if let Some((_, _, expr)) = filters().find(|(candidate, op, _)| {
                *candidate == field && matches!(op, CmpOp::Gt | CmpOp::Ge)
            }) {
                lower = Some(eval(expr, row, ctx)?.into_value()?);
            }
        }
        CmpOp::Ne => return Ok(false),
    }
    store::visit_relationship_index::<Flow>(
        ctx.txn,
        ty,
        field,
        equality.as_ref(),
        lower.as_ref(),
        upper.as_ref(),
        |(source, edge_type, target, id)| {
            ctx.budget.tick()?;
            let mut orientation = |from, other, cf| {
                let _scope = ctx.budget.scope();
                ctx.budget.charge(16)?;
                let mut row = row.to_vec();
                row[node.slot] = Val::Node(from);
                if !node_ok(ctx, node, from, &row)? {
                    return Ok(());
                }
                let edge = EdgeRef {
                    edge_type,
                    other,
                    id,
                };
                let filters = &expand_step.filters;
                try_edge(
                    ctx,
                    expand,
                    filters,
                    &mut row,
                    from,
                    edge,
                    cf,
                    None,
                    &mut |row| steps(ctx, after, row, emit),
                )
            };
            if matches!(expand.direction, Direction::Out | Direction::Both) {
                orientation(source, target, Cf::Out)?;
            }
            if expand.direction == Direction::In
                || (expand.direction == Direction::Both && source != target)
            {
                orientation(target, source, Cf::In)?;
            }
            Ok(())
        },
    )
}

/// A directional expansion can stream adjacency across owner label ranges
/// instead of visiting every node and seeking each one's edges.
fn edge_scan<'s>(
    ctx: &Context<'_, '_>,
    node: &NodeStep,
    step: &Step,
    rest: &'s [Step],
) -> Option<&'s Expand> {
    if node.bound
        || !matches!(node.access, Access::Scan)
        || node.labels.len() > 1
        || !node.props.is_empty()
        || !step.filters.is_empty()
    {
        return None;
    }
    match rest.first().map(|s| &s.kind) {
        Some(StepKind::Expand(expand))
            if expand.from == node.slot
                && expand.length.is_none()
                && !expand.rel_bound
                && expand.direction != Direction::Both
                // Rows come in key order: the order of the node-by-node expansion, but for
                // several types not named in id order (an unrestricted label scan always
                // read those in key order).
                && (!node.labels.is_empty() && ctx.visibility.is_none()
                    || expand.types.windows(2).all(|w| w[0].0 < w[1].0)) =>
        {
            Some(expand)
        }
        _ => None,
    }
}

fn scan_edges(
    ctx: &Context<'_, '_>,
    node: &NodeStep,
    expand: &Expand,
    mut row: Row,
    rest: &[Step],
    emit: &mut Emit<'_>,
) -> Result<(), Flow> {
    if expand.no_matching_types {
        return Ok(());
    }
    let cf = if expand.direction == Direction::Out {
        Cf::Out
    } else {
        Cf::In
    };
    let (expand_step, after) = rest.split_first().expect("expand step follows");
    // The owner of the last relationship, whether it is visible, and the reader that brings
    // its row along once the query was seen to read owners' properties.
    let mut current: Option<(NodeId, bool)> = None;
    let mut rows = None;
    let mut visit = |owner: NodeId, edge: EdgeRef, value: &[u8]| {
        let _scope = ctx.budget.scope();
        ctx.budget.charge(16)?;
        let visible = match current {
            Some((last, visible)) if last == owner => visible,
            _ => {
                let visible = ctx.visibility.is_none() || graph::owner_visible(ctx, owner)?;
                current = Some((owner, visible));
                if visible {
                    position(ctx, owner, &mut rows)?;
                }
                visible
            }
        };
        if !visible {
            return Ok(ctx.budget.tick()?);
        }
        if node.labels.is_empty() {
            ctx.budget.row(&row)?;
        }
        if cf == Cf::Out {
            graph::keep_edge_row(ctx, &relationship(owner, &edge, cf), value, false);
        }
        let row = &mut row;
        row[node.slot] = Val::Node(owner);
        let filters = &expand_step.filters;
        try_edge(
            ctx,
            expand,
            filters,
            row,
            owner,
            edge,
            cf,
            None,
            &mut |row| steps(ctx, after, row, emit),
        )
    };
    let partition = ctx.partition.filter(|(slot, _, _)| *slot == node.slot);
    if let Some(label) = node.labels.first() {
        let ty = ctx.catalog.node_type(label).expect("validated label");
        let (lo, hi) = owner_range(ty.id, partition)?;
        return store::visit_edges_in_range::<Flow>(ctx.txn, cf, lo, hi, &expand.types, visit);
    }
    // Keep the original anchor scan order and visit each label just once,
    // even when several signatures share an endpoint label.
    let owns = |ty: TypeId| {
        expand.types.is_empty()
            || ctx.catalog.edge_types.iter().any(|edge| {
                expand.types.contains(&edge.id)
                    && edge
                        .signatures
                        .iter()
                        .any(|&(source, target)| ty == if cf == Cf::Out { source } else { target })
            })
    };
    let mut visit_typed = |owner, edge: EdgeRef, value: &[u8]| {
        if expand.types.is_empty() || expand.types.contains(&edge.edge_type) {
            visit(owner, edge, value)
        } else {
            // Also check cancellation while skipping unrelated edges.
            ctx.budget.tick().map_err(Flow::from)
        }
    };
    for ty in ctx.catalog.node_types.iter().filter(|ty| owns(ty.id)) {
        if label_hidden(ctx, &ty.label)? {
            continue;
        }
        let (lo, hi) = owner_range(ty.id, partition)?;
        store::visit_edges_in_range::<Flow>(ctx.txn, cf, lo, hi, &[], &mut visit_typed)?;
    }
    Ok(())
}

/// The ids of one label, `[lo, hi)`, that fall in this worker's share of the scan.
fn owner_range(
    ty: TypeId,
    partition: Option<(usize, NodeId, NodeId)>,
) -> Result<(NodeId, NodeId), Flow> {
    let (lo, last) = NodeId::type_range(0, ty).map_err(GraphError::from)?;
    let hi = NodeId(last.0 + 1);
    Ok(match partition {
        Some((_, from, to)) => {
            let hi = hi.min(to);
            (lo.max(from).min(hi), hi)
        }
        None => (lo, hi),
    })
}

/// An edge scan moves on to `owner`: once a property of an earlier owner was read by a point
/// read, the owners' rows are read in id order beside the scan and kept while they are current.
fn position<'t, 'db>(
    ctx: &Context<'t, 'db>,
    owner: NodeId,
    rows: &mut Option<brainwire_store::txn::SortedReader<'t, 'db>>,
) -> Result<(), Flow> {
    let Some(cache) = ctx.cache else {
        return Ok(());
    };
    let wanted = cache.6.get().1;
    cache.6.set((Some(owner), wanted));
    if !wanted {
        return Ok(());
    }
    let reader = match rows {
        Some(reader) => reader,
        None => rows.insert(ctx.txn.sparse_reader(Cf::Node)?),
    };
    reader.with_get::<StoreError, _>(&owner.0.to_be_bytes(), |row| {
        let mut slot = cache.0.borrow_mut();
        match row.filter(|row| row.len() <= graph::KEPT_ROW_BYTES) {
            Some(row) => {
                let (id, kept) = slot.get_or_insert_with(|| (owner, vec![]));
                *id = owner;
                kept.clear();
                kept.extend_from_slice(row);
            }
            None => *slot = None,
        }
        Ok(())
    })?;
    Ok(())
}

pub(super) fn node_ok(
    ctx: &Context<'_, '_>,
    node: &NodeStep,
    id: NodeId,
    row: &[Val],
) -> Result<bool, ExecError> {
    node_ok_judged(ctx, node, id, row, false)
}

/// `judged`: the caller already found the node visible in this same context.
fn node_ok_judged(
    ctx: &Context<'_, '_>,
    node: &NodeStep,
    id: NodeId,
    row: &[Val],
    judged: bool,
) -> Result<bool, ExecError> {
    if !node.labels.is_empty() {
        let label = graph::label_of(ctx, id)?;
        if node.labels.iter().any(|l| *l != *label) {
            return Ok(false);
        }
    }
    let visibility_checked = !node.bound && ctx.visibility.is_some();
    if visibility_checked && !judged && !graph::visible(ctx, id)? {
        return Ok(false);
    }
    // Raw-row retention can consume headroom needed by later projections.
    // Leave it disabled until cache bytes can be evicted before memory refusal.
    for (name, expected) in &node.props {
        let _scope = ctx.budget.scope();
        let expected = eval(expected, row, ctx)?;
        let actual = Val::from(if visibility_checked {
            graph::node_property_after_visibility(ctx, id, name)?
        } else {
            graph::node_property(ctx, id, name)?
        });
        if val::equals(&actual, &expected) != Some(true) {
            return Ok(false);
        }
    }
    Ok(true)
}

// A scan cache keeps one raw row. Admit growth before copying, including the
// old buffer while a replacement is allocated, and keep its capacity retained.
#[cfg(test)]
fn cache_node_value(
    cache: &NodeCache,
    budget: &Budget<'_>,
    id: NodeId,
    value: &[u8],
) -> Result<(), ExecError> {
    let mut slot = cache.0.borrow_mut();
    let capacity = slot.as_ref().map_or(0, |(_, bytes)| bytes.capacity());
    if value.len() > capacity {
        if !budget.try_retain_cache(value.len() - capacity, capacity)? {
            // A skipped replacement must not expose an older value for this ID.
            if slot.as_ref().is_some_and(|(cached, _)| *cached == id) {
                *slot = None;
            }
            return Ok(());
        }
        *slot = Some((id, value.to_vec()));
    } else if let Some((cached, buffer)) = slot.as_mut() {
        *cached = id;
        buffer.clear();
        buffer.extend_from_slice(value);
    } else {
        *slot = Some((id, Vec::new()));
    }
    Ok(())
}

/// `UNWIND list AS x MATCH (n:Label {entity_id: x})` (or `x.field`): resolve
/// the chunk's keys in batches before the per-row loop, so the anchor finds
/// them in the cache instead of doing one point read per row. Reads only; a
/// miss in the cache falls back to the point read, so the result is the one
/// the row-by-row path gives. The cache is optional, like the `IN` index: its
/// bytes are admitted with `try_retain_cache`, and when the budget refuses,
/// the rest of the chunk is simply not cached. Returns whether it may have
/// filled the cache; the caller then calls `release_unwind_cache`.
fn prefetch_unwind_keys(
    ctx: &Context<'_, '_>,
    rest: &[Op],
    slot: usize,
    items: &[Val],
) -> Result<bool, Flow> {
    const BATCH: usize = 1024;
    const ROW_BATCH: usize = 128;
    const ROW_CACHE_BYTES: usize = 16 << 20;
    let (Some(cache), Some(Op::Match(plan))) = (ctx.cache, rest.first()) else {
        return Ok(false);
    };
    let Some(StepKind::Anchor(node)) = plan.steps.first().map(|step| &step.kind) else {
        return Ok(false);
    };
    let Access::EntityEq(expr) = &node.access else {
        return Ok(false);
    };
    // The key of an item: the item itself, or a field of an item that is a map.
    // Anything else (an error, a node's property) is left to the per-row path.
    let (var, field) = match expr {
        Expr::Var(var) => (var, None),
        Expr::Prop(inner, field) => match inner.as_ref() {
            Expr::Var(var) => (var, Some(field)),
            _ => return Ok(false),
        },
        _ => return Ok(false),
    };
    if node.bound || items.len() < 2 || ctx.vars.slot(var) != Some(slot) {
        return Ok(false);
    }
    let Some(ty) = node.labels.first().and_then(|l| ctx.catalog.node_type(l)) else {
        return Ok(false);
    };
    let mut keys: Vec<String> = vec![];
    for item in items {
        ctx.budget.tick()?;
        let value = match (field, item) {
            (None, item) => Some(item),
            (Some(field), Val::Map(map)) => map.get(field),
            _ => None,
        };
        if let Some(Val::Str(key)) = value {
            keys.push(key.clone());
        }
    }
    // Sorted, each key once: the multi-get wants ascending keys anyway.
    keys.sort_unstable();
    keys.dedup();
    // The key and its copy in the cache, and the hash-map entry.
    let key_cost = |key: &String| key.len().saturating_mul(2).saturating_add(128);
    let mut admitted = 0;
    for key in &keys {
        if !ctx.budget.try_retain_cache(key_cost(key), 0)? {
            break;
        }
        cache.3.set(cache.3.get().saturating_add(key_cost(key)));
        admitted += 1;
    }
    keys.truncate(admitted);
    for chunk in keys.chunks(BATCH) {
        store::find_typed_entity_ids_keyed::<Flow>(ctx.txn, chunk, ty.id, |i, id| {
            cache
                .1
                .borrow_mut()
                .entry(ty.id)
                .or_default()
                .insert(chunk[i].clone(), id);
            Ok(())
        })?;
    }
    // Read the stored rows in batches too, until the byte cap or the budget
    // refuses; the rest are read one by one as before.
    let mut ids: Vec<NodeId> = cache.1.borrow().get(&ty.id).map_or(vec![], |m| {
        m.values()
            .flatten()
            .copied()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    });
    ids.retain(|id| !cache.2.borrow().contains_key(id));
    if ctx.visibility.is_some() {
        let mut seen = Vec::with_capacity(ids.len());
        for id in ids {
            if graph::visible(ctx, id)? {
                seen.push(id);
            }
        }
        ids = seen;
    }
    let mut bytes = 0usize;
    let mut full = false;
    for chunk in ids.chunks(ROW_BATCH) {
        store::visit_nodes_by_id::<Flow>(ctx.txn, chunk, &mut |id, row: Option<&[u8]>| {
            let Some(row) = row else { return Ok(()) };
            if full {
                return Ok(());
            }
            let cost = row.len().saturating_add(96);
            bytes += row.len();
            if bytes > ROW_CACHE_BYTES || !ctx.budget.try_retain_cache(cost, 0)? {
                full = true;
                return Ok(());
            }
            cache.3.set(cache.3.get().saturating_add(cost));
            cache.2.borrow_mut().insert(id, std::rc::Rc::from(row));
            Ok(())
        })?;
        if full {
            break;
        }
    }
    Ok(true)
}

/// Drop what `prefetch_unwind_keys` cached and give its budget back.
fn release_unwind_cache(ctx: &Context<'_, '_>) {
    if let Some(cache) = ctx.cache {
        cache.1.borrow_mut().clear();
        cache.2.borrow_mut().clear();
        ctx.budget.release_cache(cache.3.take());
    }
}

/// Binds `node` to each candidate of its access path, or of `walk` in its place.
fn anchor(
    ctx: &Context<'_, '_>,
    node: &NodeStep,
    filters: &[Expr],
    row: Row,
    walk: Option<Walk<'_>>,
    next: &mut Emit<'_>,
) -> Result<(), Flow> {
    if matches!(node.access, Access::Empty) {
        return Ok(());
    }
    // One reusable row with the candidate bound: a node the filters reject costs no copy.
    let _scratch = ctx.budget.scope();
    ctx.budget.row(&row)?;
    let scratch = std::cell::RefCell::new(row.clone());
    // Set while a restricted reader's scan hands over a node it already judged visible.
    let judged = std::cell::Cell::new(false);
    let mut candidate = |id: NodeId, value: Option<&[u8]>| -> Result<(), Flow> {
        let _scope = ctx.budget.scope();
        ctx.budget.charge(16)?;
        let rest = || {
            if judged.get() {
                graph::preset_visible(ctx, id);
            }
            if !node_ok_judged(ctx, node, id, &row, judged.get())? {
                return Ok(());
            }
            let row = {
                let mut scratch = scratch.borrow_mut();
                scratch[node.slot] = Val::Node(id);
                for test in filters {
                    if !predicate(test, &scratch, ctx)? {
                        return Ok(());
                    }
                }
                scratch.clone()
            };
            ctx.budget.row(&row)?;
            next(row)
        };
        bind_node(ctx, node, id, value, rest)
    };
    if let Some(walk) = walk {
        return walk(&mut candidate);
    }
    let ty = node
        .labels
        .first()
        .map(|label| ctx.catalog.node_type(label).expect("validated label"));
    // The label, or every one when none is named, without those the reader may not know of.
    let types = || -> Result<Vec<TypeId>, Flow> {
        let mut types: Vec<TypeId> = Vec::new();
        for t in ty
            .into_iter()
            .chain(ctx.catalog.node_types.iter().filter(|_| ty.is_none()))
        {
            if !label_hidden(ctx, &t.label)? {
                types.push(t.id);
            }
        }
        Ok(types)
    };
    let scan = |candidate: &mut NodeCandidate<'_>| -> Result<(), Flow> {
        let partition = ctx.partition.filter(|(slot, _, _)| *slot == node.slot);
        let first = match &node.access {
            Access::IdRange(Some(bound)) => match eval(bound, &row, ctx)? {
                Val::Int(id) => u64::try_from(id).unwrap_or(0),
                _ => 0,
            },
            _ => 0,
        };
        // A restricted reader's scan reads each ACL row beside the node row, in id order.
        let policy = ctx.visibility;
        for ty in types()? {
            let (lo, hi) = owner_range(ty, partition)?;
            let lo = NodeId(lo.0.max(first).min(hi.0));
            if let Some(policy) = policy {
                store::visit_nodes_in_range_with_acl::<Flow>(ctx.txn, lo, hi, |id, bytes, acl| {
                    let _scope = ctx.budget.scope();
                    if !store::node_acl_bytes_visible::<ExecError>(
                        ctx.catalog,
                        id,
                        bytes,
                        acl,
                        policy,
                        |b| ctx.budget.charge(b),
                    )? {
                        return Ok(());
                    }
                    judged.set(true);
                    let result = candidate(id, Some(bytes));
                    judged.set(false);
                    result
                })?;
                continue;
            }
            let mut each = |id: NodeId, bytes: &[u8]| candidate(id, Some(bytes));
            store::visit_nodes_in_range_with_values::<Flow>(ctx.txn, lo, hi, &mut each)?;
        }
        Ok(())
    };
    match &node.access {
        Access::Empty => Ok(()),
        Access::Bound => match &row[node.slot] {
            Val::Node(id) => {
                let id = *id;
                if !node_ok(ctx, node, id, &row)? {
                    return Ok(());
                }
                for test in filters {
                    if !predicate(test, &row, ctx)? {
                        return Ok(());
                    }
                }
                next(row)
            }
            Val::Null => Ok(()),
            other => Err(ExecError::statement(
                TYPE,
                format!("expected a node, found {}", other.type_name()),
            )
            .into()),
        },
        Access::Scan | Access::IdRange(_) => scan(&mut candidate),
        // A worker was given a part of the label: the index names too much of it.
        _ if ctx.partition.is_some_and(|(slot, _, _)| slot == node.slot) => scan(&mut candidate),
        Access::EntityEq(expr) => {
            let Val::Str(entity_id) = eval(expr, &row, ctx)? else {
                return Ok(());
            };
            for ty in types()? {
                let cached = ctx.cache.and_then(|cache| {
                    let by_type = cache.1.borrow();
                    by_type.get(&ty)?.get(entity_id.as_str()).copied()
                });
                let found = match cached {
                    Some(found) => found,
                    None => store::find_typed_entity_id(ctx.txn, &entity_id, ty)?,
                };
                if let Some(id) = found {
                    // The borrow ends before `candidate` runs the rest of the query.
                    let row = ctx
                        .cache
                        .and_then(|cache| cache.2.borrow().get(&id).cloned());
                    candidate(id, row.as_deref())?;
                }
            }
            Ok(())
        }
        Access::EntityIn(expr) => {
            let types = types()?;
            let _input_scope = ctx.budget.scope();
            let Val::List(items) = eval(expr, &row, ctx)? else {
                return Ok(());
            };
            // Resolve and read in batches: one multi-get per batch for the
            // primary keys, then one for the node rows. The ID set keeps the
            // emission order (ascending) and the duplicate handling.
            const BATCH: usize = 1024;
            // Node rows stay pinned in the block cache while the rest of the
            // query runs on each one, so that phase uses a much smaller batch.
            const ROW_BATCH: usize = 128;
            let mut entities: HashSet<&str> = HashSet::new();
            let mut ids = BTreeSet::new();
            let mut pending: Vec<&str> = Vec::with_capacity(BATCH);
            let mut flush = |pending: &mut Vec<&str>| -> Result<(), Flow> {
                for &ty in &types {
                    store::find_typed_entity_ids::<Flow>(ctx.txn, pending, ty, |id| {
                        if !ids.contains(&id) && graph::visible(ctx, id)? {
                            ctx.budget.charge(128)?;
                            ids.insert(id);
                        }
                        Ok(())
                    })?;
                }
                pending.clear();
                Ok(())
            };
            for item in &items {
                ctx.budget.tick()?;
                if let Val::Str(entity_id) = item {
                    if entities.contains(entity_id.as_str()) {
                        continue;
                    }
                    // Include set overhead and the temporary primary-key buffer.
                    ctx.budget.charge(
                        entity_id
                            .len()
                            .saturating_mul(2)
                            .saturating_add(std::mem::size_of::<String>())
                            .saturating_add(128),
                    )?;
                    entities.insert(entity_id);
                    pending.push(entity_id);
                    if pending.len() == BATCH {
                        flush(&mut pending)?;
                    }
                }
            }
            flush(&mut pending)?;
            let ids: Vec<NodeId> = ids.into_iter().collect();
            judged.set(true);
            for chunk in ids.chunks(ROW_BATCH) {
                store::visit_nodes_by_id::<Flow>(ctx.txn, chunk, &mut candidate)?;
            }
            Ok(())
        }
        Access::EntityRange {
            lower,
            upper,
            prefix,
        } => {
            let ty = ty.expect("entity access has a label");
            let text = |bound: &Option<(Expr, bool)>| -> Result<Option<Option<String>>, ExecError> {
                Ok(match bound {
                    None => Some(None),
                    Some((expr, _)) => match eval(expr, &row, ctx)? {
                        Val::Str(s) => Some(Some(s)),
                        _ => None,
                    },
                })
            };
            let (Some(lower), Some(upper)) = (text(lower)?, text(upper)?) else {
                return Ok(());
            };
            let prefix = match prefix {
                None => None,
                Some(expr) => match eval(expr, &row, ctx)? {
                    Val::Str(s) => Some(s),
                    _ => return Ok(()),
                },
            };
            let from = match (&lower, &prefix) {
                (Some(l), Some(p)) => l.clone().max(p.clone()),
                (Some(l), None) => l.clone(),
                (None, Some(p)) => p.clone(),
                (None, None) => String::new(),
            };
            // The key of a node made without an id starts with `~`. Its id reads as null, which
            // no bound takes and which comes after every text.
            let open = lower.is_none() && upper.is_none() && prefix.is_none();
            let (named, after) = ("~", "\u{7f}");
            let parts = [
                (from.as_str(), Some(named)),
                (from.as_str().max(after), None),
                (named, Some(after)),
            ];
            for (start, end) in &parts[..if open { 3 } else { 2 }] {
                store::visit_entities_from::<Flow>(ctx.txn, start, |entity_id, node_ty, id| {
                    if end.is_some_and(|end| entity_id >= end)
                        || upper.as_deref().is_some_and(|u| entity_id > u)
                        || prefix.as_deref().is_some_and(|p| !entity_id.starts_with(p))
                    {
                        return Ok(false);
                    }
                    if node_ty == ty.id {
                        candidate(id, None)?;
                    }
                    Ok(true)
                })?;
            }
            Ok(())
        }
        Access::IndexEq(field, expr) => {
            let ty = ty.expect("index access has a label");
            let value = eval(expr, &row, ctx)?;
            if value.is_null() {
                return Ok(());
            }
            if value.has_entity() {
                return scan(&mut candidate);
            }
            let value = value.into_value()?;
            // The ids of one value ascend: past a handful, their rows are read by one iterator
            // moving forward instead of a point read each.
            const POINT_READS: usize = 8;
            let (mut found, mut rows) = (0, None);
            if !store::visit_by_indexed_property::<Flow>(ctx.txn, ty, field, &value, |id| {
                found += 1;
                if found <= POINT_READS {
                    return candidate(id, None);
                }
                if ctx.visibility.is_some() && !graph::visible(ctx, id)? {
                    return Ok(ctx.budget.tick()?);
                }
                let rows = match &mut rows {
                    Some(rows) => rows,
                    None => rows.insert(ctx.txn.sparse_reader(Cf::Node)?),
                };
                rows.with_get(&id.0.to_be_bytes(), |row| candidate(id, row))
            })? {
                return scan(&mut candidate);
            }
            Ok(())
        }
        Access::IndexIn(field, expr) => {
            let ty = ty.expect("index access has a label");
            // These collections are temporary, but must remain admitted while
            // candidate emission and its nested row scopes are active.
            let input_scope = ctx.budget.scope();
            let Val::List(items) = eval(expr, &row, ctx)? else {
                return Ok(());
            };
            let mut values = HashSet::new();
            let mut ids = BTreeSet::new();
            let mut items = items.into_iter();
            while let Some(item) = items.next() {
                ctx.budget.tick()?;
                // No property equals a node, a relationship or a path.
                if item.is_null() || item.has_entity() {
                    continue;
                }
                let key_bytes = item
                    .bytes()
                    .saturating_add(std::mem::size_of::<Key>())
                    .saturating_add(128);
                let key = {
                    let _probe_scope = ctx.budget.scope();
                    ctx.budget.charge(key_bytes)?;
                    let key = Key(vec![item.clone()]);
                    if values.contains(&key) {
                        // Drop the duplicate allocation before its scope restores.
                        drop(key);
                        continue;
                    }
                    key
                };
                // Transfer this admitted probe into outer temporary accounting.
                // No allocation intervenes; the shared lease keeps its high-water.
                ctx.budget.charge(key_bytes)?;
                values.insert(key);
                let value = item.into_value()?;
                let ready =
                    store::visit_by_indexed_property::<Flow>(ctx.txn, ty, field, &value, |id| {
                        ctx.budget.tick()?;
                        // Only what the reader sees counts against its limit.
                        if !ids.contains(&id) && graph::visible(ctx, id)? {
                            // Include tree-node/allocation overhead before insertion.
                            ctx.budget.charge(128)?;
                            ids.insert(id);
                        }
                        Ok(())
                    })?;
                if !ready {
                    // No IDs have been emitted; fallback must not carry the
                    // partial indexed lookup's allocations into the scan.
                    drop(value);
                    drop(items);
                    drop(values);
                    drop(ids);
                    drop(input_scope);
                    return scan(&mut candidate);
                }
            }
            judged.set(true);
            for id in ids {
                candidate(id, None)?;
            }
            Ok(())
        }
        Access::IndexHas(..) | Access::IndexRange { .. } => {
            let ty = ty.expect("index access has a label");
            let Some(lookup) = Lookup::new(ctx, &node.access, &row)? else {
                return Ok(());
            };
            let visit = |f: &mut dyn FnMut(NodeId) -> Result<(), Flow>| lookup.visit(ctx, ty, f);
            if matches!(&lookup, Lookup::Range(_, lower, upper) if matches!(lower.as_ref().or(upper.as_ref()), Some(Value::Str(_))))
            {
                if !visit(&mut |id| candidate(id, None))? {
                    return scan(&mut candidate);
                }
                return Ok(());
            }
            // Numbers, dates, times and list elements: read the rows in id order, a batch at a time. A range that holds a
            // large part of the label costs more by index than by a scan.
            const BATCH: usize = 16 * 1024;
            const ROW_BATCH: usize = 128;
            const SCAN_SHARE: u64 = 4;
            let _input_scope = ctx.budget.scope();
            ctx.budget.charge(BATCH * std::mem::size_of::<NodeId>())?;
            let mut ids: Vec<NodeId> = Vec::new();
            let mut wide = None;
            let mut flush = |ids: &mut Vec<NodeId>| -> Result<(), Flow> {
                ids.sort_unstable();
                for chunk in ids.chunks(ROW_BATCH) {
                    store::visit_nodes_by_id::<Flow>(ctx.txn, chunk, &mut candidate)?;
                }
                ids.clear();
                Ok(())
            };
            let result = visit(&mut |id| {
                ctx.budget.tick()?;
                if ids.len() == BATCH {
                    if wide.is_none() {
                        let nodes = ctx.txn.counts()?;
                        let nodes = nodes.and_then(|c| c.nodes.get(&ty.id).copied());
                        let mut left = nodes.map_or(u64::MAX, |n| n / SCAN_SHARE);
                        let counted = visit(&mut |_| {
                            ctx.budget.tick()?;
                            left = left.checked_sub(1).ok_or(Flow::Stop)?;
                            Ok(())
                        });
                        wide = Some(match counted {
                            Ok(_) => false,
                            Err(Flow::Stop) => true,
                            Err(error) => return Err(error),
                        });
                    }
                    if wide == Some(true) {
                        return Err(Flow::Stop);
                    }
                    flush(&mut ids)?;
                }
                ids.push(id);
                Ok(())
            });
            match result {
                Err(Flow::Stop) if wide == Some(true) => scan(&mut candidate),
                Ok(false) => scan(&mut candidate),
                Ok(true) => flush(&mut ids),
                Err(error) => Err(error),
            }
        }
        Access::IndexPrefix(field, expr) => {
            let ty = ty.expect("index access has a label");
            let Val::Str(prefix) = eval(expr, &row, ctx)? else {
                return Ok(());
            };
            let ready = store::visit_index_range::<Flow>(
                ctx.txn,
                ty,
                field,
                None,
                None,
                Some(&prefix),
                |id| candidate(id, None),
            )?;
            if !ready {
                return scan(&mut candidate);
            }
            Ok(())
        }
        Access::NodeId(expr) => {
            let Expr::Call { name, args, .. } = expr else {
                unreachable!("planned id lookup")
            };
            let id = match (name.as_str(), eval(&args[0], &row, ctx)?) {
                ("id", Val::Int(raw)) if raw >= 0 => NodeId(raw as u64),
                ("elementid", Val::Str(text)) => match NodeId::parse_element_id(&text) {
                    Ok(id) => id,
                    Err(_) => return Ok(()),
                },
                _ => return Ok(()),
            };
            let id = graph::stored_id(ctx, id);
            if ty.is_some_and(|ty| ty.id != id.type_id())
                || !ctx.catalog.node_types.iter().any(|t| t.id == id.type_id())
                || !store::node_exists(ctx.txn, id)?
            {
                return Ok(());
            }
            candidate(id, None)
        }
    }
}

fn rel_used<'s>(
    row: &[Val],
    slots: impl IntoIterator<Item = &'s usize>,
    rel: &Relationship,
) -> bool {
    slots.into_iter().any(|slot| match &row[*slot] {
        Val::Rel(other) => other == rel,
        Val::List(items) => items
            .iter()
            .any(|item| matches!(item, Val::Rel(other) if other == rel)),
        _ => false,
    })
}

pub(super) fn relationship(from: NodeId, edge: &EdgeRef, cf: Cf) -> Relationship {
    let (source, target) = if cf == Cf::Out {
        (from, edge.other)
    } else {
        (edge.other, from)
    };
    Relationship {
        source,
        target,
        edge_type: edge.edge_type,
        id: edge.id,
    }
}

pub(super) fn rel_props_ok(
    ctx: &Context<'_, '_>,
    props: &[(String, Expr)],
    rel: &Relationship,
    row: &[Val],
) -> Result<bool, ExecError> {
    // Every relationship a pattern binds passes here: the one place it is judged (H2).
    if !graph::edge_visible(ctx, rel)? {
        return Ok(false);
    }
    for (name, expected) in props {
        let expected = eval(expected, row, ctx)?;
        let actual = Val::from(graph::edge_property(ctx, rel, name)?);
        if val::equals(&actual, &expected) != Some(true) {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Whether `expand` may end on `other` over `rel`. The properties of a visible end are asked for
/// only over a relationship the reader sees too: asking can fail.
fn hop_ok(
    ctx: &Context<'_, '_>,
    expand: &Expand,
    other: NodeId,
    rel: &Relationship,
    row: &[Val],
) -> Result<bool, ExecError> {
    Ok(
        (expand.to.props.is_empty() || graph::edge_visible(ctx, rel)?)
            && node_ok(ctx, &expand.to, other, row)?
            && rel_props_ok(ctx, &expand.rel_props, rel, row)?,
    )
}

/// Whether the node just bound is past the page that its rows are put on.
fn past_page(ctx: &Context<'_, '_>, page: &Page, row: &[Val]) -> Result<bool, ExecError> {
    let Some(cache) = ctx.cache else {
        return Ok(false);
    };
    let last = cache.12.borrow();
    let Some((of, last)) = last.as_ref() else {
        return Ok(false);
    };
    if !std::ptr::eq(&**of, page) {
        return Ok(false);
    }
    #[cfg(test)]
    if hop_tests::OFF.get() {
        return Ok(false);
    }
    let _scope = ctx.budget.scope();
    let key = eval(&page.key, row, ctx)?;
    let by = super::val::sort_cmp(last, &key);
    let past = match page.descending {
        true => by.is_gt(),
        false => by.is_lt(),
    };
    #[cfg(test)]
    hop_tests::PAST.set(hop_tests::PAST.get() + usize::from(past));
    Ok(past)
}

/// Try one adjacency entry of `from`: binds the relationship and target in a copy of `row` that
/// passes `filters`. An error may leave them in `row`.
/// `value` is the stored row of the target when the caller has it.
#[allow(clippy::too_many_arguments)]
pub(super) fn try_edge(
    ctx: &Context<'_, '_>,
    expand: &Expand,
    filters: &[Expr],
    row: &mut [Val],
    from: NodeId,
    edge: EdgeRef,
    cf: Cf,
    value: Option<&[u8]>,
    next: &mut Emit<'_>,
) -> Result<(), Flow> {
    let rel = relationship(from, &edge, cf);
    if rel_used(row, &expand.distinct_from, &rel) {
        return Ok(());
    }
    if expand.to.bound && row[expand.to.slot] != Val::Node(edge.other) {
        return Ok(());
    }
    let mut rest = || {
        if !hop_ok(ctx, expand, edge.other, &rel, row)? {
            return Ok(());
        }
        // The conditions are asked of the row as it is, which is copied when it passes.
        let end = match expand.counted {
            true => Val::Int(1),
            false => Val::Node(edge.other),
        };
        let slots = [(expand.rel, Val::Rel(rel)), (expand.to.slot, end)];
        let before = slots.map(|(slot, value)| (slot, std::mem::replace(&mut row[slot], value)));
        let mut passes = filters_pass(ctx, filters, row)?;
        if let (true, Some(page)) = (passes, &expand.page) {
            passes = !past_page(ctx, page, row)?;
        }
        let copy = match passes {
            // Each hop of a pattern keeps its row until the hops after it are done, so a long
            // pattern holds hops times slots: the caller's scope gives it back.
            true => ctx.budget.row(row).map(|()| Some(row.to_vec()))?,
            false => None,
        };
        for (slot, value) in before.into_iter().rev() {
            row[slot] = value;
        }
        #[cfg(test)]
        hop_tests::COPIED.set(hop_tests::COPIED.get() + usize::from(copy.is_some()));
        copy.map_or(Ok(()), &mut *next)
    };
    if expand.to.bound {
        rest()
    } else {
        bind_node(ctx, &expand.to, edge.other, value, rest)
    }
}

/// Edges whose targets are read together, and the bytes of rows above which that stops: they are
/// held while the pipeline runs.
const HOP_BATCH: usize = 32;
const HOP_BATCH_FROM: usize = 4;
const HOP_BATCH_BYTES: usize = 128 << 10;

/// The relationships that the hops after `expand` take from the nodes of `held`, and from the
/// nodes those come to, read together: they are in memory when each node asks for its own.
/// Whether some were not before.
fn read_ahead(ctx: &Context<'_, '_>, expand: &Expand, held: &[(EdgeRef, Cf)]) -> bool {
    /// Nodes read for at once.
    const MOST: usize = 8 * HOP_BATCH;
    #[cfg(test)]
    if hop_tests::OFF.get() {
        return false;
    }
    #[cfg(test)]
    hop_tests::AHEAD.set(hop_tests::AHEAD.get() + 1);
    let mut nodes: Vec<NodeId> = held.iter().map(|(edge, _)| edge.other).collect();
    let mut any = false;
    for (at, hop) in expand.then.iter().enumerate() {
        let (direction, types) = hop;
        let seen = |node: &NodeId| {
            !super::hybrid::is_virtual(*node)
                && (ctx.visibility.is_none() || matches!(graph::visible(ctx, *node), Ok(true)))
        };
        nodes.retain(seen);
        nodes.sort_unstable();
        nodes.dedup();
        nodes.truncate(MOST);
        if nodes.len() < 2 {
            return any;
        }
        let families: &[Cf] = match direction {
            Direction::Out => &[Cf::Out],
            Direction::In => &[Cf::In],
            Direction::Both => &[Cf::Out, Cf::In],
        };
        let (mut ends, mut read) = (vec![], false);
        for &cf in families {
            read |= store::read_edges_ahead(ctx.txn, cf, &nodes, types, &mut ends);
        }
        any |= read;
        // What a chain goes on to is in memory too, most likely.
        if !read && expand.then.get(at + 1) == Some(hop) {
            return any;
        }
        nodes = ends;
    }
    any
}

/// Leaves out of `held` the relationships that `expand` does not take, so that only what follows
/// from the others is read ahead. One whose conditions fail stays, with all after it: the error
/// is raised when, and if, it is come to. Nothing is written while a `MATCH` runs, so the
/// conditions of a [`Expand::plain`] hop answer the same when they are asked again.
fn sift(
    ctx: &Context<'_, '_>,
    expand: &Expand,
    filters: &[Expr],
    row: &mut [Val],
    from: NodeId,
    held: &mut Vec<(EdgeRef, Cf)>,
) {
    #[cfg(test)]
    if hop_tests::OFF.get() {
        return;
    }
    #[cfg(test)]
    hop_tests::SIFTED.set(hop_tests::SIFTED.get() + 1);
    let mut passes = Vec::with_capacity(held.len());
    let ids: Vec<u64> = held.iter().map(|(edge, _)| edge.other.0).collect();
    let _ = ctx.txn.with_node_rows::<Flow>(&ids, |at, value| {
        ctx.budget.tick()?;
        let _scope = ctx.budget.scope();
        let (edge, cf) = held[at];
        let rel = relationship(from, &edge, cf);
        let judge = || {
            if !hop_ok(ctx, expand, edge.other, &rel, row)? {
                return Ok(false);
            }
            let slots = [
                (expand.rel, Val::Rel(rel)),
                (expand.to.slot, Val::Node(edge.other)),
            ];
            let before =
                slots.map(|(slot, value)| (slot, std::mem::replace(&mut row[slot], value)));
            let passes = filters_pass(ctx, filters, row);
            for (slot, value) in before.into_iter().rev() {
                row[slot] = value;
            }
            passes
        };
        passes.push(graph::with_bound_node(ctx, edge.other, value, judge).0?);
        Ok(())
    });
    let mut passes = passes.into_iter();
    held.retain(|_| passes.next().unwrap_or(true));
}

/// Room for the relationship rows that hops hold while they are read together.
#[derive(Default)]
pub(super) struct EdgeRows {
    admitted: std::cell::Cell<Option<bool>>,
    /// Hops that hold some now.
    open: std::cell::Cell<usize>,
}

impl EdgeRows {
    /// Hops, one inside another, that may hold rows at once.
    const HOPS: usize = 8;
    /// The longest row held.
    const ROW: usize = 256;

    /// All of it is taken at once: how many rows are read may tell of hidden nodes.
    fn admitted(&self, ctx: &Context<'_, '_>) -> bool {
        self.admitted.get().unwrap_or_else(|| {
            let room = Self::HOPS * HOP_BATCH * (Self::ROW + 64);
            let admitted = ctx.budget.set_aside(room);
            self.admitted.set(Some(admitted));
            admitted
        })
    }
}

/// Reads the rows of `expand`'s relationships together from now on, when that of the visible
/// `edge` was read.
fn rows_asked(
    ctx: &Context<'_, '_>,
    expand: &Expand,
    from: NodeId,
    edge: EdgeRef,
    cf: Cf,
) -> Result<bool, ExecError> {
    let asked = graph::edge_row_asked(ctx, &relationship(from, &edge, cf));
    if asked
        && !expand.rows.get()
        && graph::visible(ctx, edge.other)?
        && ctx.cache.is_some_and(|cache| cache.11.admitted(ctx))
    {
        expand.rows.set(true);
    }
    Ok(asked)
}

/// The rows of the relationships `held`, but for the long ones, read in one call.
fn edge_rows(
    ctx: &Context<'_, '_>,
    from: NodeId,
    held: &[(EdgeRef, Cf)],
) -> Result<Vec<Option<Box<[u8]>>>, Flow> {
    #[cfg(test)]
    hop_tests::ROWS.set(hop_tests::ROWS.get() + 1);
    let mut rows = Vec::with_capacity(held.len());
    let key = |(edge, cf): &(EdgeRef, Cf)| {
        let rel = relationship(from, edge, *cf);
        (rel.source, rel.edge_type, rel.target, rel.id)
    };
    let keys: Vec<_> = held.iter().map(key).collect();
    store::with_edges_bytes::<Flow>(ctx.txn, &keys, |_, row| {
        rows.push(row.filter(|row| row.len() <= EdgeRows::ROW).map(Into::into));
        Ok(())
    })?;
    Ok(rows)
}

/// [`try_edge`], and what comes of it is kept for the next row that comes to the same node.
#[allow(clippy::too_many_arguments)]
fn try_one(
    ctx: &Context<'_, '_>,
    expand: &Expand,
    filters: &[Expr],
    row: &mut [Val],
    from: NodeId,
    on: Option<&Following<'_>>,
    (edge, cf): (EdgeRef, Cf),
    value: Option<&[u8]>,
    next: &mut Emit<'_>,
) -> Result<(), Flow> {
    let _scope = ctx.budget.scope();
    let Some(on) = on else {
        return try_edge(ctx, expand, filters, row, from, edge, cf, value, next);
    };
    let rel = relationship(from, &edge, cf);
    if rel_used(row, &expand.distinct_from, &rel) || !graph::edge_visible(ctx, &rel)? {
        return Ok(());
    }
    on.keep(ctx, edge.other, || {
        try_edge(ctx, expand, filters, row, from, edge, cf, value, next)
    })
}

/// [`try_edge`] for `held` in order, with the rows of its targets read in one call. Leaves it empty.
#[allow(clippy::too_many_arguments)]
fn try_edges(
    ctx: &Context<'_, '_>,
    expand: &Expand,
    filters: &[Expr],
    row: &mut [Val],
    from: NodeId,
    on: Option<&Following<'_>>,
    held: &mut Vec<(EdgeRef, Cf)>,
    next: &mut Emit<'_>,
) -> Result<(), Flow> {
    if held.is_empty() {
        return Ok(());
    }
    // A node that fails is remembered as well, while what follows is kept.
    let sifts = on.is_none() && expand.sifts.get() && expand.to.batch.get();
    if held.len() >= HOP_BATCH_FROM && (sifts || expand.passes.get()) {
        if sifts {
            sift(ctx, expand, filters, row, from, held);
        }
        if read_ahead(ctx, expand, held) {
            expand.rests.useful();
        } else if sifts && held.len() > 1 {
            // Nothing is gained where all is in memory.
            expand.sifts.set(false);
            expand.rests.useless();
        }
    }
    let together = ctx.cache.map(|cache| &cache.11).filter(|room| {
        held.len() >= HOP_BATCH_FROM
            && expand.rows.get()
            && room.open.get() < EdgeRows::HOPS
            && room.admitted(ctx)
    });
    #[cfg(test)]
    let together = together.filter(|_| !hop_tests::OFF.get());
    let rows = match together {
        Some(_) => edge_rows(ctx, from, held)?,
        None => vec![],
    };
    let (mut bytes, mut asked) = (0, false);
    let mut each = |at: usize, value: Option<&[u8]>| {
        let (edge, cf) = held[at];
        bytes += value.map_or(0, <[u8]>::len);
        if let Some(Some(row)) = rows.get(at) {
            graph::keep_edge_row(ctx, &relationship(from, &edge, cf), row, false);
        }
        try_one(ctx, expand, filters, row, from, on, (edge, cf), value, next)?;
        asked |= rows_asked(ctx, expand, from, edge, cf)?;
        Ok(())
    };
    together.inspect(|room| room.open.set(room.open.get() + 1));
    let done = if held.len() < HOP_BATCH_FROM || !expand.to.batch.get() {
        (0..held.len()).try_for_each(|at| each(at, None))
    } else {
        let ids: Vec<u64> = held.iter().map(|(edge, _)| edge.other.0).collect();
        ctx.txn.with_node_rows::<Flow>(&ids, &mut each)
    };
    together.inspect(|room| room.open.set(room.open.get() - 1));
    done?;
    held.clear();
    if together.is_some() && !asked {
        expand.rows.set(false);
    }
    if bytes > HOP_BATCH_BYTES {
        expand.to.batch.set(false);
    }
    Ok(())
}

/// Run the rest of the pipeline for one binding of `step`'s node. With the
/// node's stored value in hand (a label scan streams it) its reads decode
/// that value. Without it, a binding first only counts how often the
/// pipeline reads the row; once one reads it twice or more, later bindings
/// of the step read it once up front (pinned, not copied) and decode from
/// it, until a binding reads it no more.
fn bind_node(
    ctx: &Context<'_, '_>,
    step: &NodeStep,
    id: NodeId,
    value: Option<&[u8]>,
    rest: impl FnOnce() -> Result<(), Flow>,
) -> Result<(), Flow> {
    if value.is_some() || !step.prefetch.get() {
        let (result, reads) = graph::with_bound_node(ctx, id, value, rest);
        if value.is_none() && reads >= 2 {
            step.prefetch.set(true);
        }
        step.batch.set(reads > 0);
        return result;
    }
    let (result, reads) = ctx
        .txn
        .with_get::<Flow, _>(Cf::Node, &id.0.to_be_bytes(), |bytes| {
            let (result, reads) = graph::with_bound_node(ctx, id, bytes, rest);
            Ok((result, reads))
        })?;
    if reads == 0 {
        step.prefetch.set(false);
    }
    result
}

/// The node a hop has to end on, when the row says which before the hop is taken: bound
/// already, or named by its id. `Some(None)`: there is no such node.
fn known_end(
    ctx: &Context<'_, '_>,
    to: &NodeStep,
    row: &[Val],
) -> Result<Option<Option<NodeId>>, ExecError> {
    if to.bound {
        return Ok(Some(match row[to.slot] {
            Val::Node(id) => Some(id),
            _ => None,
        }));
    }
    let Access::EntityEq(expr) = &to.access else {
        return Ok(None);
    };
    let Some(ty) = to.labels.first().and_then(|l| ctx.catalog.node_type(l)) else {
        return Ok(None);
    };
    match eval(expr, row, ctx) {
        Ok(Val::Str(id)) => Ok(Some(store::find_typed_entity_id(ctx.txn, &id, ty.id)?)),
        Ok(_) => Ok(Some(None)),
        // Raised where the end is checked, if there is a relationship to check it on.
        Err(_) => Ok(None),
    }
}

/// The relationships of `node`, or only those with `end` when there is one.
pub(super) fn adjacency(
    ctx: &Context<'_, '_>,
    node: NodeId,
    end: Option<NodeId>,
    direction: Direction,
    types: &[brainwire_core::ids::EdgeTypeId],
    visit: &mut dyn FnMut(EdgeRef, Cf) -> Result<(), Flow>,
) -> Result<(), Flow> {
    if let (Some(end), Some(cache)) = (end, ctx.cache) {
        if let Some(held) = cache.8.between(ctx, (node, end), direction, types)? {
            // An undirected self-loop is listed once.
            let twice = |cf| direction == Direction::Both && cf == Cf::In && end == node;
            let mut once = held.into_iter().filter(|(_, cf)| !twice(*cf));
            return once.try_for_each(|(edge, cf)| visit(edge, cf));
        }
    }
    let families: &[Cf] = match direction {
        Direction::Out => &[Cf::Out],
        Direction::In => &[Cf::In],
        Direction::Both => &[Cf::Out, Cf::In],
    };
    for &cf in families {
        let mut each = |edge: EdgeRef| {
            // An undirected self-loop is listed once.
            if direction == Direction::Both && cf == Cf::In && edge.other == node {
                return Ok(());
            }
            visit(edge, cf)
        };
        if let Some(end) = end {
            let pair = (node, end);
            store::visit_edges_to::<Flow>(ctx.txn, ctx.catalog, cf, pair, types, &mut each)?;
        } else if types.is_empty() {
            store::visit_edges::<Flow>(ctx.txn, cf, node, &mut each)?;
        } else {
            for ty in types {
                store::visit_edges_of_type::<Flow>(ctx.txn, cf, node, *ty, &mut each)?;
            }
        }
    }
    Ok(())
}

fn expand_from(
    ctx: &Context<'_, '_>,
    expand: &Expand,
    filters: &[Expr],
    row: Row,
    on: Option<&Following<'_>>,
    next: &mut Emit<'_>,
) -> Result<(), Flow> {
    let from = match &row[expand.from] {
        Val::Node(id) => *id,
        Val::Null => return Ok(()),
        other => {
            return Err(ExecError::statement(
                TYPE,
                format!("expected a node, found {}", other.type_name()),
            )
            .into());
        }
    };
    let passed = &mut |row: Row| match filters_pass(ctx, filters, &row)? {
        true => next(row),
        false => Ok(()),
    };
    if let (true, Some(range)) = (expand.rel_bound, expand.length) {
        return follow(ctx, expand, row, from, range, passed);
    }
    if expand.rel_bound {
        let Val::Rel(rel) = row[expand.rel] else {
            return Ok(());
        };
        let others = expand.distinct_from.iter().filter(|s| **s != expand.rel);
        if rel_used(&row, others, &rel) || !rel_props_ok(ctx, &expand.rel_props, &rel, &row)? {
            return Ok(());
        }
        let candidates = [
            (
                rel.source == from && expand.direction != Direction::In,
                rel.target,
            ),
            (
                rel.target == from && expand.direction != Direction::Out,
                rel.source,
            ),
        ];
        for (ok, other) in candidates {
            if ok
                && !expand.no_matching_types
                && (expand.types.is_empty() || expand.types.contains(&rel.edge_type))
            {
                if expand.to.bound && row[expand.to.slot] != Val::Node(other) {
                    continue;
                }
                if !node_ok(ctx, &expand.to, other, &row)? {
                    continue;
                }
                let _scope = ctx.budget.scope();
                ctx.budget.row(&row)?;
                let mut next_row = row.clone();
                next_row[expand.to.slot] = Val::Node(other);
                return passed(next_row);
            }
        }
        return Ok(());
    }
    let end = match expand.length {
        None => known_end(ctx, &expand.to, &row)?,
        Some(_) => None,
    };
    if end == Some(None) {
        return Ok(());
    }
    let end = end.flatten();
    if expand.counted {
        let mut matches = 0;
        if let Some((min, max)) = expand.length {
            var_length(
                ctx,
                expand,
                &row,
                from,
                0,
                min,
                max,
                &mut vec![],
                &mut |_| {
                    matches += 1;
                    Ok(())
                },
            )?;
        } else if !expand.no_matching_types {
            adjacency(
                ctx,
                from,
                end,
                expand.direction,
                &expand.types,
                &mut |edge, cf| {
                    ctx.budget.tick()?;
                    let _scope = ctx.budget.scope();
                    let rel = relationship(from, &edge, cf);
                    if !rel_used(&row, &expand.distinct_from, &rel)
                        && hop_ok(ctx, expand, edge.other, &rel, &row)?
                    {
                        matches += 1;
                    }
                    Ok(())
                },
            )?;
        }
        if matches == 0 {
            return Ok(());
        }
        let mut row = row;
        row[expand.to.slot] = Val::Int(matches);
        return passed(row);
    }
    let Some((min, max)) = expand.length else {
        if expand.no_matching_types {
            return Ok(());
        }
        let mut row = row;
        let mut held: Vec<(EdgeRef, Cf)> = vec![];
        let ahead = !expand.then.is_empty();
        let (mut offered, passed) = (0, std::cell::Cell::new(0));
        let next = &mut |row: Row| {
            passed.set(passed.get() + 1);
            next(row)
        };
        adjacency(
            ctx,
            from,
            end,
            expand.direction,
            &expand.types,
            &mut |edge, cf| {
                offered += 1;
                if let Some((on, kept)) = on.and_then(|on| Some((on, on.known(edge.other)?))) {
                    if kept.rows == 0 {
                        return Ok(ctx.budget.tick()?);
                    }
                    try_edges(
                        ctx,
                        expand,
                        filters,
                        &mut row,
                        from,
                        Some(on),
                        &mut held,
                        next,
                    )?;
                    let rel = relationship(from, &edge, cf);
                    if rel_used(&row, &expand.distinct_from, &rel)
                        || !graph::edge_visible(ctx, &rel)?
                    {
                        return Ok(());
                    }
                    let slots = [
                        (expand.rel, Val::Rel(rel)),
                        (expand.to.slot, Val::Node(edge.other)),
                    ];
                    let before =
                        slots.map(|(slot, value)| (slot, std::mem::replace(&mut row[slot], value)));
                    let handed = on.hand_on(ctx, &kept, &row, next);
                    for (slot, value) in before.into_iter().rev() {
                        row[slot] = value;
                    }
                    return handed;
                }
                if end.is_none()
                    && (expand.to.batch.get() || expand.rows.get() || ahead && expand.passes.get())
                    && !super::hybrid::is_virtual(edge.other)
                {
                    held.push((edge, cf));
                    if held.len() == HOP_BATCH {
                        try_edges(ctx, expand, filters, &mut row, from, on, &mut held, next)?;
                    }
                    return Ok(());
                }
                // Edges are tried in the order they are stored.
                try_edges(ctx, expand, filters, &mut row, from, on, &mut held, next)?;
                let one = (edge, cf);
                try_one(ctx, expand, filters, &mut row, from, on, one, None, next)?;
                rows_asked(ctx, expand, from, edge, cf)?;
                Ok(())
            },
        )?;
        try_edges(ctx, expand, filters, &mut row, from, on, &mut held, next)?;
        if ahead && offered >= HOP_BATCH_FROM {
            let most = 4 * passed.get() >= 3 * offered;
            expand.passes.set(most);
            let some = !most && expand.plain && 8 * passed.get() >= offered;
            expand.sifts.set(some && expand.rests.over());
        }
        return Ok(());
    };
    if expand.nearest {
        return reach(ctx, expand, &row, from, (min, max), passed);
    }
    let mut path: Vec<Relationship> = vec![];
    var_length(ctx, expand, &row, from, 0, min, max, &mut path, passed)
}

/// For what a search keeps by node.
type ByNode = std::hash::BuildHasherDefault<brainwire_store::IdHasher>;

/// How [`reach`] first came to a node.
struct Reached {
    node: NodeId,
    /// The relationship, and the place in the list of the node before it; `None` for the start.
    by: Option<(Relationship, u32)>,
    /// The place of the first node of the way after the start.
    branch: u32,
    /// The relationships of the way.
    depth: u32,
}

fn way_to(reached: &[Reached], mut at: usize) -> Vec<Relationship> {
    let mut way = vec![];
    while let Some((rel, before)) = reached[at].by {
        way.push(rel);
        at = before as usize;
    }
    way.reverse();
    way
}

/// Nodes a search offers before the index is asked which of them can pass, and the most it may
/// name: reading a few nodes is cheaper than the index, and so is reading them all than a long list.
const ASK_INDEX_AT: usize = 256;
const MOST_NAMED: usize = 16 * 1024;

/// Every node that can have the first property `{name: value}` of `node`, when its index says.
fn named_by_index(
    ctx: &Context<'_, '_>,
    node: &NodeStep,
    row: &[Val],
) -> Result<Option<HashSet<NodeId, ByNode>>, Flow> {
    let ([label], Some((name, expected))) = (node.labels.as_slice(), node.props.first()) else {
        return Ok(None);
    };
    let Some(ty) = ctx.catalog.node_type(label) else {
        return Ok(None);
    };
    let expected = eval(expected, row, ctx)?;
    if name == "entity_id" || expected.has_entity() {
        return Ok(None);
    }
    let lookup = match expected.into_value()? {
        Value::Null => return Ok(None),
        value => Lookup::Eq(name, value),
    };
    let mut ids = HashSet::default();
    let answered = lookup.visit(ctx, ty, &mut |id| {
        ctx.budget.tick()?;
        if ids.len() == MOST_NAMED {
            return Err(Flow::Stop);
        }
        ids.insert(id);
        Ok(())
    });
    match answered {
        Ok(true) => Ok(Some(ids)),
        Ok(false) | Err(Flow::Stop) => Ok(None),
        Err(error) => Err(error),
    }
}

/// [`var_length`] for [`Expand::nearest`]: breadth first, so each end comes once and by one of
/// its shortest ways. A shortest way repeats no node, thus no relationship either. Only the way
/// back to the start needs care: it may not return by the relationship it left by.
fn reach(
    ctx: &Context<'_, '_>,
    expand: &Expand,
    row: &[Val],
    from: NodeId,
    (min, max): (u32, Option<u32>),
    next: &mut Emit<'_>,
) -> Result<(), Flow> {
    // The scope outlives the maps, whose entries are charged one by one.
    let _scope = ctx.budget.scope();
    let mut offered = 0;
    let mut named = None;
    let mut offer = |node: NodeId, way: &dyn Fn() -> Vec<Relationship>| -> Result<(), Flow> {
        let _scope = ctx.budget.scope();
        offered += 1;
        if offered == ASK_INDEX_AT {
            // Whatever this raises, `node_ok` raises too, for a node that is really judged.
            named = named_by_index(ctx, &expand.to, row).unwrap_or(None);
        }
        if named.as_ref().is_some_and(|ids| !ids.contains(&node))
            || !node_ok(ctx, &expand.to, node, row)?
        {
            return Ok(());
        }
        let mut way = way();
        if expand.reversed {
            way.reverse();
        }
        let mut next_row = row.to_vec();
        next_row[expand.rel] = Val::List(way.into_iter().map(Val::Rel).collect());
        next_row[expand.to.slot] = Val::Node(node);
        ctx.budget.row(&next_row)?;
        next(next_row)
    };
    if min == 0 {
        offer(from, &Vec::new)?;
    }
    if expand.no_matching_types {
        return Ok(());
    }
    // In the order they are come to: those of one depth follow each other.
    let mut reached = vec![Reached {
        node: from,
        by: None,
        branch: 0,
        depth: 0,
    }];
    let mut seen: HashMap<NodeId, u32, ByNode> = HashMap::from_iter([(from, 0)]);
    let mut back: Option<Vec<Relationship>> = None;
    let (mut frontier, mut depth) = (0..1, 0);
    while !frontier.is_empty() && max.is_none_or(|max| depth < max) {
        ctx.budget.check_deadline()?;
        for at in frontier.clone() {
            let Reached {
                node: current,
                by: came,
                branch,
                ..
            } = reached[at];
            let mut visit = |edge: EdgeRef, cf| -> Result<(), Flow> {
                ctx.budget.tick()?;
                let rel = relationship(current, &edge, cf);
                // A way back, when this closes one: of the start itself, or, where ways go both
                // ways, of two that left the start by different relationships.
                let there = seen.get(&edge.other).map(|at| *at as usize);
                let closes = match there {
                    None => None,
                    _ if min == 0 => return Ok(()),
                    Some(0) => came.is_none_or(|(by, _)| by != rel).then_some(0),
                    Some(there) => (expand.direction == Direction::Both
                        && at != 0
                        && reached[there].branch != branch)
                        .then_some(there),
                };
                if closes.is_none() && there.is_some() {
                    return Ok(());
                }
                // Many ways close one. Only a shorter one is worth putting together.
                let long = closes.map(|there| (depth + 1 + reached[there].depth) as usize);
                if long.is_some_and(|long| back.as_ref().is_some_and(|back| long >= back.len()))
                    || rel_used(row, &expand.distinct_from, &rel)
                    || ctx.visibility.is_some() && !graph::visible(ctx, edge.other)?
                    || !rel_props_ok(ctx, &expand.rel_props, &rel, row)?
                {
                    return Ok(());
                }
                if let Some(there) = closes {
                    let mut way = way_to(&reached, at);
                    way.push(rel);
                    way.extend(way_to(&reached, there).into_iter().rev());
                    back = Some(way);
                    return Ok(());
                }
                // The entry, its place by node, and the room a growing list and map leave.
                ctx.budget.charge(4 * std::mem::size_of::<Reached>() + 64)?;
                let place = reached.len() as u32;
                seen.insert(edge.other, place);
                reached.push(Reached {
                    node: edge.other,
                    by: Some((rel, at as u32)),
                    branch: if at == 0 { place } else { branch },
                    depth: depth + 1,
                });
                offer(edge.other, &|| way_to(&reached, place as usize))
            };
            adjacency(
                ctx,
                current,
                None,
                expand.direction,
                &expand.types,
                &mut visit,
            )?;
        }
        (frontier, depth) = (frontier.end..reached.len(), depth + 1);
    }
    match back {
        Some(way) if max.is_none_or(|max| way.len() <= max as usize) => {
            offer(from, &|| way.clone())
        }
        _ => Ok(()),
    }
}

/// `MATCH (a)-[rs*]->(b)` where `rs` is already a list of relationships: the path is that list.
fn follow(
    ctx: &Context<'_, '_>,
    expand: &Expand,
    row: Row,
    from: NodeId,
    (min, max): (u32, Option<u32>),
    next: &mut Emit<'_>,
) -> Result<(), Flow> {
    let items = match &row[expand.rel] {
        Val::List(items) => items.clone(),
        Val::Null => return Ok(()),
        other => {
            return Err(ExecError::statement(
                TYPE,
                format!(
                    "expected a list of relationships, found {}",
                    other.type_name()
                ),
            )
            .into())
        }
    };
    let hops = items.len();
    if hops < min as usize || max.is_some_and(|max| hops > max as usize) {
        return Ok(());
    }
    let mut order: Vec<&Val> = items.iter().collect();
    if expand.reversed {
        order.reverse();
    }
    let others: Vec<usize> = expand
        .distinct_from
        .iter()
        .copied()
        .filter(|slot| *slot != expand.rel)
        .collect();
    let mut current = from;
    for (index, item) in order.iter().enumerate() {
        let Val::Rel(rel) = item else {
            return Ok(());
        };
        let other = if rel.source == current && expand.direction != Direction::In {
            rel.target
        } else if rel.target == current && expand.direction != Direction::Out {
            rel.source
        } else {
            return Ok(());
        };
        if expand.no_matching_types
            || !(expand.types.is_empty() || expand.types.contains(&rel.edge_type))
            || order[..index].contains(item)
            || rel_used(&row, &others, rel)
            || !rel_props_ok(ctx, &expand.rel_props, rel, &row)?
            || (ctx.visibility.is_some() && !graph::visible(ctx, other)?)
        {
            return Ok(());
        }
        current = other;
    }
    if expand.to.bound && row[expand.to.slot] != Val::Node(current)
        || !node_ok(ctx, &expand.to, current, &row)?
    {
        return Ok(());
    }
    let mut next_row = row;
    next_row[expand.to.slot] = Val::Node(current);
    next(next_row)
}

#[allow(clippy::too_many_arguments)]
fn var_length(
    ctx: &Context<'_, '_>,
    expand: &Expand,
    row: &[Val],
    current: NodeId,
    depth: u32,
    min: u32,
    max: Option<u32>,
    path: &mut Vec<Relationship>,
    next: &mut Emit<'_>,
) -> Result<(), Flow> {
    ctx.budget.check_deadline()?;
    if depth > 1024 {
        return Err(
            ExecError::Semantic("variable-length expansion deeper than 1024 hops".into()).into(),
        );
    }
    if depth >= min {
        let end_ok = if expand.to.bound {
            row[expand.to.slot] == Val::Node(current) && node_ok(ctx, &expand.to, current, row)?
        } else {
            node_ok(ctx, &expand.to, current, row)?
        };
        if end_ok && expand.counted {
            next(vec![])?;
        } else if end_ok {
            let mut rels: Vec<Val> = path.iter().copied().map(Val::Rel).collect();
            if expand.reversed {
                rels.reverse();
            }
            let mut next_row = row.to_vec();
            next_row[expand.rel] = Val::List(rels.into());
            next_row[expand.to.slot] = Val::Node(current);
            ctx.budget.row(&next_row)?;
            next(next_row)?;
        }
    }
    if expand.no_matching_types || max.is_some_and(|max| depth >= max) {
        return Ok(());
    }
    adjacency(
        ctx,
        current,
        None,
        expand.direction,
        &expand.types,
        &mut |edge, cf| {
            let rel = relationship(current, &edge, cf);
            if path.contains(&rel) || rel_used(row, &expand.distinct_from, &rel) {
                return Ok(());
            }
            if ctx.visibility.is_some() && !graph::visible(ctx, edge.other)? {
                return Ok(());
            }
            if !rel_props_ok(ctx, &expand.rel_props, &rel, row)? {
                return Ok(());
            }
            path.push(rel);
            let result = var_length(
                ctx,
                expand,
                row,
                edge.other,
                depth + 1,
                min,
                max,
                path,
                next,
            );
            path.pop();
            result
        },
    )
}

#[cfg(test)]
mod merge_budget_tests {
    use super::*;

    fn with_projection_context(limit: usize, check: impl FnOnce(&Context<'_, '_>)) {
        use brainwire_store::db::{Database, Resources, StoreConfig};
        let directory = tempfile::tempdir().unwrap();
        let db =
            Database::open(directory.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
        let txn = db.begin();
        let catalog = Catalog {
            version: 1,
            node_types: vec![],
            edge_types: vec![],
            streams: vec![],
            virtual_source: None,
        };
        let params = BTreeMap::new();
        let vars = Vars::default();
        let param_vals = BTreeMap::from([("payload".into(), Val::Str("x".repeat(16 << 10)))]);
        let budget = Budget::new(
            ExecutionLimits {
                memory_bytes: limit,
                timeout: None,
            },
            None,
        );
        let context = Context {
            txn: &txn,
            catalog: &catalog,
            params: &params,
            budget: &budget,
            visibility: None,
            checkpoint_dir: None,
            vars: &vars,
            cache: None,
            param_vals: Some(&param_vals),
            in_sets: None,
            partition: None,
            hybrid: None,
        };
        check(&context);
    }

    #[test]
    fn unlabeled_relationship_scan_respects_owner_partition() {
        use brainwire_core::schema::GraphMapping;
        use brainwire_store::db::{Database, Resources, StoreConfig};

        let directory = tempfile::tempdir().unwrap();
        let db =
            Database::open(directory.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
        let mapping: GraphMapping = serde_json::from_str(
            r#"{"version":"1","nodes":[{"label":"A"},{"label":"B"}],"edges":[{"type":"LINK","from":{"label":"A"},"to":{"label":"B"}}]}"#,
        )
        .unwrap();
        db.apply_ontology(&mapping).unwrap();
        let params = BTreeMap::new();
        crate::execute(
            &db,
            "CREATE (a:A {entity_id:'a'}), (b:A {entity_id:'b'}), (c:B {entity_id:'c'}), (a)-[:LINK]->(c), (b)-[:LINK]->(c)",
            &params,
        )
        .unwrap();

        let txn = db.begin();
        let catalog = db.catalog().unwrap().unwrap();
        let budget = Budget::new(ExecutionLimits::default(), None);
        let vars = Vars::default();
        let context = Context {
            txn: &txn,
            catalog: &catalog,
            params: &params,
            budget: &budget,
            visibility: None,
            checkpoint_dir: None,
            vars: &vars,
            cache: None,
            param_vals: None,
            in_sets: None,
            partition: None,
            hybrid: None,
        };
        let plan = plan::plan(&parse("MATCH (n)-[:LINK]->() RETURN n").unwrap(), &context).unwrap();
        let Op::Match(matched) = &plan.parts[0].ops[0] else {
            panic!("expected match");
        };
        let owner_slot = plan.vars.slot("n").unwrap();
        let a = store::find_by_entity_id(&txn, "a", None).unwrap()[0];
        let b = store::find_by_entity_id(&txn, "b", None).unwrap()[0];
        let context = Context {
            vars: &plan.vars,
            partition: Some((owner_slot, b, NodeId(b.0 + 1))),
            hybrid: None,
            ..context
        };
        let mut owners = Vec::new();
        finish(run_match(
            &context,
            matched,
            vec![Val::Null; plan.vars.len()],
            &mut |row| {
                owners.push(row[owner_slot].clone());
                Ok(())
            },
        ))
        .unwrap();
        assert_ne!(a, b);
        assert_eq!(owners, vec![Val::Node(b)]);
    }

    fn projection(distinct: bool, aggregate: Option<AggPlan>) -> ProjectPlan {
        ProjectPlan {
            items: vec![(Expr::Param("payload".into()), 0)],
            aggregate,
            distinct,
            order: vec![],
            skip: None,
            limit: None,
            where_: None,
            presorted: false,
            by_entity: false,
            page: None,
        }
    }

    #[test]
    fn distinct_refusal_does_not_store_an_unadmitted_key() {
        with_projection_context(24 << 10, |ctx| {
            let plan = projection(true, None);
            let mut acc = Accumulator::new(&plan, ctx).unwrap();
            assert!(matches!(
                acc.push(ctx, vec![Val::Null]),
                Err(Flow::Error(ExecError::MemoryLimit { .. }))
            ));
            assert!(
                acc.distinct.is_empty(),
                "refused DISTINCT retained its deep-cloned key"
            );
            assert!(acc.out.rows.is_empty());
        });
    }

    #[test]
    fn aggregate_distinct_refusal_does_not_store_an_unadmitted_key() {
        with_projection_context(24 << 10, |ctx| {
            let plan = projection(
                false,
                Some(AggPlan {
                    keys: vec![],
                    aggs: vec![AggSpec {
                        func: "count".into(),
                        distinct: true,
                        arg: Some(Expr::Param("payload".into())),
                        fraction: None,
                        slot: 0,
                        partial: None,
                    }],
                }),
            );
            let mut acc = Accumulator::new(&plan, ctx).unwrap();
            assert!(matches!(
                acc.push(ctx, vec![Val::Null]),
                Err(Flow::Error(ExecError::MemoryLimit { .. }))
            ));
            assert!(
                acc.group_list[0].seen[0].as_ref().unwrap().is_empty(),
                "refused aggregate DISTINCT retained its deep-cloned key"
            );
            assert!(matches!(acc.group_list[0].states[0], AggState::Count(0)));
        });
    }

    #[test]
    fn grouping_admits_both_retained_key_copies() {
        with_projection_context(40 << 10, |ctx| {
            let plan = projection(
                false,
                Some(AggPlan {
                    keys: vec![0],
                    aggs: vec![AggSpec {
                        func: "count".into(),
                        distinct: false,
                        arg: None,
                        fraction: None,
                        partial: None,
                        slot: 1,
                    }],
                }),
            );
            let mut acc = Accumulator::new(&plan, ctx).unwrap();
            assert!(matches!(
                acc.push(ctx, vec![Val::Null; 2]),
                Err(Flow::Error(ExecError::MemoryLimit { .. }))
            ));
            assert!(acc.groups.is_empty());
            assert!(acc.group_list.is_empty());
        });
    }

    #[test]
    fn duplicate_distinct_inputs_do_not_reserve_again() {
        for aggregate in [false, true] {
            with_projection_context(96 << 10, |ctx| {
                let agg = aggregate.then(|| AggPlan {
                    keys: vec![],
                    aggs: vec![AggSpec {
                        func: "count".into(),
                        distinct: true,
                        arg: Some(Expr::Param("payload".into())),
                        fraction: None,
                        slot: 0,
                        partial: None,
                    }],
                });
                let plan = projection(!aggregate, agg);
                let mut acc = Accumulator::new(&plan, ctx).unwrap();
                assert!(acc.push(ctx, vec![Val::Null]).is_ok());
                let remaining = ctx.budget.remaining();
                for _ in 0..3 {
                    assert!(acc.push(ctx, vec![Val::Null]).is_ok());
                }
                assert_eq!(ctx.budget.remaining(), remaining);
                if aggregate {
                    assert!(matches!(acc.group_list[0].states[0], AggState::Count(1)));
                } else {
                    assert_eq!(acc.out.rows.len(), 1);
                }
            });
        }
    }

    fn run_union_with_budget(query: &str, limit: usize) -> (Result<usize, ExecError>, usize) {
        use brainwire_store::db::{Database, Resources, StoreConfig};
        let directory = tempfile::tempdir().unwrap();
        let db =
            Database::open(directory.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
        let mut txn = db.begin();
        let catalog = Catalog {
            version: 1,
            node_types: vec![],
            edge_types: vec![],
            streams: vec![],
            virtual_source: None,
        };
        let params = BTreeMap::from([
            ("left".into(), Value::Str("x".repeat(16 << 10))),
            ("right".into(), Value::Str("y".repeat(16 << 10))),
        ]);
        let vars = Vars::default();
        let param_vals = BTreeMap::from([
            ("left".into(), Val::Str("x".repeat(16 << 10))),
            ("right".into(), Val::Str("y".repeat(16 << 10))),
        ]);
        let budget = Budget::new(
            ExecutionLimits {
                memory_bytes: limit,
                timeout: None,
            },
            None,
        );
        let context = Context {
            txn: &txn,
            catalog: &catalog,
            params: &params,
            budget: &budget,
            visibility: None,
            checkpoint_dir: None,
            vars: &vars,
            cache: None,
            param_vals: Some(&param_vals),
            in_sets: None,
            partition: None,
            hybrid: None,
        };
        let plan = plan::plan(&parse(query).unwrap(), &context).unwrap();
        let env = Env {
            planned: &catalog,
            newer: Default::default(),
            params: &params,
            budget: &budget,
            visibility: None,
            checkpoint_dir: None,
            vars: &plan.vars,
            cache: NodeCache::default(),
            param_vals: &param_vals,
            in_sets: Default::default(),
            hybrid: None,
        };
        let result = execute_rows(&mut txn, &env, &plan).map(|(_, rows, _)| rows.len());
        (result, budget.high_water())
    }

    #[test]
    fn union_distinct_admits_its_retained_key_copies() {
        let all = "RETURN $left AS x UNION ALL RETURN $right AS x";
        let unique = "RETURN $left AS x UNION RETURN $right AS x";
        let (result, peak) = run_union_with_budget(all, 1 << 20);
        assert_eq!(result.unwrap(), 2);
        let limit = peak + (8 << 10);
        assert_eq!(run_union_with_budget(all, limit).0.unwrap(), 2);
        assert!(matches!(
            run_union_with_budget(unique, limit).0,
            Err(ExecError::MemoryLimit { .. })
        ));
    }

    #[test]
    fn terminal_projection_moves_unique_payloads_and_only_clones_repeated_slots() {
        let payload = "payload".repeat(1024);
        let pointer = payload.as_ptr();
        let projected = project_output(
            vec![
                Val::Int(1),
                Val::Str(payload),
                Val::Str("unreturned".into()),
            ],
            &output_slots(&[1, 0, 1]),
        );
        assert_eq!(projected[1], Val::Int(1));
        let (Val::Str(first), Val::Str(last)) = (&projected[0], &projected[2]) else {
            panic!("expected string columns")
        };
        assert_eq!(first, last);
        assert_eq!(
            last.as_ptr(),
            pointer,
            "last occurrence must retain original allocation"
        );
        assert_ne!(
            first.as_ptr(),
            pointer,
            "earlier occurrence needs its own allocation"
        );
    }

    fn tiny_budget() -> Budget<'static> {
        Budget::new(
            ExecutionLimits {
                memory_bytes: 1,
                timeout: None,
            },
            None,
        )
    }

    #[test]
    fn optional_raw_scan_cache_does_not_consume_projection_headroom() {
        use brainwire_core::schema::GraphMapping;
        use brainwire_store::db::{Database, Resources, StoreConfig};

        let directory = tempfile::tempdir().unwrap();
        let db =
            Database::open(directory.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
        let mapping: GraphMapping = serde_json::from_str(
            r#"{"version":"1","nodes":[{"label":"Doc","properties":["title","unused"]}],"edges":[]}"#,
        ).unwrap();
        db.apply_ontology(&mapping).unwrap();
        crate::execute(
            &db,
            "CREATE (:Doc {entity_id:'synthetic', title:'small', unused:$unused})",
            &BTreeMap::from([("unused".into(), Value::Str("u".repeat(40 << 10)))]),
        )
        .unwrap();
        let catalog = db.catalog().unwrap().unwrap();
        let params = BTreeMap::from([("payload".into(), Value::Str("p".repeat(8 << 10)))]);
        let param_vals = BTreeMap::from([("payload".into(), Val::Str("p".repeat(8 << 10)))]);
        let query = parse("MATCH (d:Doc) RETURN d.title AS title, $payload AS payload").unwrap();
        let run = |enabled: bool, limit: usize| {
            let txn = db.begin();
            let vars = Vars::default();
            let budget = Budget::new(
                ExecutionLimits {
                    memory_bytes: limit,
                    timeout: None,
                },
                None,
            );
            let cache = NodeCache::default();
            let context = Context {
                txn: &txn,
                catalog: &catalog,
                params: &params,
                budget: &budget,
                visibility: None,
                checkpoint_dir: None,
                vars: &vars,
                cache: enabled.then_some(&cache),
                param_vals: Some(&param_vals),
                in_sets: None,
                partition: None,
                hybrid: None,
            };
            let plan = plan::plan(&query, &context).unwrap();
            let env = Env {
                planned: &catalog,
                newer: Default::default(),
                params: &params,
                budget: &budget,
                visibility: None,
                checkpoint_dir: None,
                vars: &plan.vars,
                cache,
                param_vals: &param_vals,
                in_sets: Default::default(),
                hybrid: None,
            };
            let mut context = env.ctx(&txn);
            context.cache = enabled.then_some(&env.cache);
            let part = lazy_part(&plan).expect("the real query uses the lazy scan pipeline");
            assert!(matches!(&part.ops[0], Op::Match(matched)
                if matches!(&matched.steps[0].kind,
                    StepKind::Anchor(node) if matches!(node.access, Access::Scan))));
            let mut rows = Vec::new();
            let result = stream_part(&context, &env, part, &mut |row, _| {
                rows.push(row);
                true
            });
            let cache_len = env
                .cache
                .0
                .borrow()
                .as_ref()
                .map_or(0, |(_, raw)| raw.len());
            (result, rows, budget.high_water(), cache_len)
        };
        let (uncached, expected, uncached_peak, no_cache_len) = run(false, 64 << 10);
        uncached.unwrap();
        assert_eq!(no_cache_len, 0);
        assert_eq!(
            expected,
            vec![vec![
                Out::Value(Value::Str("small".into())),
                Out::Value(Value::Str("p".repeat(8 << 10)))
            ]]
        );
        let (cached, rows, cached_peak, cache_len) = run(true, 64 << 10);
        println!("uncached limit=65536 result=ok peak={uncached_peak} cache_len={no_cache_len}");
        println!("cached limit=65536 result={cached:?} peak={cached_peak} cache_len={cache_len}");
        cached.unwrap();
        assert_eq!(rows, expected);
        assert_eq!(cache_len, 0, "scan must not retain optional raw-row bytes");
        let (roomy, actual, roomy_peak, roomy_cache) = run(true, 1 << 20);
        roomy.unwrap();
        println!("cached limit=1048576 result=ok peak={roomy_peak} cache_len={roomy_cache}");
        assert_eq!(
            actual, expected,
            "the same query with enough headroom succeeds"
        );
    }

    #[test]
    fn cache_reuses_capacity_and_skipped_growth_keeps_previous_value() {
        let cache = NodeCache::default();
        let budget = Budget::new(
            ExecutionLimits {
                memory_bytes: 2500,
                timeout: None,
            },
            None,
        );
        cache_node_value(&cache, &budget, NodeId(1), &[7; 1024]).unwrap();
        let remaining = budget.remaining();
        cache_node_value(&cache, &budget, NodeId(2), &[8; 512]).unwrap();
        assert_eq!(budget.remaining(), remaining);
        cache_node_value(&cache, &budget, NodeId(3), &[9; 2048]).unwrap();
        assert_eq!(budget.remaining(), remaining);
        let slot = cache.0.borrow();
        let (id, bytes) = slot.as_ref().unwrap();
        assert_eq!(*id, NodeId(2));
        assert_eq!(bytes, &[8; 512]);
        assert_eq!(bytes.capacity(), 1024);
        drop(slot);
        cache_node_value(&cache, &budget, NodeId(2), &[9; 2048]).unwrap();
        assert!(cache.0.borrow().is_none());
        assert_eq!(budget.remaining(), remaining);
    }

    #[test]
    fn property_predicates_recheck_acl_overlay_even_with_cached_node_bytes() {
        use brainwire_core::{
            acl::{NodeAcl, ReadVisibility},
            schema::GraphMapping,
        };
        use brainwire_store::db::{Database, Resources, StoreConfig};

        let directory = tempfile::tempdir().unwrap();
        let db =
            Database::open(directory.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
        let mapping: GraphMapping = serde_json::from_str(
            r#"{"version":"1","nodes":[{"label":"Doc","properties":["title"]}],"edges":[]}"#,
        )
        .unwrap();
        db.apply_ontology(&mapping).unwrap();
        crate::execute(
            &db,
            "CREATE (:Doc {entity_id:'a',title:'A'})",
            &BTreeMap::new(),
        )
        .unwrap();
        let mut txn = db.begin();
        let catalog = db.catalog().unwrap().unwrap();
        let id = store::find_by_entity_id(&txn, "a", None).unwrap()[0];
        let raw = txn.get(Cf::Node, &id.0.to_be_bytes()).unwrap().unwrap();
        let params = BTreeMap::new();
        let vars = Vars::default();
        let cache = NodeCache::default();
        let budget = Budget::new(ExecutionLimits::default(), None);
        let visibility = Arc::new(ReadVisibility {
            principals: vec!["alice".into()],
            ..Default::default()
        });
        let check = |txn: &Txn<'_>, bound| {
            let context = Context {
                txn,
                catalog: &catalog,
                params: &params,
                budget: &budget,
                visibility: Some(&visibility),
                checkpoint_dir: None,
                vars: &vars,
                cache: Some(&cache),
                param_vals: None,
                in_sets: None,
                partition: None,
                hybrid: None,
            };
            let step = NodeStep {
                slot: 0,
                bound,
                labels: vec!["Doc".into()],
                props: vec![("title".into(), Expr::Literal(Value::Str("A".into())))],
                access: Access::Scan,
                prefetch: Default::default(),
                batch: Default::default(),
            };
            node_ok(&context, &step, id, &[])
        };
        store::set_node_acl(
            &mut txn,
            id,
            &NodeAcl {
                allow: vec!["alice".into()],
                ..Default::default()
            },
        )
        .unwrap();
        cache_node_value(&cache, &budget, id, &raw).unwrap();
        assert!(check(&txn, false).unwrap());
        assert!(cache.0.borrow().is_some());
        store::set_node_acl(&mut txn, id, &NodeAcl::default()).unwrap();
        assert!(!check(&txn, false).unwrap());
        assert!(matches!(check(&txn, true), Err(ExecError::Forbidden(_))));
    }

    #[test]
    fn denied_large_scan_values_are_not_copied_into_the_cache() {
        use brainwire_core::{acl::ReadVisibility, schema::GraphMapping};
        use brainwire_store::db::{Database, Resources, StoreConfig};
        let directory = tempfile::tempdir().unwrap();
        let db =
            Database::open(directory.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
        let mapping: GraphMapping = serde_json::from_str(
            r#"{"version":"1","nodes":[{"label":"Doc","properties":["payload"]}],"edges":[]}"#,
        )
        .unwrap();
        db.apply_ontology(&mapping).unwrap();
        crate::execute(
            &db,
            "CREATE (n:Doc {entity_id:'hidden',payload:$payload})",
            &BTreeMap::from([("payload".into(), Value::Str("x".repeat(1024 * 1024)))]),
        )
        .unwrap();
        let txn = db.begin();
        let catalog = db.catalog().unwrap().unwrap();
        let params = BTreeMap::new();
        let vars = Vars::default();
        let denied = Arc::new(ReadVisibility {
            deny_all: true,
            ..Default::default()
        });
        let cache = NodeCache::default();
        let budget = Budget::new(
            ExecutionLimits {
                memory_bytes: 128 * 1024 * 1024,
                timeout: None,
            },
            None,
        );
        let context = Context {
            txn: &txn,
            catalog: &catalog,
            params: &params,
            budget: &budget,
            visibility: Some(&denied),
            checkpoint_dir: None,
            vars: &vars,
            cache: Some(&cache),
            param_vals: None,
            in_sets: None,
            partition: None,
            hybrid: None,
        };
        let step = NodeStep {
            slot: 0,
            bound: false,
            labels: vec!["Doc".into()],
            props: vec![],
            access: Access::Scan,
            prefetch: Default::default(),
            batch: Default::default(),
        };
        let mut emitted = 0;
        finish(anchor(
            &context,
            &step,
            &[],
            vec![Val::Null],
            None,
            &mut |_| {
                emitted += 1;
                Ok(())
            },
        ))
        .unwrap();
        assert_eq!(emitted, 0);
        assert!(cache.0.borrow().is_none());

        let small_cache = NodeCache::default();
        let small_budget = Budget::new(
            ExecutionLimits {
                memory_bytes: 64 * 1024,
                timeout: None,
            },
            None,
        );
        let context = Context {
            budget: &small_budget,
            visibility: None,
            cache: Some(&small_cache),
            ..context
        };
        let mut counted = 0;
        finish(anchor(
            &context,
            &step,
            &[],
            vec![Val::Null],
            None,
            &mut |_| {
                counted += 1;
                Ok(())
            },
        ))
        .unwrap();
        assert_eq!(counted, 1);
        assert!(small_cache.0.borrow().is_none());
        let id = store::find_by_entity_id(&txn, "hidden", None).unwrap()[0];
        assert_eq!(
            graph::node_property(&context, id, "entity_id").unwrap(),
            Value::Str("hidden".into())
        );
        assert!(matches!(
            graph::node_property(&context, id, "payload"),
            Err(ExecError::MemoryLimit { .. })
        ));
    }

    #[test]
    fn collect_and_numeric_merge_reject_growth_before_mutating_state() {
        let mut collected = AggState::Collect(vec![Val::Int(1)]);
        assert!(matches!(
            merge_state(
                &mut collected,
                AggState::Collect(vec![Val::Str("payload".into())]),
                &tiny_budget()
            ),
            Err(ExecError::MemoryLimit { .. })
        ));
        assert!(matches!(collected, AggState::Collect(ref values) if values.len() == 1));
        let mut numeric = AggState::Stdev(vec![1.0]);
        assert!(matches!(
            merge_state(&mut numeric, AggState::Stdev(vec![2.5]), &tiny_budget()),
            Err(ExecError::MemoryLimit { .. })
        ));
        assert!(matches!(numeric, AggState::Stdev(ref values) if values == &[1.0]));
        let mut discrete = AggState::Discrete(vec![Val::Int(9007199254740993)]);
        assert!(matches!(
            merge_state(
                &mut discrete,
                AggState::Discrete(vec![Val::Float(1.5)]),
                &tiny_budget()
            ),
            Err(ExecError::MemoryLimit { .. })
        ));
        assert!(
            matches!(discrete, AggState::Discrete(ref values) if matches!(values.as_slice(), [Val::Int(9007199254740993)]))
        );
    }

    #[test]
    fn merge_keeps_collect_order_and_numeric_values_with_budget() {
        let budget = Budget::new(
            ExecutionLimits {
                memory_bytes: 4096,
                timeout: None,
            },
            None,
        );
        let mut collected = AggState::Collect(vec![Val::Int(1)]);
        merge_state(
            &mut collected,
            AggState::Collect(vec![Val::Int(2)]),
            &budget,
        )
        .unwrap();
        assert!(
            matches!(collected, AggState::Collect(ref values) if matches!(values.as_slice(), [Val::Int(1), Val::Int(2)]))
        );
        let mut numeric = AggState::Stdev(vec![1.0]);
        merge_state(&mut numeric, AggState::Stdev(vec![2.5]), &budget).unwrap();
        assert!(matches!(numeric, AggState::Stdev(ref values) if values == &[1.0, 2.5]));
        let mut discrete = AggState::Discrete(vec![Val::Int(9007199254740993)]);
        merge_state(
            &mut discrete,
            AggState::Discrete(vec![Val::Float(1.5)]),
            &budget,
        )
        .unwrap();
        assert!(
            matches!(discrete, AggState::Discrete(ref values) if matches!(values.as_slice(), [Val::Int(9007199254740993), Val::Float(1.5)]))
        );
    }
    #[test]
    fn discrete_merge_orders_equal_numeric_types_and_signed_zero() {
        for reverse in [false, true] {
            let budget = Budget::new(
                ExecutionLimits {
                    memory_bytes: 4096,
                    timeout: None,
                },
                None,
            );
            let mut left = vec![Val::Int(2), Val::Float(0.0)];
            let mut right = vec![Val::Float(2.0), Val::Float(-0.0)];
            if reverse {
                std::mem::swap(&mut left, &mut right);
            }
            let mut state = AggState::Discrete(left);
            merge_state(&mut state, AggState::Discrete(right), &budget).unwrap();
            let AggState::Discrete(mut values) = state else {
                unreachable!()
            };
            values.sort_unstable_by(discrete_cmp);
            assert!(
                matches!(values.as_slice(), [Val::Float(negative), Val::Float(positive), Val::Int(2), Val::Float(two)]
                if negative.to_bits() == (-0.0_f64).to_bits() && positive.to_bits() == 0.0_f64.to_bits() && *two == 2.0)
            );
        }
    }
}

#[cfg(test)]
pub(super) mod hop_tests;

#[cfg(test)]
mod ahead_tests;
