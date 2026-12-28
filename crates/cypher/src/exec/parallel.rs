//! Parallel label (or whole-graph) scans for aggregating and top-k projections: the anchor
//! label's id range is split across worker threads, each with its own query
//! guard share and accumulator, and the partial results are merged in scan
//! order on the calling thread. Visibility-restricted scans filter each worker.
//! A `MATCH` that runs once for each of many rows is split by those rows in the same way.
use super::plan::*;
use super::run::{stream, Accumulator, Emit, Flow, Row, Rows};
use super::*;
use brainwire_core::threads::spawn_scoped;
use brainwire_store::graph as store;

/// Labels smaller than this scan on the calling thread.
const MIN_NODES: u64 = 50_000;
pub(super) const MAX_WORKERS: usize = 8;
/// Fewer rows than this are matched on the calling thread.
const MIN_ROWS: usize = 256;

/// How many threads scan depends on every node of the label, and each has only a share of the
/// memory limit. Where that is too little for a reader who is not shown them all, `work` leaves
/// the scan to one thread, whose need depends only on what the reader sees. So does a split of
/// `rows`, which one thread may have had the memory for.
fn or_one_thread<T>(
    ctx: &Context<'_, '_>,
    rows: usize,
    work: impl FnOnce() -> Result<Option<T>, ExecError>,
) -> Result<Option<T>, ExecError> {
    let (used, retained) = (ctx.budget.scope(), ctx.budget.retained());
    match work() {
        Err(ExecError::MemoryLimit { .. }) if rows > 1 || graph::id_key(ctx).is_some() => {
            ctx.budget
                .release(ctx.budget.retained().saturating_sub(retained));
            Ok(None)
        }
        result => {
            // What it charged stays charged.
            std::mem::forget(used);
            result
        }
    }
}

pub(super) fn project(
    ctx: &Context<'_, '_>,
    segment: &[Op],
    projection: &ProjectPlan,
    input: &[Row],
) -> Result<Option<Rows>, ExecError> {
    if input.is_empty() || projection.distinct || projection.presorted {
        return Ok(None);
    }
    match &projection.aggregate {
        // The distinct values of two workers merge in no particular order, which these do not
        // depend on (a collect keeps its own). A sum of floats does.
        Some(agg)
            if agg.aggs.iter().any(|a| {
                a.distinct && !matches!(a.func.as_str(), "count" | "min" | "max" | "collect")
            }) =>
        {
            return Ok(None)
        }
        Some(_) => {}
        None if projection.order.is_empty() || projection.limit.is_none() => return Ok(None),
        None => {}
    }
    // Nothing is asked for: one thread stops at the first row, before a later one can fail.
    if (projection.limit.as_ref()).is_some_and(|e| matches!(eval::limit(e, ctx), Ok(0))) {
        return Ok(None);
    }
    or_one_thread(ctx, input.len(), || {
        let Some(partials) = split(ctx, segment, input, |index, worker, segment, rows| {
            let mut acc = Accumulator::new(projection, worker)?.with_origin(index);
            each(worker, segment, rows, &mut |row| acc.push(worker, row))?;
            acc.flush_if_spilled(worker).map(|()| acc)
        })?
        else {
            return Ok(None);
        };
        let mut merged = Accumulator::new(projection, ctx)?;
        for partial in partials {
            merged.merge(ctx, partial?)?;
        }
        merged.finish(ctx).map(Some)
    })
}

/// A final streaming segment (no blocking projection): each worker collects
/// its rows and the chunks are concatenated in id order, exactly the order
/// of a sequential scan.
pub(super) fn collect(
    ctx: &Context<'_, '_>,
    segment: &[Op],
    input: &[Row],
) -> Result<Option<Vec<Row>>, ExecError> {
    or_one_thread(ctx, input.len(), || {
        let Some(partials) = split(ctx, segment, input, |_, worker, segment, input| {
            let mut rows = vec![];
            each(worker, segment, input, &mut |row| {
                worker.budget.retain_row(&row)?;
                rows.push(row);
                Ok(())
            })?;
            Ok(rows)
        })?
        else {
            return Ok(None);
        };
        let mut rows = vec![];
        for partial in partials {
            for row in partial? {
                ctx.budget.retain_row(&row)?;
                rows.push(row);
            }
        }
        Ok(Some(rows))
    })
}

/// Runs `segment` over a worker's share of the rows.
fn each(
    ctx: &Context<'_, '_>,
    segment: &[Op],
    rows: &[Row],
    emit: &mut Emit<'_>,
) -> Result<(), ExecError> {
    for row in rows {
        let _scope = ctx.budget.scope();
        ctx.budget.row(row)?;
        match stream(ctx, segment, row.clone(), emit) {
            Ok(()) => {}
            Err(Flow::Stop) => break,
            Err(Flow::Error(error)) => return Err(error),
        }
    }
    Ok(())
}

/// Run `work` on every chunk of the segment's anchor label scan, or of the rows when there are
/// many. `None` when the segment starts with neither.
fn split<'p, T: Send>(
    ctx: &Context<'_, '_>,
    segment: &'p [Op],
    input: &[Row],
    work: impl Fn(usize, &Context<'_, '_>, &'p [Op], &[Row]) -> Result<T, ExecError> + Sync,
) -> Result<Option<Vec<Result<T, ExecError>>>, ExecError> {
    if input.len() != 1 {
        let threads = threads();
        if input.len() < MIN_ROWS
            || threads < 2
            || ctx.hybrid.is_some()
            || !segment.iter().any(|op| matches!(op, Op::Match(_)))
        {
            return Ok(None);
        }
        let shares: Vec<&[Row]> = input.chunks(input.len().div_ceil(threads)).collect();
        return run_workers(ctx, vec![None; shares.len()], |index, worker| {
            work(index, worker, segment, shares[index])
        })
        .map(Some);
    }
    let Some(scan) = streaming_scan(ctx, segment)? else {
        return Ok(None);
    };
    let partitions = scan
        .ranges
        .iter()
        .map(|&(start, end)| Some((scan.slot, start, end)))
        .collect();
    run_workers(ctx, partitions, |index, worker| {
        work(index, worker, segment, input)
    })
    .map(Some)
}

fn threads() -> usize {
    std::thread::available_parallelism()
        .map_or(1, |n| n.get())
        .min(MAX_WORKERS)
}

/// `work` on `workers` threads, each with its share of the budget; on this one for a single
/// worker. The first error wins.
pub(super) fn on_workers<T: Send>(
    ctx: &Context<'_, '_>,
    workers: usize,
    work: impl Fn(usize, &Context<'_, '_>) -> Result<T, ExecError> + Sync,
) -> Result<Vec<T>, ExecError> {
    if workers < 2 {
        return Ok(vec![work(0, ctx)?]);
    }
    run_workers(ctx, vec![None; workers], work)?
        .into_iter()
        .collect()
}

fn run_workers<T: Send>(
    ctx: &Context<'_, '_>,
    partitions: Vec<Option<(usize, NodeId, NodeId)>>,
    work: impl Fn(usize, &Context<'_, '_>) -> Result<T, ExecError> + Sync,
) -> Result<Vec<Result<T, ExecError>>, ExecError> {
    let workers = partitions.len();
    let mut reservations: Vec<_> = partitions
        .iter()
        .map(|_| ctx.budget.worker_reservation())
        .collect();
    let budgets: Vec<_> = reservations
        .iter()
        .map(|reservation| ctx.budget.fork(workers, reservation.as_ref()))
        .collect();
    let (txn, catalog, params, vars, param_vals, in_sets, checkpoint_dir, visibility) = (
        ctx.txn,
        ctx.catalog,
        ctx.params,
        ctx.vars,
        ctx.param_vals,
        ctx.in_sets,
        ctx.checkpoint_dir,
        ctx.visibility,
    );
    let verdicts = ctx.cache.map(|cache| cache.4.clone()).unwrap_or_default();
    let work = &work;
    // Memory of this thread, and of each worker that is done, waits for the last worker.
    let parked = ctx.budget.park();
    let partials: Result<Vec<_>, ExecError> = std::thread::scope(|scope| {
        let handles: Result<Vec<_>, _> = partitions
            .into_iter()
            .zip(budgets)
            .enumerate()
            .map(|(index, (partition, budget))| {
                let verdicts = verdicts.clone();
                spawn_scoped(scope, move || {
                    let cache = NodeCache::worker(verdicts);
                    let worker = Context {
                        txn,
                        catalog,
                        params,
                        budget: &budget,
                        visibility,
                        checkpoint_dir,
                        vars,
                        cache: Some(&cache),
                        param_vals,
                        in_sets,
                        partition,
                        hybrid: None,
                    };
                    let result = work(index, &worker);
                    // What still coexists with the merge: a spilled worker gave its peak back.
                    (result, budget.held(), budget.park())
                })
            })
            .collect();
        // Without one of them there is no answer; the scope waits for the others.
        Ok(handles?
            .into_iter()
            .map(|handle| handle.join().expect("scan worker panicked"))
            .collect())
    });
    drop(parked);
    let partials = partials?;
    if let Err(error) = ctx.budget.absorb_worker_reservations(
        &mut reservations,
        partials.iter().map(|(_, high_water, _)| *high_water),
    ) {
        drop(partials);
        return Err(error);
    }
    Ok(partials.into_iter().map(|(result, ..)| result).collect())
}

/// Immutable partitioning decided before any streaming output is emitted.
pub(super) struct StreamingScan {
    ranges: Vec<(NodeId, NodeId)>,
    slot: usize,
}
pub(super) fn streaming_scan(
    ctx: &Context<'_, '_>,
    segment: &[Op],
) -> Result<Option<StreamingScan>, ExecError> {
    // Virtual values live in a per-RUN arena the workers cannot share.
    if ctx.hybrid.is_some() {
        return Ok(None);
    }
    let Some(Op::Match(matched)) = segment.first() else {
        return Ok(None);
    };
    let Some(StepKind::Anchor(anchor)) = matched.steps.first().map(|s| &s.kind) else {
        return Ok(None);
    };
    if matched.optional
        || anchor.bound
        || anchor.labels.len() > 1
        || matches!(anchor.access, Access::Bound | Access::Empty)
    {
        return Ok(None);
    }
    // One label, or every one: a range of ids may cross labels, whose ids follow each other.
    let types: Vec<TypeId> = match anchor.labels.first() {
        Some(label) => vec![ctx.catalog.node_type(label).expect("validated label").id],
        None => ctx.catalog.node_types.iter().map(|ty| ty.id).collect(),
    };
    if types.is_empty() || !types.is_sorted() {
        return Ok(None);
    }
    let bounds = types
        .iter()
        .map(|&ty| store::node_seq_bound(ctx.txn, ty))
        .collect::<Result<Vec<_>, _>>()?;
    let bound = bounds.iter().sum::<u64>();
    let workers = threads();
    if bound < MIN_NODES || workers < 2 {
        return Ok(None);
    }
    // One thread reads what an index names; the workers read the whole label.
    let share = |nodes| nodes / (2 * workers as u64);
    if !matches!(anchor.access, Access::Scan) && !super::run::wide_lookup(ctx, anchor, 0, share)? {
        return Ok(None);
    }
    let chunk = bound.div_ceil(workers as u64);
    let mut starts = Vec::with_capacity(workers + 1);
    let (mut before, mut end) = (0, NodeId(0));
    for (&ty, &nodes) in types.iter().zip(&bounds) {
        let (lo, inclusive_hi) = NodeId::type_range(0, ty).map_err(GraphError::from)?;
        while starts.len() < workers && starts.len() as u64 * chunk < before + nodes {
            starts.push(NodeId(lo.0 + starts.len() as u64 * chunk - before));
        }
        before += nodes;
        end = NodeId(inclusive_hi.0 + 1);
    }
    starts.push(end);
    let ranges: Vec<(NodeId, NodeId)> = starts.windows(2).map(|w| (w[0], w[1])).collect();
    Ok(Some(StreamingScan {
        ranges,
        slot: anchor.slot,
    }))
}

type OwnedRow = (Vec<Out>, usize, QueryOutputLease);

/// The coordinator owns no row budget: each worker's fixed share covers its
/// scratch state and all of its output leases, including rows already delivered.
pub(super) fn stream_leased(
    ctx: &Context<'_, '_>,
    part: &Part,
    scan: StreamingScan,
    cancellation: &std::sync::Arc<std::sync::atomic::AtomicBool>,
    sink: &mut dyn FnMut(Vec<Out>, usize, QueryOutputLease) -> bool,
) -> Result<(), ExecError> {
    use std::sync::{atomic::Ordering, mpsc, Mutex};
    let workers = scan.ranges.len();
    let reservations: Vec<_> = scan
        .ranges
        .iter()
        .map(|_| ctx.budget.worker_reservation())
        .collect();
    let budgets: Vec<_> = reservations
        .iter()
        .map(|reservation| ctx.budget.fork(workers, reservation.as_ref()))
        .collect();
    let (txn, catalog, params, vars, param_vals, in_sets, checkpoint_dir, visibility) = (
        ctx.txn,
        ctx.catalog,
        ctx.params,
        ctx.vars,
        ctx.param_vals,
        ctx.in_sets,
        ctx.checkpoint_dir,
        ctx.visibility,
    );
    let verdicts = ctx.cache.map(|cache| cache.4.clone()).unwrap_or_default();
    let outputs = super::run::output_slots(&part.outputs);
    let failure = Mutex::new(None);
    let initial = vec![val::Val::Null; vars.len()];
    let _parked = ctx.budget.park();
    std::thread::scope(|scope| {
        let mut receivers = Vec::with_capacity(workers);
        let mut handles = Vec::with_capacity(workers);
        for ((start, end), budget) in scan.ranges.into_iter().zip(budgets) {
            let (sender, receiver) = mpsc::sync_channel::<Vec<OwnedRow>>(1);
            receivers.push(receiver);
            let outputs = &outputs;
            let initial = &initial;
            let failure = &failure;
            let slot = scan.slot;
            let verdicts = verdicts.clone();
            let started = spawn_scoped(scope, move || {
                let cache = NodeCache::worker(verdicts);
                let worker = Context {
                    txn,
                    catalog,
                    params,
                    budget: &budget,
                    visibility,
                    checkpoint_dir,
                    vars,
                    cache: Some(&cache),
                    param_vals,
                    in_sets,
                    partition: Some((slot, start, end)),
                    hybrid: None,
                };
                let page_limit = (budget.remaining() / 32).clamp(1, 32 << 10);
                let mut page = Vec::new();
                let mut page_bytes = 0usize;
                let result = budget
                    .clone_row(initial)
                    .map_err(Flow::from)
                    .and_then(|row| {
                        stream(&worker, &part.ops, row, &mut |row| {
                            let _scope = budget.scope();
                            let row = super::run::project_output(row, outputs);
                            let out = graph::output_row(&worker, row)?;
                            let bytes = Budget::output_bytes(&out);
                            budget.charge(bytes)?;
                            let lease = budget.output_lease(bytes)?;
                            page.push((out, bytes, lease));
                            page_bytes = page_bytes.saturating_add(bytes);
                            if page.len() >= 64 || page_bytes >= page_limit {
                                let waited = std::time::Instant::now();
                                let sent = sender.send(std::mem::take(&mut page)).is_ok();
                                budget.extend_deadline(waited.elapsed());
                                page_bytes = 0;
                                if !sent {
                                    return Err(Flow::Stop);
                                }
                            }
                            Ok(())
                        })
                    });
                match result {
                    Ok(()) => {
                        if !page.is_empty() && !cancellation.load(Ordering::Acquire) {
                            let waited = std::time::Instant::now();
                            let _ = sender.send(page);
                            budget.extend_deadline(waited.elapsed());
                        }
                    }
                    Err(Flow::Stop) => {}
                    Err(Flow::Error(error)) => {
                        if !cancellation.swap(true, Ordering::AcqRel) {
                            *failure.lock().expect("scan error mutex poisoned") = Some(error);
                        }
                    }
                }
                // Done, but its memory stays reserved until the last worker is.
                budget.park()
            });
            match started {
                Ok(handle) => handles.push(handle),
                Err(refused) => {
                    if !cancellation.swap(true, Ordering::AcqRel) {
                        *failure.lock().expect("scan error mutex poisoned") = Some(refused.into());
                    }
                    break;
                }
            }
        }
        'ranges: for receiver in &receivers {
            if cancellation.load(Ordering::Acquire) {
                break;
            }
            while let Ok(page) = receiver.recv() {
                if cancellation.load(Ordering::Acquire) {
                    break 'ranges;
                }
                for (row, bytes, lease) in page {
                    if !sink(row, bytes, lease) {
                        cancellation.store(true, Ordering::Release);
                        break 'ranges;
                    }
                }
            }
            if cancellation.load(Ordering::Acquire) {
                break;
            }
        }
        // Closing every queue unblocks a worker waiting in send before joining it.
        drop(receivers);
        for handle in handles {
            handle.join().expect("streaming scan worker panicked");
        }
    });
    let result = failure.into_inner().expect("scan error mutex poisoned");
    result.map_or(Ok(()), Err)
}
