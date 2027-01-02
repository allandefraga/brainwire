//! Parallel label (or whole-graph) scans for aggregating and top-k projections: the anchor
//! label's id range is split across worker threads, each with its own query
//! guard share and accumulator, and the partial results are merged in scan
//! order on the calling thread. Visibility-restricted scans filter each worker.
//! A `MATCH` that runs once for each of many rows is split by those rows in the same way, and so
//! is one that starts at a few nodes, by the rows its first hops make.
use super::plan::*;
use super::run::{match_from, match_to, stream, Accumulator, Emit, Flow, Row, Rows};
use super::*;
use brainwire_core::threads::spawn_scoped;
use brainwire_store::graph as store;
use std::sync::atomic::{AtomicUsize, Ordering};

/// Labels smaller than this scan on the calling thread.
pub(super) const MIN_NODES: u64 = 50_000;
/// The same, when each node is where a hop starts: that is most of the work.
const MIN_STARTS: u64 = if cfg!(test) { 4 } else { 2_500 };
pub(super) const MAX_WORKERS: usize = 8;
/// Fewer rows than this are matched on the calling thread.
const MIN_ROWS: usize = 256;
/// Pieces of a scan for each thread. The nodes of a label are not equal work: the oldest often
/// have most of the relationships.
const PIECES: usize = 4;
/// Rows of the first hops that are worth sharing out, and the most that are kept for that.
const FANNED: usize = if cfg!(test) { 4 } else { 1024 };
const MOST_FANNED: usize = 128 * FANNED;

/// Threads that work on shares now, of every query.
static BUSY: AtomicUsize = AtomicUsize::new(0);
/// Threads counted in [`BUSY`] until dropped.
struct Lanes<'b>(&'b AtomicUsize, usize);
impl<'b> Lanes<'b> {
    /// `None` when there would be more than `cpus` of them. Each holds memory of its own, so many
    /// queries that all share out small work are slower together, and leave no room for others.
    fn take(busy: &'b AtomicUsize, threads: usize, cpus: usize) -> Option<Self> {
        let more = |now: usize| now.checked_add(threads).filter(|all| *all <= cpus);
        busy.try_update(Ordering::Relaxed, Ordering::Relaxed, more)
            .ok()
            .map(|_| Self(busy, threads))
    }
}
impl Drop for Lanes<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(self.1, Ordering::Relaxed);
    }
}

/// How many threads scan depends on every node of the label, and each has only a share of the
/// memory limit. Where that is too little, `work` leaves the scan to one thread: its need depends
/// only on what the reader sees, and it may have the memory for what the shares had not.
fn or_one_thread<T>(
    ctx: &Context<'_, '_>,
    work: impl FnOnce() -> Result<Option<T>, ExecError>,
) -> Result<Option<T>, ExecError> {
    let (used, retained) = (ctx.budget.scope(), ctx.budget.retained());
    match work() {
        Err(ExecError::MemoryLimit { .. }) => {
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
    or_one_thread(ctx, || {
        let retained = ctx.budget.retained();
        // An average is of floats whatever it is given.
        let adds = |func: &str| {
            let mut aggs = projection.aggregate.iter().flat_map(|agg| &agg.aggs);
            aggs.any(|a| a.func.as_str() == func)
        };
        let past = match adds("avg") {
            true => None,
            false => past_projections(ctx, segment, input)?,
        };
        let (segment, input) = match &past {
            Some((rest, row)) => (*rest, std::slice::from_ref(row)),
            None => (segment, input),
        };
        let few = projection.aggregate.as_ref().is_none_or(in_any_order);
        // A scan that is a key of the groups gives each of them to one worker.
        let anchor = match segment.first() {
            Some(Op::Match(matched)) => matched.steps.first(),
            _ => None,
        };
        let anchor = match anchor.map(|step| &step.kind) {
            Some(StepKind::Anchor(node)) => Some(node.slot),
            _ => None,
        };
        let apart = projection.aggregate.as_ref().is_some_and(|agg| {
            let mut keys = agg.keys.iter().map(|key| &projection.items[*key].0);
            let is = |e: &Expr| matches!(e, Expr::Var(name) if ctx.vars.slot(name) == anchor);
            // Past a `WITH` that leaves it out, the name may be of something else.
            let kept = |op: &Op| match op {
                Op::Project(plan) => plan
                    .items
                    .iter()
                    .any(|(e, to)| is(e) && Some(*to) == anchor),
                _ => true,
            };
            keys.any(is) && segment.iter().all(kept)
        });
        // The shares of a scan are cut by the size of the label, hidden nodes included: the last
        // digit of what a restricted reader adds up may not come from them.
        let cut_blind = ctx.visibility.is_some() && input.len() < MIN_ROWS && !apart;
        if cut_blind && adds("avg") {
            return Ok(None);
        }
        let few = Few {
            // The tests have no label large enough for the others.
            scan: few || apart || cfg!(test) && (past.is_some() || cut_blind),
            // No two of them hold the same group. Which pieces a thread has decides when it
            // spills, and so how the sums of floats are cut.
            pieces: apart && few,
            rows: few,
        };
        let Some(mut partials) = split(ctx, segment, input, few, |index, worker, share| {
            let mut acc = Accumulator::new(projection, worker)?.with_origin(index);
            each(worker, share, &mut |row| acc.push(worker, row))?;
            acc.flush_if_spilled(worker).map(|()| acc)
        })?
        else {
            return Ok(None);
        };
        // One thread always did what follows a `WITH`: its sums of floats keep their last digit.
        let floats = |partial: &Result<Accumulator, _>| matches!(partial, Ok(partial) if partial.may_sum_floats());
        // What spills is cut where the memory ended, which the size of a share decides.
        let spilt = |partial: &Result<Accumulator, _>| matches!(partial, Ok(partial) if partial.has_spilled());
        let blind_spill = ctx.visibility.is_some() && !few.rows && partials.iter().any(spilt);
        let again = (past.is_some() || cut_blind) && adds("sum") && partials.iter().any(floats);
        if again || blind_spill {
            drop(partials);
            let held = ctx.budget.retained().saturating_sub(retained);
            ctx.budget.release(held);
            return Ok(None);
        }
        if partials.len() == 1 {
            let only = partials.pop().expect("one of them");
            return only?.finish(ctx).map(Some);
        }
        let mut merged = Accumulator::new(projection, ctx)?;
        for partial in partials {
            merged.merge(ctx, partial?)?;
        }
        merged.finish(ctx).map(Some)
    })
}

/// What is left of `segment` and the row for it, when a large scan comes after a `WITH` that one
/// row goes through (`WITH count(m) AS all MATCH (m) ...`): the scan is then shared out as if it
/// came first.
fn past_projections<'p>(
    ctx: &Context<'_, '_>,
    segment: &'p [Op],
    input: &[Row],
) -> Result<Option<(&'p [Op], Row)>, ExecError> {
    let few = segment.iter().take_while(|op| matches!(op, Op::Project(_)));
    let (before, rest) = segment.split_at(few.count());
    let [row] = input else {
        return Ok(None);
    };
    if before.is_empty() || streaming_scan(ctx, rest, MIN_STARTS)?.is_none() {
        return Ok(None);
    }
    let mut made = None;
    // One thread runs what this cannot: it finds the same error, or no row.
    let done = stream(ctx, before, row.clone(), &mut |row| {
        made = Some(row);
        Ok(())
    });
    Ok(done.ok().and(made).map(|row| (rest, row)))
}

/// Whether the shares of the rows add up to exactly what one thread makes of them: floats are
/// rounded by the order they are added in.
fn in_any_order(agg: &AggPlan) -> bool {
    let adds = |a: &AggSpec| matches!(a.func.as_str(), "sum" | "avg");
    !agg.aggs.iter().any(adds)
}

/// A final streaming segment (no blocking projection): each worker collects
/// its rows and the chunks are concatenated in id order, exactly the order
/// of a sequential scan.
pub(super) fn collect(
    ctx: &Context<'_, '_>,
    segment: &[Op],
    input: &[Row],
) -> Result<Option<Vec<Row>>, ExecError> {
    or_one_thread(ctx, || {
        let Some(partials) = split(ctx, segment, input, Few::default(), |_, worker, share| {
            let mut rows = vec![];
            each(worker, share, &mut |row| {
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

/// What a worker runs: `ops` over `rows`, which the first `steps` steps of a leading `MATCH`
/// already went through.
#[derive(Clone, Copy)]
struct Share<'p, 'r> {
    ops: &'p [Op],
    steps: usize,
    rows: &'r [Row],
}

fn each(ctx: &Context<'_, '_>, share: Share<'_, '_>, emit: &mut Emit<'_>) -> Result<(), ExecError> {
    for row in share.rows {
        let _scope = ctx.budget.scope();
        ctx.budget.row(row)?;
        let result = match (share.steps, share.ops) {
            (1.., [Op::Match(matched), rest @ ..]) => {
                match_from(ctx, matched, share.steps, row.clone(), &mut |row| {
                    stream(ctx, rest, row, emit)
                })
            }
            _ => stream(ctx, share.ops, row.clone(), emit),
        };
        match result {
            Ok(()) => {}
            Err(Flow::Stop) => break,
            Err(Flow::Error(error)) => return Err(error),
        }
    }
    Ok(())
}

/// Whether less may be split than what always was: that must not change the last digit of a sum.
#[derive(Clone, Copy, Default)]
struct Few {
    /// A scan of fewer nodes, but for the hops from them.
    scan: bool,
    /// A scan is cut into more pieces than there are threads, which take the next when done.
    pieces: bool,
    /// The rows that the first hops make.
    rows: bool,
}

/// Run `work` on every chunk of the segment's anchor label scan, or of the rows when there are
/// many. `None` when the segment starts with neither.
fn split<'p, T: Send>(
    ctx: &Context<'_, '_>,
    segment: &'p [Op],
    input: &[Row],
    few: Few,
    work: impl Fn(usize, &Context<'_, '_>, Share<'p, '_>) -> Result<T, ExecError> + Sync,
) -> Result<Option<Vec<Result<T, ExecError>>>, ExecError> {
    #[cfg(test)]
    if tests::OFF.get() {
        return Ok(None);
    }
    let threads = threads();
    // A worker shares nothing out.
    if threads < 2 || ctx.hybrid.is_some() || ctx.budget.shared() {
        return Ok(None);
    }
    // What was always split still is: the last digit of a sum may not change with the load.
    let lanes = if cfg!(test) {
        Some(Lanes(&BUSY, 0))
    } else {
        Lanes::take(&BUSY, threads, cpus())
    };
    let few = if lanes.is_some() { few } else { Few::default() };
    let by_rows = |share: Share<'p, '_>| {
        let size = share.rows.len().div_ceil(threads);
        let rows: Vec<&[Row]> = share.rows.chunks(size).collect();
        run_workers(ctx, rows.len(), vec![None; rows.len()], |index, worker| {
            let rows = rows[index];
            work(index, worker, Share { rows, ..share })
        })
    };
    let whole = Share {
        ops: segment,
        steps: 0,
        rows: input,
    };
    if input.len() >= MIN_ROWS {
        let matches = segment.iter().any(|op| matches!(op, Op::Match(_)));
        return matches.then(|| by_rows(whole)).transpose();
    }
    if input.len() == 1 {
        let least = if few.scan { MIN_STARTS } else { MIN_NODES };
        if let Some(scan) = cut_scan(ctx, segment, least, few.pieces)? {
            let workers = threads.min(scan.ranges.len());
            let partitions = scan
                .ranges
                .iter()
                .map(|&(start, end)| Some((scan.slot, start, end)))
                .collect();
            return run_workers(ctx, workers, partitions, |index, worker| {
                work(index, worker, whole)
            })
            .map(Some);
        }
    }
    if !few.rows {
        return Ok(None);
    }
    let Some(fanned) = fan_out(ctx, segment, input)? else {
        return Ok(None);
    };
    let share = Share {
        ops: fanned.ops,
        steps: fanned.steps,
        rows: &fanned.rows,
    };
    let result = if fanned.shared {
        by_rows(share)?
    } else {
        vec![work(0, ctx, share)]
    };
    ctx.budget.release(fanned.bytes);
    Ok(Some(result))
}

/// The hops of `ops`, but for those of the first `steps` steps.
fn hops(ops: &[Op], steps: usize) -> usize {
    let mut skipped = steps;
    let mut count = 0;
    for op in ops {
        if let Op::Match(matched) = op {
            let left = matched.steps.iter().skip(std::mem::take(&mut skipped));
            count += left
                .filter(|step| matches!(step.kind, StepKind::Expand(_)))
                .count();
        }
    }
    count
}

/// Rows some way into a segment.
struct Fanned<'p> {
    /// The operators still to run, but for the first `steps` steps of a leading `MATCH`.
    ops: &'p [Op],
    steps: usize,
    rows: Vec<Row>,
    /// What they are charged.
    bytes: usize,
    /// Whether there is enough to do for each to share them out.
    shared: bool,
}

/// The first steps of `segment` for all of `input`, until there are rows enough to share out or
/// one hop is left. `None`: there is too little to it, or one thread is to find the error it met.
fn fan_out<'p>(
    ctx: &Context<'_, '_>,
    segment: &'p [Op],
    input: &[Row],
) -> Result<Option<Fanned<'p>>, ExecError> {
    if input.is_empty() || hops(segment, 0) < 2 {
        return Ok(None);
    }
    let mut at = Fanned {
        ops: segment,
        steps: 0,
        rows: input.to_vec(),
        bytes: 0,
        shared: false,
    };
    loop {
        // One step, or an operator that is not taken apart.
        let (ops, steps) = match at.ops {
            [Op::Match(matched), rest @ ..] if !matched.optional => {
                // A scan and the hop after it may be read from the relationships at once.
                let scans = matches!(&matched.steps[at.steps].kind,
                    StepKind::Anchor(node) if !node.bound && matches!(node.access, Access::Scan));
                match at.steps + 1 + usize::from(scans) {
                    to if to < matched.steps.len() => (at.ops, to),
                    _ => (rest, 0),
                }
            }
            // Its values are looked up together in the node the pattern starts at.
            [Op::Unwind { .. }, Op::Match(matched), ..]
                if matches!(matched.steps.first().map(|step| &step.kind),
                    Some(StepKind::Anchor(node)) if !node.bound) =>
            {
                return Ok(None);
            }
            ops => (&ops[1..], 0),
        };
        if hops(ops, steps) == 0 {
            return Ok(Some(at));
        }
        let before = ctx.budget.retained();
        let mut rows: Vec<Row> = vec![];
        let mut keep = |row: Row| {
            if rows.len() == MOST_FANNED {
                return Err(Flow::Stop);
            }
            ctx.budget.retain_row(&row)?;
            rows.push(row);
            Ok(())
        };
        let made = at.rows.iter().try_for_each(|row| {
            let _scope = ctx.budget.scope();
            ctx.budget.row(row)?;
            match &at.ops[0] {
                Op::Match(matched) if !matched.optional => {
                    let to = if steps == 0 {
                        matched.steps.len()
                    } else {
                        steps
                    };
                    match_to(ctx, matched, at.steps..to, row.clone(), &mut keep)
                }
                _ => stream(ctx, &at.ops[..1], row.clone(), &mut keep),
            }
        });
        let bytes = ctx.budget.retained().saturating_sub(before);
        match made {
            Ok(()) => {}
            Err(Flow::Error(ExecError::TimedOut)) => return Err(ExecError::TimedOut),
            // Too many to keep: the rows before them are shared out.
            Err(Flow::Stop) if at.rows.len() > 1 => {
                ctx.budget.release(bytes);
                at.shared = true;
                return Ok(Some(at));
            }
            Err(_) => {
                ctx.budget.release(bytes + at.bytes);
                return Ok(None);
            }
        }
        ctx.budget.release(at.bytes);
        at = Fanned {
            ops,
            steps,
            shared: rows.len() >= FANNED,
            rows,
            bytes,
        };
        if at.shared || at.rows.is_empty() {
            return Ok(Some(at));
        }
    }
}

fn cpus() -> usize {
    std::thread::available_parallelism().map_or(1, |n| n.get())
}
fn threads() -> usize {
    cpus().min(MAX_WORKERS)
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
    run_workers(ctx, workers, vec![None; workers], work)?
        .into_iter()
        .collect()
}

/// `work` for each of `partitions`, in their order. Every worker has one to begin with and takes
/// the next of those left when it is done, until one of them fails.
fn run_workers<T: Send>(
    ctx: &Context<'_, '_>,
    workers: usize,
    partitions: Vec<Option<(usize, NodeId, NodeId)>>,
    work: impl Fn(usize, &Context<'_, '_>) -> Result<T, ExecError> + Sync,
) -> Result<Vec<Result<T, ExecError>>, ExecError> {
    let next = AtomicUsize::new(workers);
    #[cfg(test)]
    tests::SHARED.set(tests::SHARED.get() + 1);
    #[cfg(test)]
    tests::LEFT.set(tests::LEFT.get() + partitions.len() - workers);
    let mut reservations: Vec<_> = (0..workers)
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
    let (work, next, partitions) = (&work, &next, &partitions);
    // Memory of this thread, and of each worker that is done, waits for the last worker.
    let parked = ctx.budget.park();
    let partials: Result<Vec<_>, ExecError> = std::thread::scope(|scope| {
        let handles: Result<Vec<_>, _> = budgets
            .into_iter()
            .enumerate()
            .map(|(first, budget)| {
                let verdicts = verdicts.clone();
                spawn_scoped(scope, move || {
                    let cache = NodeCache::worker(verdicts);
                    let mut results = vec![];
                    let mut index = first;
                    while let Some(&partition) = partitions.get(index) {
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
                        if result.is_err() {
                            // Those before it are all taken, and none after it counts.
                            next.store(partitions.len(), Ordering::Relaxed);
                        }
                        results.push((index, result));
                        index = next.fetch_add(1, Ordering::Relaxed);
                    }
                    // What still coexists with the merge: a spilled worker gave its peak back.
                    (results, budget.held(), budget.park())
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
    let mut results: Vec<_> = partials.into_iter().flat_map(|(done, ..)| done).collect();
    results.sort_unstable_by_key(|(index, _)| *index);
    Ok(results.into_iter().map(|(_, result)| result).collect())
}

/// Immutable partitioning decided before any streaming output is emitted.
pub(super) struct StreamingScan {
    ranges: Vec<(NodeId, NodeId)>,
    slot: usize,
}
pub(super) fn streaming_scan(
    ctx: &Context<'_, '_>,
    segment: &[Op],
    least: u64,
) -> Result<Option<StreamingScan>, ExecError> {
    cut_scan(ctx, segment, least, false)
}

fn cut_scan(
    ctx: &Context<'_, '_>,
    segment: &[Op],
    least: u64,
    pieces: bool,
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
        || matches!(
            anchor.access,
            Access::Bound | Access::Empty | Access::NodeId(_) | Access::EntityEq(_)
        )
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
    // A hop with a condition on the relationship may be read from its index instead.
    let reads = |test: &Expr, slot: usize| {
        let mut names = BTreeSet::new();
        free_vars(test, &mut names);
        names.iter().any(|name| ctx.vars.slot(name) == Some(slot))
    };
    let starts = || {
        matches!(anchor.access, Access::Scan)
            && hops(segment, 0) > 0
            && !matches!(matched.steps.get(1), Some(Step { kind: StepKind::Expand(e), filters })
                if !e.rel_props.is_empty() || filters.iter().any(|test| reads(test, e.rel)))
    };
    if bound < least || bound < MIN_NODES && !starts() || workers < 2 {
        return Ok(None);
    }
    // One thread reads what an index names; the workers read the whole label.
    let share = |nodes| nodes / (2 * workers as u64);
    if !matches!(anchor.access, Access::Scan) && !super::run::wide_lookup(ctx, anchor, 0, share)? {
        return Ok(None);
    }
    let parts = if pieces { PIECES * workers } else { workers };
    let chunk = bound.div_ceil(parts as u64);
    let mut starts = Vec::with_capacity(parts + 1);
    let (mut before, mut end) = (0, NodeId(0));
    for (&ty, &nodes) in types.iter().zip(&bounds) {
        let (lo, inclusive_hi) = NodeId::type_range(0, ty).map_err(GraphError::from)?;
        while starts.len() < parts && starts.len() as u64 * chunk < before + nodes {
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

#[cfg(test)]
pub(super) mod tests;
