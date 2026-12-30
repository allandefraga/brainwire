//! `MATCH (a)<--(m)--(n)-->(b)` for many pairs of known `a` and `b`.
//!
//! Such a pattern is walked from `a` and only its last hop looks for `b`, so the pairs that share
//! an `a` walk the same way again and again. When rows that agree on everything the walk reads
//! come one after another, it is made once and what it comes to is kept by its last node; each row
//! then takes what ends on its own `b`. The last hop is still judged for each row, on the
//! relationship and the node it ends on, and rows come in the order they always did.
use super::plan::*;
use super::run::{adjacency, steps, try_edge, Emit, Flow, Row};
use super::val::Val;
use super::*;
use brainwire_core::ids::NodeId;
use brainwire_store::graph::EdgeRef;
use std::cell::RefCell;
use std::rc::Rc;

/// The most last relationships kept for one walk, and the most nodes and relationships it may
/// have passed on its ways to them.
const MOST: usize = 32 * 1024;
const MOST_PASSED: usize = 4 * MOST;
/// Taken before anything is kept, whatever that will be: the relationships of the last hop are
/// not judged yet, so how many there are may not show in the memory left.
const BYTES: usize = MOST * std::mem::size_of::<Last>() + MOST_PASSED * std::mem::size_of::<Val>();
/// Walks given up for being too long, more than were made, before a `MATCH` is left alone.
const TRIES: u32 = 3;

/// A `MATCH` that can be answered so.
pub(super) struct Meeting {
    /// The slots bound before the clause that the steps before the last one read.
    reads: Vec<usize>,
    /// The slots those steps bind.
    binds: Vec<usize>,
}

/// The relationship a walk could end over: the other node, the walk, and how it is stored.
type Last = (NodeId, u32, EdgeRef, Cf);

struct Walks {
    /// For each, the values of [`Meeting::binds`].
    ways: Vec<Vec<Val>>,
    /// By the other node; for one node, in the order they are come to.
    last: Vec<Last>,
}

#[derive(Default)]
pub(super) struct Meetings(RefCell<(Vec<Seen>, Option<bool>)>);

/// The last row of a `MATCH`.
struct Seen {
    plan: *const MatchPlan,
    read: Vec<Val>,
    /// Walks given up, less those made.
    lost: u32,
    /// Rows that `walks` answered, and whether those before it answered several: the next is
    /// made at once then.
    met: u32,
    shares: bool,
    walks: Option<Rc<Walks>>,
    /// For these values.
    gave_up: bool,
}

impl Meetings {
    pub fn clear(&self) {
        self.0.borrow_mut().0.clear();
    }
}

impl Meeting {
    /// `reads` tells the slots a condition reads, or that it may answer differently each time.
    pub fn of(
        steps: &[Step],
        bound: &dyn Fn(usize) -> bool,
        reads: &dyn Fn(&Expr) -> Option<Vec<usize>>,
    ) -> Option<Meeting> {
        let (last, before) = steps.split_last()?;
        let StepKind::Expand(last) = &last.kind else {
            return None;
        };
        if before.len() < 2
            || !last.to.bound
            || last.length.is_some()
            || last.rel_bound
            || last.no_matching_types
            || !bound(last.to.slot)
        {
            return None;
        }
        let (mut read, mut binds) = (vec![], vec![]);
        for (at, step) in before.iter().enumerate() {
            let (node, props) = match &step.kind {
                StepKind::Anchor(node) if at == 0 && node.bound => (node, None),
                StepKind::Expand(expand) if at > 0 && !expand.rel_bound => {
                    read.push(expand.from);
                    binds.push(expand.rel);
                    (&expand.to, Some(&expand.rel_props))
                }
                _ => return None,
            };
            if node.bound {
                read.push(node.slot);
            } else {
                binds.push(node.slot);
                for value in node.access.values() {
                    read.extend(reads(value)?);
                }
            }
            for (_, value) in node.props.iter().chain(props.into_iter().flatten()) {
                read.extend(reads(value)?);
            }
            for test in &step.filters {
                read.extend(reads(test)?);
            }
        }
        read.sort_unstable();
        read.dedup();
        read.retain(|slot| !binds.contains(slot));
        (!read.contains(&last.to.slot) && read.iter().all(|slot| bound(*slot)))
            .then_some(Meeting { reads: read, binds })
    }
}

/// The matches of `plan` for `row`, when the walk they share with the row before is kept or is
/// now. `None`: match them step by step, `row` is given back.
pub(super) fn run(
    ctx: &Context<'_, '_>,
    plan: &MatchPlan,
    row: Row,
    emit: &mut Emit<'_>,
) -> Result<Option<Row>, Flow> {
    let (Some(meeting), Some(cache)) = (&plan.meeting, ctx.cache) else {
        return Ok(Some(row));
    };
    #[cfg(test)]
    if tests::OFF.get() {
        return Ok(Some(row));
    }
    let last = plan.steps.len() - 1;
    let StepKind::Expand(expand) = &plan.steps[last].kind else {
        unreachable!("it ends with a hop");
    };
    let Val::Node(end) = row[expand.to.slot] else {
        return Ok(Some(row));
    };
    let Some(walks) = cache.9.walks(ctx, plan, meeting, &row)? else {
        return Ok(Some(row));
    };
    #[cfg(test)]
    tests::MET.set(tests::MET.get() + 1);
    let mut row = row;
    let first = walks.last.partition_point(|(node, ..)| *node < end);
    let found = walks.last[first..].iter();
    for &(_, way, edge, cf) in found.take_while(|(node, ..)| *node == end) {
        ctx.budget.tick()?;
        let _scope = ctx.budget.scope();
        for (slot, value) in meeting.binds.iter().zip(&walks.ways[way as usize]) {
            row[*slot] = value.clone();
        }
        let Val::Node(from) = row[expand.from] else {
            continue;
        };
        let filters = &plan.steps[last].filters;
        try_edge(ctx, expand, filters, &mut row, from, edge, cf, None, emit)?;
    }
    Ok(None)
}

/// Whether two values are the same one. `false` for what would take long to tell.
fn same(a: &Val, b: &Val) -> bool {
    match (a, b) {
        (Val::Null, Val::Null) => true,
        (Val::Bool(a), Val::Bool(b)) => a == b,
        (Val::Int(a), Val::Int(b)) => a == b,
        (Val::Float(a), Val::Float(b)) => a.to_bits() == b.to_bits(),
        (Val::Str(a), Val::Str(b)) => a.len() <= 256 && a == b,
        (Val::Node(a), Val::Node(b)) => a == b,
        (Val::Rel(a), Val::Rel(b)) => a == b,
        _ => false,
    }
}

impl Meetings {
    fn walks(
        &self,
        ctx: &Context<'_, '_>,
        plan: &MatchPlan,
        meeting: &Meeting,
        row: &[Val],
    ) -> Result<Option<Rc<Walks>>, Flow> {
        if ctx.txn.has_writes() {
            return Ok(None);
        }
        {
            let (seen, admitted) = &mut *self.0.borrow_mut();
            let Some(seen) = seen.iter_mut().find(|seen| std::ptr::eq(seen.plan, plan)) else {
                seen.push(Seen {
                    plan,
                    read: meeting.reads.iter().map(|at| row[*at].clone()).collect(),
                    lost: 0,
                    met: 0,
                    shares: false,
                    walks: None,
                    gave_up: false,
                });
                return Ok(None);
            };
            let mut pairs = meeting.reads.iter().zip(&seen.read);
            if !pairs.all(|(at, value)| same(&row[*at], value)) {
                seen.shares = seen.walks.take().is_some() && seen.met > 1;
                seen.met = 0;
                seen.gave_up = false;
                for (at, value) in meeting.reads.iter().zip(&mut seen.read) {
                    // What is never the same is not worth a copy.
                    *value = match &row[*at] {
                        Val::Str(text) if text.len() > 256 => Val::List(Default::default()),
                        Val::Bytes(_) | Val::Map(_) | Val::Path(_) => Val::List(Default::default()),
                        value => value.clone(),
                    };
                }
                if !seen.shares {
                    return Ok(None);
                }
            }
            seen.met += 1;
            if seen.walks.is_some() || seen.gave_up || seen.lost == TRIES {
                return Ok(seen.walks.clone());
            }
            if !*admitted.get_or_insert_with(|| ctx.budget.set_aside(BYTES)) {
                return Ok(None);
            }
        }
        // The steps read through this cache too.
        let walks = walk(ctx, plan, meeting, row)?.map(Rc::new);
        let (seen, _) = &mut *self.0.borrow_mut();
        if let Some(seen) = seen.iter_mut().find(|seen| std::ptr::eq(seen.plan, plan)) {
            seen.gave_up = walks.is_none();
            seen.lost = match walks {
                Some(_) => seen.lost.saturating_sub(1),
                None => seen.lost + 1,
            };
            seen.walks = walks.clone();
        }
        Ok(walks)
    }
}

/// Every way up to the last hop, and the relationships that one could take. `None` when there are
/// too many, or on an error: it is raised where, and if, a row comes to it.
fn walk(
    ctx: &Context<'_, '_>,
    plan: &MatchPlan,
    meeting: &Meeting,
    row: &[Val],
) -> Result<Option<Walks>, Flow> {
    let (last, before) = plan.steps.split_last().expect("a hop");
    let StepKind::Expand(expand) = &last.kind else {
        unreachable!("it ends with a hop");
    };
    let mut walks = Walks {
        ways: vec![],
        last: vec![],
    };
    let mut passed = 0;
    let _scope = ctx.budget.scope();
    ctx.budget.row(row)?;
    let made = steps(ctx, before, row.to_vec(), &mut |mut row| {
        let Val::Node(from) = row[expand.from] else {
            return Ok(());
        };
        let way = walks.ways.len() as u32;
        let first = walks.last.len();
        adjacency(
            ctx,
            from,
            None,
            expand.direction,
            &expand.types,
            &mut |edge, cf| {
                ctx.budget.tick()?;
                if walks.last.len() == MOST {
                    return Err(Flow::Stop);
                }
                walks.last.push((edge.other, way, edge, cf));
                Ok(())
            },
        )?;
        if walks.last.len() == first {
            return Ok(());
        }
        let binds = meeting.binds.iter();
        let ways: Vec<Val> = binds
            .map(|slot| std::mem::replace(&mut row[*slot], Val::Null))
            .collect();
        let items = |value: &Val| match value {
            Val::List(items) => 1 + items.len(),
            _ => 1,
        };
        passed += ways.iter().map(items).sum::<usize>();
        walks.ways.push(ways);
        match passed > MOST_PASSED {
            true => Err(Flow::Stop),
            false => Ok(()),
        }
    });
    match made {
        Ok(()) => {
            // Stable: those of one end stay as they were come to.
            walks.last.sort_by_key(|(node, ..)| *node);
            Ok(Some(walks))
        }
        Err(Flow::Error(ExecError::TimedOut)) => Err(ExecError::TimedOut.into()),
        Err(_) => Ok(None),
    }
}

#[cfg(test)]
mod tests;
