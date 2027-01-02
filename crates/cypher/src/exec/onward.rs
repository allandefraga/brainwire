//! What a pattern goes on to from a node, for the many ways that come to the same one.
//!
//! In `(post)-[:HAS_TAG]->(tag)-[:HAS_TYPE]->(:Class {name: $name})` thousands of posts come to a
//! few hundred tags, and what follows from a tag is the same each time. When the conditions on
//! the node and the rest of the pattern read nothing bound before it, what they came to is kept
//! by the node and the next row that comes to it takes that. The relationship it comes over is
//! still judged for each row, and rows come in the order they always did.
use super::plan::*;
use super::run::{Flow, Row};
use super::val::Val;
use super::*;
use brainwire_core::ids::NodeId;
use std::cell::{Cell, RefCell};
use std::rc::Rc;

/// Rows that come to nodes over one hop before anything is kept for it.
const ASKED: u32 = if cfg!(test) { 2 } else { 64 };
/// By then one row in [`SELDOM`] has found what it came to, or the hop is left alone.
const TRIED: u32 = 1024;
const SELDOM: u32 = 16;
/// Nodes something is kept for: each has one place, and the last one there stays.
const PLACES: usize = if cfg!(test) { 8 } else { 8 * 1024 };
/// The most values kept for one node: a list is three and its elements.
const VALUES: usize = 8;
/// Hops followed at once in a RUN.
const HOPS: usize = 8;
/// Taken before anything is kept, whatever that will be.
const BYTES: usize =
    PLACES * (std::mem::size_of::<Kept>() + 40 + (VALUES + 1) * std::mem::size_of::<Val>());

/// A hop whose end decides all that follows.
pub(super) struct Onward {
    /// The slots that the rest of the `MATCH` binds and something may read.
    binds: Vec<usize>,
}

impl Onward {
    /// Of the hop `steps[at]`. `reads` tells the slots a condition reads, or that it may answer
    /// differently each time; `named`, whether anything after the `MATCH` can read a slot.
    pub fn of(
        steps: &[Step],
        at: usize,
        reads: &dyn Fn(&Expr) -> Option<Vec<usize>>,
        named: &dyn Fn(usize) -> bool,
    ) -> Option<Onward> {
        let (before, steps) = (&steps[..=at], &steps[at..]);
        let StepKind::Expand(first) = &steps[0].kind else {
            return None;
        };
        // One that only tests a label is as quick as looking here.
        let easy = steps.len() == 1 && first.to.props.is_empty() && steps[0].filters.is_empty();
        if easy
            || first.length.is_some()
            || first.rel_bound
            || first.no_matching_types
            || first.to.bound
            || !matches!(first.to.access, Access::Bound)
            || !first.rel_props.is_empty()
        {
            return None;
        }
        // A `MATCH` takes a relationship once: only one of another type than all those before
        // the node was surely not taken.
        let mut taken = vec![];
        for step in before {
            match &step.kind {
                StepKind::Expand(expand) => taken.push(&expand.types),
                StepKind::Shortest(_) => return None,
                StepKind::Anchor(_) | StepKind::Path { .. } => {}
            }
        }
        let apart = |expand: &Expand| {
            let shares = |types: &&Vec<_>| {
                types.is_empty() || types.iter().any(|ty| expand.types.contains(ty))
            };
            !expand.types.is_empty() && !taken.iter().any(shares)
        };
        let (mut known, mut binds) = (vec![first.to.slot], vec![]);
        for (at, step) in steps.iter().enumerate() {
            let (node, props) = match &step.kind {
                StepKind::Expand(expand) if at == 0 => (&expand.to, &[][..]),
                StepKind::Expand(expand)
                    if !expand.rel_bound && known.contains(&expand.from) && apart(expand) =>
                {
                    known.push(expand.rel);
                    binds.push(expand.rel);
                    (&expand.to, &expand.rel_props[..])
                }
                // Another pattern, from a node of this one.
                StepKind::Anchor(node) if node.bound => (node, &[][..]),
                _ => return None,
            };
            if node.bound && !known.contains(&node.slot) {
                return None;
            }
            if !node.bound && at > 0 {
                known.push(node.slot);
                binds.push(node.slot);
            }
            let props = node.props.iter().chain(props).map(|(_, value)| value);
            for value in props.chain(node.access.values()).chain(&step.filters) {
                if !reads(value)?.iter().all(|slot| known.contains(slot)) {
                    return None;
                }
            }
        }
        // A count of matches is put where the last node would be.
        let last = binds.last().copied();
        binds.retain(|slot| named(*slot) || Some(*slot) == last);
        Some(Onward { binds })
    }
}

/// What was come to from a node: `rows` times the values of [`Onward::binds`].
pub(super) struct Kept {
    node: NodeId,
    hop: usize,
    pub rows: u32,
    values: Box<[Val]>,
}

/// One hop of a plan. The steps left tell a `MATCH` that is run in parts from the whole.
struct Hop {
    expand: *const Expand,
    left: usize,
    asked: u32,
    found: u32,
    /// What the node looked at now has come to; `None` when it is too much, or none is.
    open: Option<(u32, Vec<Val>)>,
}

#[derive(Default)]
pub(super) struct Onwards(RefCell<Followed>);

#[derive(Default)]
struct Followed {
    hops: Vec<Hop>,
    /// Whether the memory was free, once asked.
    admitted: Option<bool>,
    kept: Vec<Option<Rc<Kept>>>,
    /// Goes up when all is forgotten, which a subquery may do while a hop is followed.
    turn: u32,
}

impl Followed {
    fn hop(&mut self, of: &Following<'_>) -> Option<&mut Hop> {
        (self.turn == of.turn).then(|| &mut self.hops[of.hop])
    }
}

impl Onwards {
    pub fn clear(&self) {
        let mut followed = self.0.borrow_mut();
        followed.hops.clear();
        followed.kept.clear();
        followed.turn += 1;
    }
}

/// A hop while its relationships are followed for one row.
pub(super) struct Following<'c> {
    all: &'c Onwards,
    binds: &'c [usize],
    hop: usize,
    turn: u32,
    /// The rows handed on are complete: they were kept.
    pub whole: Cell<bool>,
}

/// `None`: `expand` is followed as ever.
pub(super) fn follow<'c>(
    ctx: &Context<'c, '_>,
    expand: &'c Expand,
    left: usize,
) -> Option<Following<'c>> {
    let (Some(onward), Some(cache)) = (&expand.onward, ctx.cache) else {
        return None;
    };
    #[cfg(test)]
    if tests::OFF.get() {
        return None;
    }
    if expand.counted || ctx.txn.has_writes() {
        return None;
    }
    let all = &cache.10;
    let Followed { hops, turn, .. } = &mut *all.0.borrow_mut();
    let same = |hop: &Hop| std::ptr::eq(hop.expand, expand) && hop.left == left;
    let hop = match hops.iter().position(same) {
        Some(at) if hops[at].asked >= TRIED && hops[at].found < hops[at].asked / SELDOM => {
            return None
        }
        Some(at) => at,
        None if hops.len() == HOPS => return None,
        None => {
            hops.push(Hop {
                expand,
                left,
                asked: 0,
                found: 0,
                open: None,
            });
            hops.len() - 1
        }
    };
    Some(Following {
        all,
        binds: &onward.binds,
        hop,
        turn: *turn,
        whole: Cell::new(false),
    })
}

fn place(node: NodeId, hop: usize) -> usize {
    ((node.0 ^ (hop as u64) << 48).wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 40) as usize % PLACES
}

impl Following<'_> {
    /// What is kept for `node`.
    pub fn known(&self, node: NodeId) -> Option<Rc<Kept>> {
        let followed = &mut *self.all.0.borrow_mut();
        let kept = followed.kept.get(place(node, self.hop))?.clone()?;
        let hop = followed.hop(self)?;
        if (kept.node, kept.hop) != (node, self.hop) {
            return None;
        }
        (hop.asked, hop.found) = (hop.asked.saturating_add(1), hop.found.saturating_add(1));
        #[cfg(test)]
        tests::FOUND.set(tests::FOUND.get() + 1);
        Some(kept)
    }

    /// The rows that `kept` makes of `row`, which has its node bound.
    pub fn hand_on(
        &self,
        ctx: &Context<'_, '_>,
        kept: &Kept,
        row: &[Val],
        next: &mut dyn FnMut(Row) -> Result<(), Flow>,
    ) -> Result<(), Flow> {
        self.whole.set(true);
        let handed = (0..kept.rows as usize).try_for_each(|at| {
            ctx.budget.tick()?;
            let _scope = ctx.budget.scope();
            let mut row = row.to_vec();
            let values = &kept.values[at * self.binds.len()..];
            for (slot, value) in self.binds.iter().zip(values) {
                row[*slot] = value.clone();
            }
            ctx.budget.row(&row)?;
            next(row)
        });
        self.whole.set(false);
        handed
    }

    /// Runs `rest` for `node`, over a relationship the reader sees, and keeps what comes of it.
    pub fn keep(
        &self,
        ctx: &Context<'_, '_>,
        node: NodeId,
        rest: impl FnOnce() -> Result<(), Flow>,
    ) -> Result<(), Flow> {
        if let Some(hop) = self.all.0.borrow_mut().hop(self) {
            hop.open = Some((0, vec![]));
        }
        let result = rest();
        // How many hidden nodes a hop comes to may not show in what is kept, nor in when.
        let seen = result.is_ok() && graph::visible(ctx, node)?;
        let followed = &mut *self.all.0.borrow_mut();
        let Some(hop) = followed.hop(self) else {
            return result;
        };
        let open = hop.open.take();
        if !seen {
            return result;
        }
        hop.asked = hop.asked.saturating_add(1);
        if hop.asked < ASKED {
            return result;
        }
        let Some((rows, values)) = open else {
            return result;
        };
        if !*followed
            .admitted
            .get_or_insert_with(|| ctx.budget.set_aside(BYTES))
        {
            return result;
        }
        if followed.kept.is_empty() {
            followed.kept.resize_with(PLACES, || None);
        }
        followed.kept[place(node, self.hop)] = Some(Rc::new(Kept {
            node,
            hop: self.hop,
            rows,
            values: values.into(),
        }));
        result
    }

    /// A row that the node looked at now came to, at the end of the steps.
    pub fn note(&self, row: &[Val]) {
        let followed = &mut *self.all.0.borrow_mut();
        let Some(open) = followed.hop(self).map(|hop| &mut hop.open) else {
            return;
        };
        let Some((rows, values)) = open else {
            return;
        };
        let items = |value: &Val| match value {
            Val::List(items) => 3 + items.len(),
            _ => 1,
        };
        *rows += 1;
        values.extend(self.binds.iter().map(|slot| row[*slot].clone()));
        if *rows as usize > VALUES || values.iter().map(items).sum::<usize>() > VALUES {
            *open = None;
        }
    }
}

#[cfg(test)]
mod tests;
