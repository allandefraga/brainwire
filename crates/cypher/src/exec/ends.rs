//! Whether two known nodes are joined, asked again and again of one of them.
//!
//! `(a)-[:T]->(b)` with both ends known is looked up in the store, a few microseconds each time.
//! Where one end stays while the other changes (`(f)-->(tag)` for every friend `f`,
//! `NOT (p)--(q)` for every `q`), the relationships of the end that stays are read once and the
//! next questions are answered from memory. What is kept is what the store holds: each
//! relationship and its other end are judged for the reader as they are asked for, as ever.
use super::run::Flow;
use super::*;
use brainwire_core::ids::{EdgeTypeId, NodeId};
use brainwire_store::graph::{self as store, EdgeRef};
use std::cell::RefCell;

/// Questions of one node in a row before its relationships are read.
const ASKED: u32 = if cfg!(test) { 2 } else { 16 };
/// Relationships read for each question asked so far: reading them all may cost what the
/// questions did, not more. A longer list is tried again after eight times as many questions.
const EACH: usize = 16;
/// The most relationships kept for a node.
const MOST: usize = 16 * 1024;
/// Kinds of question (direction and types) followed at once in a RUN.
const KINDS: usize = 4;
/// Taken before anything is kept, whatever that will be: how many relationships there are may
/// not show in the memory a reader who cannot see them has left.
const BYTES: usize = KINDS * MOST * std::mem::size_of::<Held>();

type Held = (NodeId, EdgeRef, Cf);

#[derive(Default)]
pub(super) struct Ends(RefCell<Followed>);

#[derive(Default)]
struct Followed {
    kinds: Vec<Kind>,
    /// Whether the memory was free, once asked.
    admitted: Option<bool>,
}

struct Kind {
    direction: Direction,
    types: Vec<EdgeTypeId>,
    /// The last node asked on each side, and how many times in a row.
    asked: [(NodeId, u32); 2],
    /// The relationships of a node of one side, by the other end, in stored order for each.
    held: Option<(usize, NodeId, Vec<Held>)>,
}

impl Ends {
    pub fn clear(&self) {
        self.0.borrow_mut().kinds.clear();
    }

    /// The relationships from `pair.0` to `pair.1`, in stored order, when they are in memory.
    pub fn between(
        &self,
        ctx: &Context<'_, '_>,
        pair: (NodeId, NodeId),
        direction: Direction,
        types: &[EdgeTypeId],
    ) -> Result<Option<Vec<(EdgeRef, Cf)>>, Flow> {
        #[cfg(test)]
        if tests::OFF.get() {
            return Ok(None);
        }
        if ctx.txn.has_writes() {
            return Ok(None);
        }
        let mut followed = self.0.borrow_mut();
        let Followed { kinds, admitted } = &mut *followed;
        let same = |kind: &Kind| kind.direction == direction && kind.types == types;
        let at = match kinds.iter().position(same) {
            Some(at) => at,
            None if kinds.len() == KINDS => return Ok(None),
            None => {
                kinds.push(Kind {
                    direction,
                    types: types.to_vec(),
                    asked: [(pair.0, 0), (pair.1, 0)],
                    held: None,
                });
                kinds.len() - 1
            }
        };
        let kind = &mut kinds[at];
        let ends = [pair.0, pair.1];
        for side in 0..2 {
            if kind
                .held
                .as_ref()
                .is_some_and(|h| (h.0, h.1) == (side, ends[side]))
            {
                return Ok(Some(kind.answer(ends[1 - side], pair.1)));
            }
        }
        for side in 0..2 {
            let (node, times) = &mut kind.asked[side];
            if *node != ends[side] {
                (*node, *times) = (ends[side], 0);
            }
            *times = times.saturating_add(1);
            let due = *times >= ASKED && (*times / ASKED).is_power_of_two();
            if !due || !(*times / ASKED).trailing_zeros().is_multiple_of(3) {
                continue;
            }
            let most = MOST.min(*times as usize * EACH);
            if !*admitted.get_or_insert_with(|| ctx.budget.set_aside(BYTES)) {
                return Ok(None);
            }
            if let Some(list) = read(ctx, ends[side], side == 1, direction, types, most)? {
                kind.held = Some((side, ends[side], list));
                return Ok(Some(kind.answer(ends[1 - side], pair.1)));
            }
        }
        Ok(None)
    }
}

impl Kind {
    /// The relationships with `other`; they end on `end`, as the one who asks sees them.
    fn answer(&self, other: NodeId, end: NodeId) -> Vec<(EdgeRef, Cf)> {
        #[cfg(test)]
        tests::ANSWERED.set(tests::ANSWERED.get() + 1);
        let list = self.held.as_ref().map_or(&[][..], |held| &held.2);
        let first = list.partition_point(|(node, ..)| *node < other);
        let found = list[first..].iter().take_while(|(node, ..)| *node == other);
        found
            .map(|&(_, edge, cf)| (EdgeRef { other: end, ..edge }, cf))
            .collect()
    }
}

/// The relationships of `node`, by the other end; `None` when there are more than `most`.
/// `far`: the question is asked from the other end, and `direction` is as seen from there.
fn read(
    ctx: &Context<'_, '_>,
    node: NodeId,
    far: bool,
    direction: Direction,
    types: &[EdgeTypeId],
    most: usize,
) -> Result<Option<Vec<Held>>, Flow> {
    let families: &[Cf] = match direction {
        Direction::Out => &[Cf::Out],
        Direction::In => &[Cf::In],
        Direction::Both => &[Cf::Out, Cf::In],
    };
    let mut list: Vec<Held> = vec![];
    for &cf in families {
        let mut each = |edge: EdgeRef| {
            ctx.budget.tick()?;
            if list.len() == most {
                return Err(Flow::Stop);
            }
            list.push((edge.other, edge, cf));
            Ok(())
        };
        let stored = match (far, cf) {
            (false, cf) => cf,
            (true, Cf::Out) => Cf::In,
            (true, _) => Cf::Out,
        };
        let read = if types.is_empty() {
            store::visit_edges::<Flow>(ctx.txn, stored, node, &mut each)
        } else {
            types.iter().try_for_each(|ty| {
                store::visit_edges_of_type::<Flow>(ctx.txn, stored, node, *ty, &mut each)
            })
        };
        match read {
            Err(Flow::Stop) => return Ok(None),
            read => read?,
        }
    }
    // Stable: those with one end stay as the store orders them.
    list.sort_by_key(|(other, ..)| *other);
    Ok(Some(list))
}

#[cfg(test)]
pub(super) mod tests;
