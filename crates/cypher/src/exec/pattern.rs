//! A pattern predicate, `WHERE (a)-[:T]->(b)`: true when the pattern matches at least once
//! for this row. It agrees with `EXISTS { (a)-[:T]->(b) }`.
//!
//! A name the row holds keeps its value (the relationship too); a name it does not hold may
//! be anything; a name it holds as null matches nothing.
use super::plan::*;
use super::run::{adjacency, finish, node_ok, rel_props_ok, relationship, Flow};
use super::val::Val;
use super::*;
use brainwire_core::ids::{EdgeTypeId, NodeId};
use brainwire_store::graph as store;
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};

/// As deep as a variable-length MATCH goes.
const MAX_DEPTH: u32 = 1024;

fn semantic(message: impl Into<String>) -> ExecError {
    ExecError::Semantic(message.into())
}

enum Held<'r> {
    Free,
    Null,
    Is(&'r Val),
}

fn held<'r>(ctx: &Context<'_, '_>, row: &'r [Val], name: Option<&str>, at: SubqueryId) -> Held<'r> {
    let Some(name) = name.filter(|name| !ctx.vars.free.contains(&(at.0, name.to_string()))) else {
        return Held::Free;
    };
    match ctx.vars.slot(name).and_then(|slot| row.get(slot)) {
        Some(Val::Null) | None => Held::Null,
        Some(value) => Held::Is(value),
    }
}

/// The other node, the relationship to it, and the relationships used so far.
type Visit<'v> = dyn FnMut(NodeId, Relationship, &mut Vec<Relationship>) -> Result<(), Flow> + 'v;

struct End {
    step: NodeStep,
    id: Option<NodeId>,
}

struct Hop<'a> {
    rel: &'a RelPat,
    direction: Direction,
    types: Vec<EdgeTypeId>,
    fixed: Option<Relationship>,
}

/// Steps the exact search takes before it starts to rule dead ends out.
const FREE_STEPS: u32 = 256;

struct Walk<'a, 'db> {
    ctx: &'a Context<'a, 'db>,
    row: &'a [Val],
    nodes: Vec<End>,
    hops: Vec<Hop<'a>>,
    /// [`Walk::can`], for each (hop, relationships into it, node) asked so far.
    known: RefCell<HashMap<(usize, u32, NodeId), bool>>,
    /// How far the exact search has gone; past `FREE_STEPS` it asks `can` first.
    steps: std::cell::Cell<u32>,
}

pub(super) fn exists(
    ctx: &Context<'_, '_>,
    row: &[Val],
    pattern: &Pattern,
    at: SubqueryId,
) -> Result<bool, ExecError> {
    let mut nodes = vec![];
    for node in std::iter::once(&pattern.start).chain(pattern.hops.iter().map(|(_, n)| n)) {
        let id = match held(ctx, row, node.var.as_deref(), at) {
            Held::Free => None,
            Held::Null => return Ok(false),
            Held::Is(Val::Node(id)) => Some(*id),
            Held::Is(_) => {
                return Err(semantic(format!(
                    "{} is not a node",
                    node.var.as_deref().unwrap_or("the value")
                )))
            }
        };
        nodes.push(End {
            step: NodeStep {
                slot: 0,
                bound: id.is_some(),
                labels: node.labels.clone(),
                props: node.props.clone(),
                access: Access::Bound,
                prefetch: Default::default(),
                batch: Default::default(),
            },
            id,
        });
    }
    let mut hops = vec![];
    for (rel, _) in &pattern.hops {
        let name = rel.var.as_deref();
        let fixed = match held(ctx, row, name, at) {
            Held::Free => None,
            Held::Null => return Ok(false),
            Held::Is(Val::Rel(rel_id)) if rel.length.is_none() => Some(*rel_id),
            Held::Is(_) => {
                return Err(semantic(format!(
                    "{} is not a single relationship",
                    name.unwrap_or("the value")
                )))
            }
        };
        let types: Vec<_> = rel
            .types
            .iter()
            .filter_map(|name| ctx.catalog.edge_type(name).map(|t| t.id))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        hops.push(Hop {
            rel,
            direction: rel.direction,
            types,
            fixed,
        });
    }
    // Start from the end the row holds.
    if nodes[0].id.is_none() && nodes.last().is_some_and(|n| n.id.is_some()) {
        nodes.reverse();
        hops.reverse();
        for hop in &mut hops {
            hop.direction = match hop.direction {
                Direction::Out => Direction::In,
                Direction::In => Direction::Out,
                Direction::Both => Direction::Both,
            };
        }
    }
    let walk = Walk {
        ctx,
        row,
        nodes,
        hops,
        known: Default::default(),
        steps: Default::default(),
    };
    // What the walk remembers goes with it.
    let _scope = ctx.budget.scope();
    let from = |id: NodeId| -> Result<bool, Flow> {
        Ok(walk.at(0, id)? && walk.hop(0, id, 0, &mut vec![])?)
    };
    let mut found = false;
    let mut stop = |id: NodeId| {
        found = from(id)?;
        if found {
            Err(Flow::Stop)
        } else {
            Ok(())
        }
    };
    if let Some(id) = walk.nodes[0].id {
        finish(stop(id))?;
        return Ok(found);
    }
    for ty in &ctx.catalog.node_types {
        if walk.nodes[0].step.labels.iter().any(|l| *l != ty.label) {
            continue;
        }
        match store::visit_nodes_of_type::<Flow>(ctx.txn, ty.id, |id| {
            ctx.budget.tick()?;
            stop(id)
        }) {
            Ok(()) => {}
            result => {
                finish(result)?;
                break;
            }
        }
    }
    Ok(found)
}

impl Walk<'_, '_> {
    /// Whether `id` can be the pattern's node at `index`.
    fn at(&self, index: usize, id: NodeId) -> Result<bool, ExecError> {
        let end = &self.nodes[index];
        Ok(end.id.is_none_or(|bound| bound == id) && node_ok(self.ctx, &end.step, id, self.row)?)
    }

    /// Whether the pattern goes on from `current`, `depth` relationships into hop `index`.
    fn hop(
        &self,
        index: usize,
        current: NodeId,
        depth: u32,
        used: &mut Vec<Relationship>,
    ) -> Result<bool, Flow> {
        let Some(hop) = self.hops.get(index) else {
            return Ok(true);
        };
        self.ctx.budget.check_deadline()?;
        let (min, max) = hop.rel.length.unwrap_or((1, Some(1)));
        if max.is_some_and(|max| max < min) {
            return Ok(false);
        }
        // The last relationship is looked at once either way.
        let last = index + 1 == self.hops.len() && max == Some(1);
        // Most searches end in a few steps, for less than ruling dead ends out would cost.
        self.steps.set(self.steps.get().saturating_add(1));
        if !last && self.steps.get() > FREE_STEPS && !self.can(index, depth, current)? {
            return Ok(false);
        }
        if depth >= min && self.at(index + 1, current)? && self.hop(index + 1, current, 0, used)? {
            return Ok(true);
        }
        if depth == 0 && min <= 1 && max != Some(1) && index + 1 == self.hops.len() {
            if self.reach(index, current, max, used)? {
                return Ok(true);
            }
            // The shortest way to another node repeats nothing; the way back here may.
            if min == 0 || !self.at(index + 1, current)? {
                return Ok(false);
            }
        }
        if max.is_some_and(|max| depth >= max) {
            return Ok(false);
        }
        if depth >= MAX_DEPTH {
            return Err(semantic(format!(
                "variable-length expansion deeper than {MAX_DEPTH} hops"
            ))
            .into());
        }
        let mut found = false;
        let result = self.edges(index, current, used, &mut |other, rel, used| {
            used.push(rel);
            found = self.hop(index, other, depth + 1, used)?;
            used.pop();
            if found {
                Err(Flow::Stop)
            } else {
                Ok(())
            }
        });
        finish(result)?;
        Ok(found)
    }

    /// Whether the rest of the pattern matches from `node`, `depth` relationships into hop
    /// `index`, when it may repeat relationships: `false` rules the exact search out. At depth
    /// 0 `node` itself has to fit too. Each question is answered once, level by level, so a
    /// dense part with no way out costs its relationships and not its paths.
    fn can(&self, index: usize, depth: u32, node: NodeId) -> Result<bool, Flow> {
        let hop = self.hops.get(index);
        let (min, max) = hop.and_then(|hop| hop.rel.length).unwrap_or((1, Some(1)));
        if max.is_some_and(|max| max < min) {
            return Ok(false);
        }
        // With no upper bound, all depths past the lower one are the same.
        let key = (
            index,
            if max.is_none() { depth.min(min) } else { depth },
            node,
        );
        if let Some(known) = self.known.borrow().get(&key) {
            return Ok(*known);
        }
        let budget = self.ctx.budget;
        let before = self.known.borrow().len();
        let answer = {
            let _scope = budget.scope();
            (depth > 0 || self.at(index, node)?)
                && hop.map_or(Ok(true), |_| self.leads_on(key, (min, max)))?
        };
        self.known.borrow_mut().insert(key, answer);
        // The answers on the way are kept too, and the scope above gave their charge back.
        budget.charge((self.known.borrow().len() - before) * 64)?;
        Ok(answer)
    }

    fn leads_on(
        &self,
        (index, mut depth, start): (usize, u32, NodeId),
        (min, max): (u32, Option<u32>),
    ) -> Result<bool, Flow> {
        if depth >= min && self.can(index + 1, 0, start)? {
            return Ok(true);
        }
        let mut level = vec![start];
        let mut seen = HashSet::new();
        while !level.is_empty() && max.is_none_or(|max| depth < max) {
            depth = depth.saturating_add(1);
            // Below the lower bound a node counts again at each depth.
            if depth <= min {
                seen.clear();
            }
            let mut next = vec![];
            let mut found = false;
            for node in level {
                self.ctx.budget.check_deadline()?;
                let result = self.edges(index, node, &mut vec![], &mut |other, _, _| {
                    if !seen.insert(other) {
                        return Ok(());
                    }
                    self.ctx.budget.charge(64)?;
                    if depth >= min && self.can(index + 1, 0, other)? {
                        found = true;
                        return Err(Flow::Stop);
                    }
                    next.push(other);
                    Ok(())
                });
                finish(result)?;
                if found {
                    return Ok(true);
                }
            }
            level = next;
        }
        Ok(false)
    }

    /// Whether the last hop, of one relationship or more, reaches its node: level by level,
    /// each node once, `start` itself left out.
    fn reach(
        &self,
        index: usize,
        start: NodeId,
        max: Option<u32>,
        used: &mut Vec<Relationship>,
    ) -> Result<bool, Flow> {
        let _scope = self.ctx.budget.scope();
        let (mut seen, mut level) = (HashSet::from([start]), vec![start]);
        let (mut depth, mut found) = (0u32, false);
        while !level.is_empty() && max.is_none_or(|max| depth < max) {
            depth = depth.saturating_add(1);
            let mut next = vec![];
            for node in level {
                self.ctx.budget.check_deadline()?;
                let result = self.edges(index, node, used, &mut |other, _, _| {
                    if seen.contains(&other) {
                        return Ok(());
                    }
                    self.ctx.budget.charge(64)?;
                    seen.insert(other);
                    if self.at(index + 1, other)? {
                        found = true;
                        return Err(Flow::Stop);
                    }
                    next.push(other);
                    Ok(())
                });
                finish(result)?;
                if found {
                    return Ok(true);
                }
            }
            level = next;
        }
        Ok(false)
    }

    /// The relationships of `node` this hop may take, judged like any other read. A single
    /// one that has to end on the node the row holds is looked for, not come across.
    fn edges(
        &self,
        index: usize,
        node: NodeId,
        used: &mut Vec<Relationship>,
        visit: &mut Visit<'_>,
    ) -> Result<(), Flow> {
        let hop = &self.hops[index];
        let end = match hop.rel.length {
            None => self.nodes[index + 1].id,
            Some(_) => None,
        };
        if !hop.rel.types.is_empty() && hop.types.is_empty() {
            return Ok(());
        }
        let ctx = self.ctx;
        adjacency(
            ctx,
            node,
            end,
            hop.direction,
            &hop.types,
            &mut |edge, cf| {
                ctx.budget.tick()?;
                let rel = relationship(node, &edge, cf);
                if hop.fixed.is_some_and(|fixed| fixed != rel) || used.contains(&rel) {
                    return Ok(());
                }
                if ctx.visibility.is_some() && !graph::visible(ctx, edge.other)? {
                    return Ok(());
                }
                if !rel_props_ok(ctx, &hop.rel.props, &rel, self.row)? {
                    return Ok(());
                }
                visit(edge.other, rel, used)
            },
        )
    }
}
