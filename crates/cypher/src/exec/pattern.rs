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
use std::collections::HashSet;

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

fn held<'r>(ctx: &Context<'_, '_>, row: &'r [Val], name: Option<&str>) -> Held<'r> {
    let Some(name) = name else {
        return Held::Free;
    };
    match ctx.vars.slot(name).and_then(|slot| row.get(slot)) {
        // ponytail: by name, not by pattern: a null `x` still matches anything when another
        // predicate of the same statement uses an `x` with no value; key it by pattern if met.
        Some(Val::Null) | None if ctx.vars.is_free(name) => Held::Free,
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

struct Walk<'a, 'db> {
    ctx: &'a Context<'a, 'db>,
    row: &'a [Val],
    nodes: Vec<End>,
    hops: Vec<Hop<'a>>,
}

pub(super) fn exists(
    ctx: &Context<'_, '_>,
    row: &[Val],
    pattern: &Pattern,
) -> Result<bool, ExecError> {
    let mut nodes = vec![];
    for node in std::iter::once(&pattern.start).chain(pattern.hops.iter().map(|(_, n)| n)) {
        let id = match held(ctx, row, node.var.as_deref()) {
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
            },
            id,
        });
    }
    let mut hops = vec![];
    for (rel, _) in &pattern.hops {
        let name = rel.var.as_deref();
        let fixed = match held(ctx, row, name) {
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
    };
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
        let result = self.edges(hop, current, used, &mut |other, rel, used| {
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
                let result = self.edges(&self.hops[index], node, used, &mut |other, _, _| {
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

    /// The relationships of `node` this hop may take, judged like any other read.
    fn edges(
        &self,
        hop: &Hop<'_>,
        node: NodeId,
        used: &mut Vec<Relationship>,
        visit: &mut Visit<'_>,
    ) -> Result<(), Flow> {
        if !hop.rel.types.is_empty() && hop.types.is_empty() {
            return Ok(());
        }
        let ctx = self.ctx;
        adjacency(ctx, node, hop.direction, &hop.types, &mut |edge, cf| {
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
        })
    }
}
