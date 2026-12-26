//! `shortestPath` and `allShortestPaths` between two bound nodes: a breadth-first search over
//! the relationships the pattern executor walks, judged by the same visibility checks on every
//! node and relationship it reaches. (`graph.shortestPath` searches a projected matrix, which
//! keeps neither relationships nor their types, so it cannot answer a path.)
use super::plan::*;
use super::run::{adjacency, rel_props_ok, relationship, Emit, Flow, Row};
use super::val::{PathVal, Val};
use super::*;

pub(super) struct ShortestStep {
    /// Slots of the two ends, bound by earlier steps.
    pub from: usize,
    pub to: usize,
    pub rel: usize,
    /// `[r*]` binds a list of relationships, `[r]` one.
    pub rel_list: bool,
    pub path: Option<usize>,
    pub types: Vec<brainwire_core::ids::EdgeTypeId>,
    pub no_matching_types: bool,
    pub direction: Direction,
    pub rel_props: Vec<(String, Expr)>,
    pub min: u32,
    pub max: Option<u32>,
    /// Every shortest path, not only one.
    pub all: bool,
}

impl Planner<'_, '_, '_> {
    /// Steps of `shortestPath((a)-[..]->(b))`: both ends on their own, then the search.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn shortest_steps(
        &mut self,
        pattern: &Pattern,
        all: bool,
        before: &Scope,
        bound: &mut BTreeSet<String>,
        conjuncts: &[Expr],
        steps: &mut Vec<Step>,
        binds: &mut Vec<usize>,
        clause_rels: &mut Vec<usize>,
    ) -> Result<(), ExecError> {
        let [(rel, end)] = pattern.hops.as_slice() else {
            unreachable!("the parser takes one relationship")
        };
        if rel.var.as_ref().is_some_and(|v| before.contains_key(v)) {
            return Err(ExecError::Unsupported(
                "a bound relationship in shortestPath".into(),
            ));
        }
        let expression = pattern.path.as_deref() == Some(crate::parser::PATH_VAR);
        let mut slots = [0, 0];
        for (slot, node) in slots.iter_mut().zip([&pattern.start, end]) {
            let known = node.var.as_ref().is_some_and(|v| bound.contains(v));
            if expression && !known && node.labels.is_empty() && node.props.is_empty() {
                return Err(ExecError::Semantic(format!(
                    "shortestPath needs both nodes bound before it{}",
                    node.var
                        .as_ref()
                        .map_or(String::new(), |v| format!(": {v} is not"))
                )));
            }
            let mut node = node.clone();
            let name = match &node.var {
                Some(name) => name.clone(),
                None => {
                    let hidden = self.hidden("n");
                    self.slot_name(hidden)
                }
            };
            node.var = Some(name.clone());
            let alone = Pattern {
                path: None,
                shortest: None,
                start: node,
                hops: vec![],
            };
            self.pattern_steps(&alone, before, bound, conjuncts, steps, binds, clause_rels)?;
            *slot = self.vars.slot(&name).expect("planned above");
        }
        for (_, value) in &rel.props {
            self.expr(value, before, false)?;
        }
        let rel_slot = match &rel.var {
            Some(var) => self.vars.add(var),
            None => self.hidden("r"),
        };
        let path = pattern.path.as_ref().map(|name| self.vars.add(name));
        binds.push(rel_slot);
        binds.extend(path);
        bound.extend(rel.var.iter().chain(&pattern.path).cloned());
        // A set: a type written twice must not walk its relationships twice.
        let types: Vec<_> = rel
            .types
            .iter()
            .filter_map(|name| self.ctx.catalog.edge_type(name).map(|ty| ty.id))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let (min, max) = rel.length.unwrap_or((1, Some(1)));
        steps.push(Step {
            kind: StepKind::Shortest(Box::new(ShortestStep {
                from: slots[0],
                to: slots[1],
                rel: rel_slot,
                rel_list: rel.length.is_some(),
                path,
                no_matching_types: (!rel.types.is_empty() && types.is_empty())
                    || max.is_some_and(|max| max < min),
                types,
                direction: rel.direction,
                rel_props: rel.props.clone(),
                min,
                max,
                all,
            })),
            filters: vec![],
        });
        Ok(())
    }
}

/// How the search reached a node: the relationships from the layer before it.
type Parents = Vec<(NodeId, Relationship)>;

/// Bytes of one reached node, map growth included, and of one relationship to it.
const NODE_BYTES: usize = 128;
const PARENT_BYTES: usize = 2 * std::mem::size_of::<(NodeId, Relationship)>();

pub(super) fn step(
    ctx: &Context<'_, '_>,
    step: &ShortestStep,
    row: Row,
    next: &mut Emit<'_>,
) -> Result<(), Flow> {
    let (Val::Node(from), Val::Node(to)) = (&row[step.from], &row[step.to]) else {
        return Ok(());
    };
    let (from, to) = (*from, *to);
    let mut emit = |path: PathVal| {
        let _scope = ctx.budget.scope();
        let mut out = row.clone();
        out[step.rel] = if step.rel_list {
            Val::List(path.rels.iter().copied().map(Val::Rel).collect())
        } else {
            path.rels.first().copied().map_or(Val::Null, Val::Rel)
        };
        if let Some(slot) = step.path {
            out[slot] = Val::Path(Box::new(path));
        }
        ctx.budget.row(&out)?;
        next(out)
    };
    if from == to {
        // Leaving a node and coming back is no path between two nodes.
        return if step.min == 0 {
            emit(PathVal {
                nodes: vec![from],
                rels: vec![],
            })
        } else {
            Ok(())
        };
    }
    let mut held = 0;
    let result = search(ctx, step, &row, from, to, &mut held)
        .and_then(|reached| paths(ctx, &reached, from, to, &mut emit));
    ctx.budget.release(held);
    result
}

/// Every node reached up to and including the layer of `to`, and how. A node keeps the
/// relationships of its first layer only, so each way back from `to` is a shortest path.
fn search(
    ctx: &Context<'_, '_>,
    step: &ShortestStep,
    row: &[Val],
    from: NodeId,
    to: NodeId,
    held: &mut usize,
) -> Result<HashMap<NodeId, Parents>, Flow> {
    let mut reached: HashMap<NodeId, Parents> = HashMap::from([(from, vec![])]);
    if step.no_matching_types {
        return Ok(reached);
    }
    let mut frontier = vec![from];
    let mut depth = 0u32;
    while !frontier.is_empty()
        && !reached.contains_key(&to)
        && step.max.is_none_or(|max| depth < max)
    {
        let mut layer: HashMap<NodeId, Parents> = HashMap::new();
        for node in std::mem::take(&mut frontier) {
            let walked = adjacency(
                ctx,
                node,
                None,
                step.direction,
                &step.types,
                &mut |edge, cf| {
                    ctx.budget.tick()?;
                    let other = edge.other;
                    let known = layer.contains_key(&other);
                    if reached.contains_key(&other) || known && !step.all {
                        return Ok(());
                    }
                    let rel = relationship(node, &edge, cf);
                    if ctx.visibility.is_some() && !graph::visible(ctx, other)?
                        || !rel_props_ok(ctx, &step.rel_props, &rel, row)?
                    {
                        return Ok(());
                    }
                    let bytes = PARENT_BYTES + if known { 0 } else { NODE_BYTES };
                    ctx.budget.retain(bytes)?;
                    *held += bytes;
                    layer.entry(other).or_default().push((node, rel));
                    if !known {
                        frontier.push(other);
                    }
                    if other == to && !step.all {
                        return Err(Flow::Stop);
                    }
                    Ok(())
                },
            );
            match walked {
                Err(Flow::Stop) => break,
                walked => walked?,
            }
        }
        reached.extend(layer);
        depth += 1;
    }
    Ok(reached)
}

/// Walks back from `to` to `from`, one path at a time, without recursion.
fn paths(
    ctx: &Context<'_, '_>,
    reached: &HashMap<NodeId, Parents>,
    from: NodeId,
    to: NodeId,
    emit: &mut dyn FnMut(PathVal) -> Result<(), Flow>,
) -> Result<(), Flow> {
    if !reached.contains_key(&to) {
        return Ok(());
    }
    // The nodes from `to` back, each with the next of its parents to take.
    let mut trail: Vec<(NodeId, usize)> = vec![(to, 0)];
    while let Some((node, taken)) = trail.last_mut() {
        ctx.budget.tick()?;
        if *node == from {
            let _scope = ctx.budget.scope();
            ctx.budget
                .charge(trail.len() * std::mem::size_of::<(NodeId, Relationship)>())?;
            let nodes = trail.iter().rev().map(|(node, _)| *node).collect();
            // Each earlier entry's `taken` already points past the parent in use.
            let rels = trail[..trail.len() - 1]
                .iter()
                .rev()
                .map(|(node, taken)| reached[node][taken - 1].1)
                .collect();
            emit(PathVal { nodes, rels })?;
            trail.pop();
            continue;
        }
        match reached[node].get(*taken) {
            Some((parent, _)) => {
                *taken += 1;
                let parent = *parent;
                trail.push((parent, 0));
            }
            None => {
                trail.pop();
            }
        }
    }
    Ok(())
}
