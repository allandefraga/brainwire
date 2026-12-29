//! `db.context.query`: the connected evidence for a question, in one call.
//!
//! The full-text and vector indexes find the seeds, reciprocal rank fusion merges their lists,
//! and a personalised PageRank spreads from the seeds over the part of the graph it reaches.
//! The walk is the "forward push" form of PageRank: the node that holds the most undelivered
//! score hands it to its neighbours, so only nodes that matter are read.
//! Everything counted, capped or scored is visible to the reader. See docs/context-query.md.
use super::*;
use algo::{count, names, Bind, Map};
use brainwire_core::ids::EdgeTypeId;
use brainwire_store::graph::visit_edges_from;
use brainwire_store::txn::Cf;
use std::cmp::Reverse;
use std::collections::HashMap;
use val::{PathVal, Val};

pub(super) const NAME: &str = "db.context.query";
const OPTIONS: [&str; 9] = [
    "text",
    "vector",
    "indexes",
    "labels",
    "limit",
    "maxBytes",
    "maxHops",
    "maxNodes",
    "maxPerType",
];
// Chosen on the `dev` questions of examples/context_query.rs; its `test` ones judge them.
/// How many hits of each search, and then how many nodes, the walk starts from.
const SEEDS: usize = 40;
/// The constant of reciprocal rank fusion: place `p` of a list, from 1, adds `1 / (60 + p)`.
const FUSION: f64 = 60.0;
/// A place counts less the farther its hit scores below the first one: `(score / best) ^ 10`.
/// One record that fits the question far better than the rest starts the walk almost alone;
/// twenty that fit it alike start it together.
const SHARPNESS: i32 = 10;
/// The part of what a node receives that stays as its score; the rest goes on.
const KEEP: f64 = 0.15;
/// A node that holds less than this, of a total of 1, hands nothing over.
const LEAST: f64 = 1e-4;

/// A node the walk reached.
struct Reached {
    id: NodeId,
    score: f64,
    /// Score it holds for its neighbours and has not handed over yet.
    held: f64,
    /// Relationships from the nearest seed known so far.
    hops: usize,
    /// Its neighbours, each with its part of what the node hands over, once they were read.
    around: Option<Vec<(usize, Relationship, f64)>>,
}

struct Walk<'c, 'a, 't> {
    ctx: &'c Context<'a, 't>,
    max_hops: usize,
    max_nodes: usize,
    max_per_type: usize,
    nodes: Vec<Reached>,
    place: HashMap<NodeId, usize>,
    /// Nodes with enough score to hand over: the largest is last, then the lowest id.
    queue: BTreeSet<(u64, Reverse<NodeId>)>,
    opened: usize,
    capped: BTreeSet<&'static str>,
}

impl Walk<'_, '_, '_> {
    fn reach(&mut self, id: NodeId, hops: usize) -> Result<usize, ExecError> {
        if let Some(&at) = self.place.get(&id) {
            self.nodes[at].hops = self.nodes[at].hops.min(hops);
            return Ok(at);
        }
        self.ctx.budget.charge(320)?;
        self.place.insert(id, self.nodes.len());
        self.nodes.push(Reached {
            id,
            score: 0.0,
            held: 0.0,
            hops,
            around: None,
        });
        Ok(self.nodes.len() - 1)
    }

    /// `at` keeps a part of `amount` as its score and holds the rest for its neighbours.
    fn give(&mut self, at: usize, amount: f64) {
        let node = &mut self.nodes[at];
        self.queue.remove(&(node.held.to_bits(), Reverse(node.id)));
        node.score += KEEP * amount;
        node.held += (1.0 - KEEP) * amount;
        if node.held >= LEAST && node.hops < self.max_hops {
            // Scores are never negative, so their bits sort as they do.
            self.queue.insert((node.held.to_bits(), Reverse(node.id)));
        }
    }

    fn spread(&mut self) -> Result<(), ExecError> {
        while let Some((_, Reverse(id))) = self.queue.pop_last() {
            self.ctx.budget.tick()?;
            let at = self.place[&id];
            let around = match self.nodes[at].around.take() {
                Some(around) => around,
                None if self.opened == self.max_nodes => {
                    self.capped.insert("maxNodes");
                    continue;
                }
                None => {
                    self.opened += 1;
                    self.open(at)?
                }
            };
            let held = std::mem::take(&mut self.nodes[at].held);
            for &(other, _, part) in &around {
                self.ctx.budget.tick()?;
                self.give(other, held * part);
            }
            self.nodes[at].around = Some(around);
        }
        Ok(())
    }

    /// Reads the neighbours of a node, at most `max_per_type` relationships of each type and
    /// direction: the one approval of a supplier is read however many orders it has.
    fn open(&mut self, at: usize) -> Result<Vec<(usize, Relationship, f64)>, ExecError> {
        let ctx = self.ctx;
        let id = self.nodes[at].id;
        let hops = self.nodes[at].hops + 1;
        let mut around: Vec<(usize, Relationship, f64)> = Vec::new();
        let mut groups = 0;
        // What stops the reading of one type.
        enum Halt {
            Full(EdgeTypeId),
            Error(ExecError),
        }
        impl From<StoreError> for Halt {
            fn from(e: StoreError) -> Self {
                Halt::Error(e.into())
            }
        }
        impl From<GraphError> for Halt {
            fn from(e: GraphError) -> Self {
                Halt::Error(e.into())
            }
        }
        impl From<ExecError> for Halt {
            fn from(e: ExecError) -> Self {
                Halt::Error(e)
            }
        }
        for cf in [Cf::Out, Cf::In] {
            let mut first = EdgeTypeId(0);
            let mut found: Vec<(NodeId, Relationship)> = Vec::new();
            let mut group = (None, 0);
            loop {
                let end = visit_edges_from::<Halt>(ctx.txn, cf, id, first, |e| {
                    ctx.budget.tick()?;
                    let (source, target) = match cf {
                        Cf::Out => (id, e.other),
                        _ => (e.other, id),
                    };
                    let rel = Relationship {
                        source,
                        edge_type: e.edge_type,
                        target,
                        id: e.id,
                    };
                    if !graph::visible(ctx, e.other)? || !graph::edge_visible(ctx, &rel)? {
                        return Ok(());
                    }
                    if group.0 != Some(e.edge_type) {
                        group = (Some(e.edge_type), 0);
                    }
                    if group.1 == self.max_per_type {
                        return Err(Halt::Full(e.edge_type));
                    }
                    group.1 += 1;
                    // A self loop leads nowhere, and parallel relationships count once.
                    let repeats = |(node, kept): &(NodeId, Relationship)| {
                        *node == e.other && kept.edge_type == e.edge_type
                    };
                    if e.other != id && !found.last().is_some_and(repeats) {
                        ctx.budget.charge(160)?;
                        found.push((e.other, rel));
                    }
                    Ok(())
                });
                match end {
                    Ok(()) => break,
                    Err(Halt::Error(e)) => return Err(e),
                    Err(Halt::Full(full)) => {
                        self.capped.insert("maxPerType");
                        match full.0.checked_add(1) {
                            Some(next) => first = EdgeTypeId(next),
                            None => break,
                        }
                    }
                }
            }
            for same in found.chunk_by(|a, b| a.1.edge_type == b.1.edge_type) {
                groups += 1;
                let part = 1.0 / same.len() as f64;
                for (other, rel) in same {
                    let other = self.reach(*other, hops)?;
                    around.push((other, *rel, part));
                }
            }
        }
        // Every type and direction gets the same, so a hub's one approval is not lost in its orders.
        for (_, _, part) in &mut around {
            *part /= groups as f64;
        }
        Ok(around)
    }

    /// For each node, the one before it on the shortest way from a seed, and the relationship
    /// between them. Of two ways as short, the one from the better seed.
    fn ways(&self, seeds: usize) -> Result<Vec<Option<(usize, Relationship)>>, ExecError> {
        self.ctx
            .budget
            .charge(self.nodes.len() * size_of::<(usize, Option<(usize, Relationship)>)>())?;
        // The seeds were reached first, best first.
        let mut order: Vec<usize> = (0..seeds).collect();
        let mut before = vec![None; self.nodes.len()];
        let mut next = 0;
        while let Some(&at) = order.get(next) {
            next += 1;
            for &(other, rel, _) in self.nodes[at].around.iter().flatten() {
                self.ctx.budget.tick()?;
                if other >= seeds && before[other].is_none() {
                    before[other] = Some((at, rel));
                    order.push(other);
                }
            }
        }
        Ok(before)
    }

    fn path(&self, before: &[Option<(usize, Relationship)>], mut at: usize) -> PathVal {
        let (mut nodes, mut rels) = (vec![self.nodes[at].id], vec![]);
        while let Some((from, rel)) = before[at] {
            nodes.push(self.nodes[from].id);
            rels.push(rel);
            at = from;
        }
        nodes.reverse();
        rels.reverse();
        PathVal { nodes, rels }
    }
}

/// The best nodes of every index asked, merged by reciprocal rank fusion, best first.
fn seeds(ctx: &Context<'_, '_>, map: &Map) -> Result<Vec<(NodeId, f64)>, ExecError> {
    let text = match map.get("text") {
        None | Some(Val::Null) => None,
        Some(Val::Str(text)) => Some(text),
        Some(_) => return Err(semantic("text must be a string")),
    };
    let vector = map.get("vector").filter(|v| !v.is_null());
    if text.is_none() && vector.is_none() {
        return Err(semantic(format!("{NAME} needs text, vector or both")));
    }
    let named = names(map, "indexes")?;
    let types = &ctx.catalog.node_types;
    if let Some(unknown) = named.iter().flatten().find(|name| {
        !types.iter().any(|ty| {
            ty.fulltext.iter().any(|i| i.name == **name)
                || ty.vector.iter().any(|i| i.name == **name)
        })
    }) {
        return Err(semantic(format!(
            "no full-text or vector index named {unknown}"
        )));
    }
    let asked = |name: &String| named.as_ref().is_none_or(|n| n.contains(name));
    let mut fused: BTreeMap<NodeId, f64> = BTreeMap::new();
    let mut add = |list: Vec<(NodeId, f64)>| -> Result<(), ExecError> {
        let best = list.first().map_or(0.0, |hit| hit.1);
        for (place, (node, score)) in list.into_iter().enumerate() {
            ctx.budget.charge(64)?;
            let near = if best > 0.0 { score / best } else { 1.0 };
            *fused.entry(node).or_default() += near.powi(SHARPNESS) / (FUSION + 1.0 + place as f64);
        }
        Ok(())
    };
    if let Some(text) = text {
        let (mut indexes, mut words) = (0, false);
        // One list, whatever the number of indexes: the best of a poor one is not a good hit.
        let mut all = vec![];
        for ty in types {
            for index in ty.fulltext.iter().filter(|i| asked(&i.name)) {
                indexes += 1;
                let scope = ctx.budget.scope();
                let Some(query) = fulltext::any_word(ctx, (ty, index), text, SEEDS)? else {
                    continue;
                };
                words = true;
                let hits = fulltext::ranked(&query, ctx)?;
                drop(scope);
                all.extend(hits);
            }
        }
        all.sort_unstable();
        add(all
            .into_iter()
            .take(SEEDS)
            .map(|h| (h.node, h.score))
            .collect())?;
        if indexes == 0 {
            return Err(semantic(
                "text needs a full-text index; create one with CREATE FULLTEXT INDEX <name> FOR (n:Label) ON EACH [n.property]",
            ));
        }
        if !words {
            return Err(semantic("text has no word to search for"));
        }
    }
    if let Some(vector) = vector {
        let mut indexes = 0;
        for ty in types {
            for index in ty.vector.iter().filter(|i| asked(&i.name)) {
                // Not named, an index of another model is not meant.
                let fits = matches!(vector, Val::List(items) if items.len() == index.dimensions);
                if named.is_none() && !fits {
                    continue;
                }
                indexes += 1;
                let hits = {
                    let _scope = ctx.budget.scope();
                    vector::search(ctx, ty, index, vector, SEEDS)?
                };
                add(hits
                    .into_iter()
                    .map(|h| (h.node, h.similarity(index)))
                    .collect())?;
            }
        }
        if indexes == 0 {
            return Err(semantic(
                "vector needs a vector index with as many dimensions as the vector has numbers",
            ));
        }
    }
    let mut seeds: Vec<_> = fused.into_iter().collect();
    // Stable: of two with the same score, the lower id.
    seeds.sort_by(|a, b| b.1.total_cmp(&a.1));
    seeds.truncate(SEEDS);
    Ok(seeds)
}

/// The length of a value as text, near enough to fill a prompt by it.
fn text_bytes(value: &Value) -> usize {
    match value {
        Value::Str(s) => s.len() + 2,
        Value::Bytes(b) => b.len() * 2,
        Value::List(items) => items.iter().map(|v| text_bytes(v) + 1).sum::<usize>() + 2,
        Value::Map(map) => record_bytes(map.iter()),
        Value::Int(n) => n.to_string().len(),
        Value::Float(x) => x.to_string().len(),
        Value::Null | Value::Bool(_) => 5,
        Value::Temporal(_) => 32,
    }
}

fn record_bytes<'v>(fields: impl Iterator<Item = (&'v String, &'v Value)>) -> usize {
    fields
        .map(|(k, v)| k.len() + 4 + text_bytes(v))
        .sum::<usize>()
        + 2
}

pub(super) fn run(
    values: &[Val],
    ctx: &Context<'_, '_>,
    bind: Bind<'_>,
) -> Result<Vec<Bindings>, ExecError> {
    if ctx.hybrid.is_some() || ctx.catalog.virtual_source.is_some() {
        return Err(ExecError::Unsupported(format!(
            "{NAME} is not available on a virtual graph"
        )));
    }
    let [Val::Map(map)] = values else {
        return Err(semantic(format!("{NAME} takes one map of options")));
    };
    if let Some(key) = map.keys().find(|k| !OPTIONS.contains(&k.as_str())) {
        return Err(semantic(format!(
            "unknown option {key} for {NAME}; supported: {}",
            OPTIONS.join(", ")
        )));
    }
    let limit = count(map, "limit", 20, 1_000)?;
    let max_bytes = count(map, "maxBytes", 32 << 10, 64 << 20)?;
    let labels = names(map, "labels")?
        .map(|labels| {
            let id = |label: &String| {
                let ty = ctx.catalog.node_type(label);
                ty.map(|ty| ty.id)
                    .ok_or_else(|| semantic(format!("unknown label {label}")))
            };
            labels.iter().map(id).collect::<Result<Vec<_>, _>>()
        })
        .transpose()?;
    let mut walk = Walk {
        ctx,
        max_hops: count(map, "maxHops", 3, 10)?,
        max_nodes: count(map, "maxNodes", 1_000, 100_000)?,
        max_per_type: count(map, "maxPerType", 100, 10_000)?,
        nodes: vec![],
        place: HashMap::new(),
        queue: BTreeSet::new(),
        opened: 0,
        capped: BTreeSet::new(),
    };
    let seeds = seeds(ctx, map)?;
    let total: f64 = seeds.iter().map(|(_, score)| score).sum();
    for &(id, _) in &seeds {
        walk.reach(id, 0)?;
    }
    for (at, (_, score)) in seeds.iter().enumerate() {
        walk.give(at, score / total);
    }
    walk.spread()?;
    let before = walk.ways(seeds.len())?;

    ctx.budget.charge(walk.nodes.len() * size_of::<usize>())?;
    let returned = |at: &usize| {
        let ty = walk.nodes[*at].id.type_id();
        labels.as_ref().is_none_or(|labels| labels.contains(&ty))
    };
    let mut order: Vec<usize> = (0..walk.nodes.len()).filter(returned).collect();
    order.sort_unstable_by(|&a, &b| {
        let (a, b) = (&walk.nodes[a], &walk.nodes[b]);
        b.score.total_cmp(&a.score).then(a.id.cmp(&b.id))
    });
    let mut chosen = vec![];
    let mut left = max_bytes;
    let mut over = false;
    for at in order {
        if chosen.len() == limit {
            break;
        }
        let _scope = ctx.budget.scope();
        ctx.budget.check_deadline()?;
        let id = walk.nodes[at].id;
        let node = graph::node_out(ctx, id)?;
        let vectors = &graph::node_type(ctx, id)?.vector;
        // An embedding is for the index, not for who reads the record.
        let read = |name: &String| !vectors.iter().any(|v| v.property == *name);
        let size = record_bytes(node.props.iter().filter(|(name, _)| read(name)));
        if size > left {
            over = true;
            // One that could never fit is passed over; one that no longer fits ends the list.
            if size > max_bytes {
                continue;
            }
            break;
        }
        left -= size;
        chosen.push(at);
    }
    if chosen.is_empty() && over {
        return Err(semantic(format!(
            "no record fits in maxBytes ({max_bytes})"
        )));
    }
    let mut capped = walk.capped.clone();
    if over {
        capped.insert("maxBytes");
    }
    let capped = Val::List(capped.into_iter().map(|c| Val::Str(c.into())).collect());
    chosen
        .into_iter()
        .map(|at| {
            let path = walk.path(&before, at);
            let node = &walk.nodes[at];
            bind(vec![
                Val::Node(node.id),
                Val::Float(node.score),
                Val::Path(Box::new(path)),
                capped.clone(),
            ])
        })
        .collect()
}
