//! FalkorDB's `algo.*` procedures, over the caller's visible subgraph only.
//!
//! Whole-graph algorithms load the visible nodes and relationships once into a small
//! in-memory network (every node judged by `graph::visible`, every relationship by
//! `graph::edge_visible`, hidden ones never counted or hinted at). BFS and the path
//! searches walk from the start node instead and touch only what they reach.
use super::*;
use brainwire_core::{ids::EdgeTypeId, sparse::Rows};
use brainwire_store::graph as store;
use std::cmp::{Ordering, Reverse};
use std::collections::{BinaryHeap, HashMap, HashSet, VecDeque};
use std::rc::Rc;
use val::{PathVal, Val};

mod more;

pub(super) type Map = BTreeMap<String, Val>;
type Selection = (Option<Vec<TypeId>>, Option<Vec<EdgeTypeId>>);
pub(super) type Bind<'a> = &'a dyn Fn(Vec<Binding>) -> Result<Bindings, ExecError>;
const EPS: f64 = 1e-12;
const NO_LIMIT: usize = usize::MAX >> 1;

pub(super) fn fields(name: &str) -> Option<&'static [&'static str]> {
    Some(match name {
        "algo.pageRank" | "algo.betweenness" => &["node", "score"],
        "algo.BFS" => &["nodes", "edges"],
        "algo.SPpaths" | "algo.SSpaths" => &["path", "pathWeight", "pathCost"],
        "algo.WCC" => &["node", "componentId"],
        "algo.labelPropagation" => &["node", "communityId"],
        "algo.HarmonicCentrality" => &["node", "score", "reachable"],
        "algo.MSF" => &["edges", "nodes"],
        "algo.maxFlow" => &["nodes", "edges", "edgeFlows", "maxFlow"],
        "algo.louvain" => &["node", "communityId", "modularity"],
        "algo.nodeSimilarity" => &["node1", "node2", "similarity"],
        "algo.triangleCount" => &["node", "triangles", "coefficient"],
        "algo.kCore" => &["node", "coreValue"],
        "algo.closeness" => &["node", "score", "reachable"],
        "algo.fastRP" => &["node", "embedding"],
        "algo.eigenvectorCentrality" => &["node", "score"],
        _ => return None,
    })
}

/// Accepted argument counts, as FalkorDB's.
pub(super) fn arity(name: &str) -> (usize, usize) {
    match name {
        "algo.pageRank" => (2, 2),
        "algo.BFS" => (3, 3),
        "algo.SPpaths" | "algo.SSpaths" | "algo.maxFlow" => (1, 1),
        _ => (0, 1),
    }
}

fn config(name: &str, args: &[Val], allowed: &[&str]) -> Result<Map, ExecError> {
    let map = match args.first() {
        None | Some(Val::Null) => Map::new(),
        Some(Val::Map(map)) => map.clone(),
        Some(_) => return Err(semantic(format!("{name} takes a configuration map"))),
    };
    let common = ["maxNodes", "maxRelationships"];
    if let Some(key) = map
        .keys()
        .find(|k| !allowed.contains(&k.as_str()) && !common.contains(&k.as_str()))
    {
        return Err(semantic(format!("unknown option {key} for {name}")));
    }
    Ok(map)
}

pub(super) fn names(map: &Map, key: &str) -> Result<Option<Vec<String>>, ExecError> {
    match map.get(key) {
        None | Some(Val::Null) => Ok(None),
        Some(Val::List(items)) => items
            .iter()
            .map(|v| match v {
                Val::Str(s) => Ok(s.clone()),
                _ => Err(semantic(format!("{key} must be a list of strings"))),
            })
            .collect::<Result<_, _>>()
            .map(Some),
        Some(_) => Err(semantic(format!("{key} must be a list of strings"))),
    }
}

fn text(map: &Map, key: &str) -> Result<Option<String>, ExecError> {
    match map.get(key) {
        None | Some(Val::Null) => Ok(None),
        Some(Val::Str(s)) => Ok(Some(s.clone())),
        Some(_) => Err(semantic(format!("{key} must be a string"))),
    }
}

pub(super) fn count(map: &Map, key: &str, default: usize, max: usize) -> Result<usize, ExecError> {
    match map.get(key) {
        None | Some(Val::Null) => Ok(default),
        Some(Val::Int(n)) if *n >= 0 && (*n as u64) <= max as u64 => Ok(*n as usize),
        Some(_) => Err(semantic(format!(
            "{key} must be an integer between 0 and {max}"
        ))),
    }
}

fn number(map: &Map, key: &str) -> Result<Option<f64>, ExecError> {
    match map.get(key) {
        None | Some(Val::Null) => Ok(None),
        Some(Val::Int(n)) => Ok(Some(*n as f64)),
        Some(Val::Float(f)) if f.is_finite() => Ok(Some(*f)),
        Some(_) => Err(semantic(format!("{key} must be a finite number"))),
    }
}

/// Labels a config names; an unknown label matches nothing, as in FalkorDB.
fn label_ids(ctx: &Context<'_, '_>, labels: Option<Vec<String>>) -> Option<Vec<TypeId>> {
    labels.map(|l| {
        l.iter()
            .filter_map(|l| ctx.catalog.node_type(l).map(|t| t.id))
            .collect()
    })
}
fn type_ids(ctx: &Context<'_, '_>, types: Option<Vec<String>>) -> Option<Vec<EdgeTypeId>> {
    types.map(|l| {
        l.iter()
            .filter_map(|l| ctx.catalog.edge_type(l).map(|t| t.id))
            .collect()
    })
}

fn too_large(who: &str, what: &str, limit: usize) -> ExecError {
    semantic(format!(
        "{who}: more than {limit} visible {what}; restrict it with nodeLabels/relationshipTypes or raise {} (the memory budget still applies)",
        if what == "nodes" { "maxNodes" } else { "maxRelationships" }
    ))
}

fn rel_weight(ctx: &Context<'_, '_>, rel: &Relationship, property: &str) -> Result<f64, ExecError> {
    match graph::edge_property(ctx, rel, property)? {
        Value::Int(n) => Ok(n as f64),
        Value::Float(f) if f.is_finite() => Ok(f),
        _ => Err(semantic(format!(
            "relationship property {property} must be a finite number on every relationship used"
        ))),
    }
}

fn num(x: f64) -> Val {
    if x.fract() == 0.0 && x.abs() < 9e15 {
        Val::Int(x as i64)
    } else {
        Val::Float(x)
    }
}

/// What an algorithm needs of the relationships, so that no more is kept.
#[derive(Clone, Copy, PartialEq)]
enum Shape {
    /// Where each node leads: 4 bytes per relationship.
    Out,
    /// The same in id order, parallel relationships once.
    Distinct,
    /// Where each node leads and what leads to it: 8 bytes per relationship.
    Both,
    /// The relationships themselves, for an algorithm that returns them or reads their
    /// properties, and no lists.
    Edges,
}

struct Edge {
    rel: Relationship,
    from: u32,
    to: u32,
}
/// The visible subgraph: nodes in id order, relationships with both ends in it. A node is its
/// place in `ids`. The relationships of a node keep the order of the store.
pub(in crate::exec) struct Net {
    ids: Vec<NodeId>,
    out: Rows<u32>,
    inn: Rows<u32>,
    edges: Vec<Edge>,
    /// Visible relationships, parallel ones included.
    count: usize,
}

impl Net {
    /// The ends of every relationship, in the order of the store.
    fn pairs(&self) -> impl Iterator<Item = (u32, u32)> + '_ {
        let listed = (0..self.out.len())
            .flat_map(|from| self.out.row(from).iter().map(move |&to| (from as u32, to)));
        self.edges.iter().map(|e| (e.from, e.to)).chain(listed)
    }
    fn allocated_bytes(&self) -> usize {
        self.ids.capacity() * size_of::<NodeId>()
            + self.out.allocated_bytes()
            + self.inn.allocated_bytes()
            + self.edges.capacity() * size_of::<Edge>()
    }
}

/// What defines a projection: the labels, the types, the two size limits and the shape.
type Projection = (
    Option<Vec<TypeId>>,
    Option<Vec<EdgeTypeId>>,
    usize,
    usize,
    Shape,
);

/// The last projection loaded, for a CALL that runs once per row, with the bytes retained
/// for it. Kept only when the query budget has room.
#[derive(Default)]
pub(in crate::exec) struct KeptNet(std::cell::RefCell<Option<(Projection, Rc<Net>, usize)>>);

impl KeptNet {
    pub(in crate::exec) fn clear(&self, budget: &Budget<'_>) {
        if let Some((_, net, credit)) = self.0.take() {
            drop(net);
            budget.release_cache(credit);
        }
    }
}

#[cfg(test)]
thread_local! {
    static LOADS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn load(
    ctx: &Context<'_, '_>,
    who: &str,
    map: &Map,
    (mut labels, mut types): Selection,
    shape: Shape,
) -> Result<Rc<Net>, ExecError> {
    let max_nodes = count(map, "maxNodes", MAX_NODES, MAX_NODES)?;
    let max_edges = count(
        map,
        "maxRelationships",
        MAX_RELATIONSHIPS,
        MAX_RELATIONSHIPS,
    )?;
    if max_nodes == 0 || max_edges == 0 {
        return Err(semantic(format!(
            "{} must be at least 1",
            if max_nodes == 0 {
                "maxNodes"
            } else {
                "maxRelationships"
            }
        )));
    }
    if let Some(labels) = &mut labels {
        labels.sort_unstable();
    }
    if let Some(types) = &mut types {
        types.sort_unstable();
    }
    let projection = (labels, types, max_nodes, max_edges, shape);
    let kept = ctx.cache.map(|cache| &cache.7);
    if let Some(kept) = kept {
        if let Some((found, net, _)) = &*kept.0.borrow() {
            if *found == projection {
                return Ok(Rc::clone(net));
            }
        }
        kept.clear(ctx.budget);
    }
    let (net, bytes) = {
        let _scope = ctx.budget.scope();
        let net = Rc::new(read(ctx, who, &projection)?);
        let bytes = net.allocated_bytes();
        (net, bytes)
    };
    match kept {
        Some(kept) if ctx.budget.try_retain_cache(bytes, 0)? => {
            *kept.0.borrow_mut() = Some((projection, Rc::clone(&net), bytes));
        }
        _ => ctx.budget.charge(bytes)?,
    }
    Ok(net)
}

fn read(
    ctx: &Context<'_, '_>,
    who: &str,
    (labels, types, max_nodes, max_edges, shape): &Projection,
) -> Result<Net, ExecError> {
    #[cfg(test)]
    LOADS.with(|n| n.set(n.get() + 1));
    let (max_nodes, max_edges, shape) = (*max_nodes, *max_edges, *shape);
    let mut ids = Vec::new();
    for ty in &ctx.catalog.node_types {
        if labels.as_ref().is_some_and(|l| !l.contains(&ty.id)) {
            continue;
        }
        store::visit_nodes_of_type::<ExecError>(ctx.txn, ty.id, |id| {
            ctx.budget.tick()?;
            if graph::visible(ctx, id)? {
                if ids.len() == max_nodes {
                    return Err(too_large(who, "nodes", max_nodes));
                }
                // A list that doubles, while it is copied.
                ctx.budget.charge(3 * size_of::<NodeId>())?;
                ids.push(id);
            }
            Ok(())
        })?;
    }
    ids.sort_unstable();
    ids.shrink_to_fit();
    let control = &mut |bytes| ctx.budget.charge(bytes);
    let listed = shape != Shape::Edges;
    let mut out = Rows::with_rows(if listed { ids.len() } else { 0 }, control)?;
    let (mut edges, mut count) = (Vec::new(), 0);
    for (from, &source) in ids.iter().enumerate() {
        ctx.budget.tick()?;
        store::visit_edges::<ExecError>(ctx.txn, Cf::Out, source, |e| {
            ctx.budget.tick()?;
            if types.as_ref().is_some_and(|t| !t.contains(&e.edge_type)) {
                return Ok(());
            }
            let Ok(to) = ids.binary_search(&e.other) else {
                return Ok(());
            };
            let rel = Relationship {
                source,
                edge_type: e.edge_type,
                target: e.other,
                id: e.id,
            };
            if !graph::edge_visible(ctx, &rel)? {
                return Ok(());
            }
            if count == max_edges {
                return Err(too_large(who, "relationships", max_edges));
            }
            count += 1;
            // The ceiling on nodes keeps their places within 32 bits.
            let (from, to) = (from as u32, to as u32);
            if listed {
                return out.push(to, control);
            }
            ctx.budget.charge(96)?;
            if edges.len() == edges.capacity() {
                // By two fifths: the old list and the new one stay within what was charged.
                edges.reserve_exact((edges.len() * 2 / 5).max(1));
            }
            edges.push(Edge { rel, from, to });
            Ok(())
        })?;
        if listed {
            let row = out.open_row();
            let keep = if shape == Shape::Distinct {
                row.sort_unstable();
                distinct(row)
            } else {
                row.len()
            };
            out.end_row(keep);
        }
    }
    let inn = match shape {
        Shape::Both => out.transposed(ids.len(), control)?,
        _ => Rows::default(),
    };
    Ok(Net {
        ids,
        out,
        inn,
        edges,
        count,
    })
}

/// Moves the distinct values of a sorted list to its front, and counts them.
fn distinct(sorted: &mut [u32]) -> usize {
    let mut kept = 0;
    for i in 0..sorted.len() {
        if i == 0 || sorted[i] != sorted[kept - 1] {
            sorted[kept] = sorted[i];
            kept += 1;
        }
    }
    kept
}

pub(super) fn run(
    name: &str,
    args: &[Val],
    ctx: &Context<'_, '_>,
    bind: Bind<'_>,
) -> Result<Vec<Bindings>, ExecError> {
    // A virtual graph's nodes live in its source, not in the store these read.
    if ctx.hybrid.is_some() || ctx.catalog.virtual_source.is_some() {
        return Err(ExecError::Unsupported(format!(
            "{name} is not available on a virtual graph"
        )));
    }
    match name {
        "algo.pageRank" => page_rank(ctx, args, bind),
        "algo.BFS" => bfs(ctx, args, bind),
        "algo.SPpaths" | "algo.SSpaths" => paths(name, ctx, args, bind),
        "algo.WCC" => wcc(ctx, args, bind),
        "algo.labelPropagation" => label_propagation(ctx, args, bind),
        "algo.betweenness" => betweenness(ctx, args, bind),
        "algo.HarmonicCentrality" => harmonic(ctx, args, bind),
        "algo.MSF" => msf(ctx, args, bind),
        "algo.maxFlow" => max_flow(ctx, args, bind),
        "algo.louvain" => more::louvain_call(ctx, args, bind),
        "algo.nodeSimilarity" => more::similarity_call(ctx, args, bind),
        "algo.triangleCount" => more::triangles_call(ctx, args, bind),
        "algo.kCore" => more::k_core_call(ctx, args, bind),
        "algo.closeness" => more::closeness_call(ctx, args, bind),
        "algo.fastRP" => more::fast_rp_call(ctx, args, bind),
        "algo.eigenvectorCentrality" => more::eigenvector_call(ctx, args, bind),
        _ => unreachable!("validated procedure"),
    }
}

fn selection(ctx: &Context<'_, '_>, map: &Map) -> Result<Selection, ExecError> {
    Ok((
        label_ids(ctx, names(map, "nodeLabels")?),
        type_ids(ctx, names(map, "relationshipTypes")?),
    ))
}

fn page_rank(
    ctx: &Context<'_, '_>,
    args: &[Val],
    bind: Bind<'_>,
) -> Result<Vec<Bindings>, ExecError> {
    let one = |v: &Val| match v {
        Val::Null => Ok(None),
        Val::Str(s) => Ok(Some(vec![s.clone()])),
        _ => Err(semantic(
            "algo.pageRank takes a label and a relationship type, or null",
        )),
    };
    let selection = (
        label_ids(ctx, one(&args[0])?),
        type_ids(ctx, one(&args[1])?),
    );
    // The adjacency is boolean, as FalkorDB's: parallel relationships count once.
    let net = load(
        ctx,
        "algo.pageRank",
        &Map::new(),
        selection,
        Shape::Distinct,
    )?;
    ctx.budget.charge(net.ids.len() * 24)?;
    let ranks = net
        .out
        .pagerank_with_check(100, 0.85, 1e-4, || ctx.budget.check_deadline().is_err())?;
    net.ids
        .iter()
        .zip(ranks.scores)
        .map(|(id, score)| bind(vec![Val::Node(*id), Val::Float(score)]))
        .collect()
}

fn wcc(ctx: &Context<'_, '_>, args: &[Val], bind: Bind<'_>) -> Result<Vec<Bindings>, ExecError> {
    let map = config("algo.WCC", args, &["nodeLabels", "relationshipTypes"])?;
    let net = load(ctx, "algo.WCC", &map, selection(ctx, &map)?, Shape::Out)?;
    ctx.budget.charge(net.ids.len() * 24)?;
    let result = net
        .out
        .weak_components_with_check(|| ctx.budget.check_deadline().is_err())?;
    // The component id is `id()` of its first node, like FalkorDB's internal id.
    net.ids
        .iter()
        .zip(&result.components)
        .map(|(id, rep)| {
            bind(vec![
                Val::Node(*id),
                Val::Int(graph::shown_id(ctx, net.ids[*rep]).0 as i64),
            ])
        })
        .collect()
}

fn label_propagation(
    ctx: &Context<'_, '_>,
    args: &[Val],
    bind: Bind<'_>,
) -> Result<Vec<Bindings>, ExecError> {
    let map = config(
        "algo.labelPropagation",
        args,
        &["nodeLabels", "relationshipTypes", "maxIterations"],
    )?;
    let rounds = count(&map, "maxIterations", 10, 1000)?;
    let net = load(
        ctx,
        "algo.labelPropagation",
        &map,
        selection(ctx, &map)?,
        Shape::Both,
    )?;
    let n = net.ids.len();
    ctx.budget.charge(n * 24)?;
    // A label is a place in `ids`, which has the order of the ids.
    let mut label: Vec<u32> = (0..n as u32).collect();
    let mut next = label.clone();
    let (mut votes, mut voted) = (vec![0u32; n], Vec::<u32>::new());
    // Synchronous (LDBC Graphalytics) propagation: the most frequent label among in- and
    // out-neighbours, the smallest one on a tie. It can oscillate, like FalkorDB's.
    for _ in 0..rounds {
        let mut changed = false;
        for v in 0..n {
            ctx.budget.tick()?;
            for &other in net.out.row(v).iter().chain(net.inn.row(v)) {
                let l = label[other as usize];
                if votes[l as usize] == 0 {
                    voted.push(l);
                }
                votes[l as usize] += 1;
            }
            let (mut best, mut most) = (label[v], 0);
            for l in voted.drain(..) {
                let count = std::mem::take(&mut votes[l as usize]);
                if count > most || count == most && l < best {
                    (best, most) = (l, count);
                }
            }
            changed |= best != label[v];
            next[v] = best;
        }
        std::mem::swap(&mut label, &mut next);
        if !changed {
            break;
        }
    }
    net.ids
        .iter()
        .zip(label)
        .map(|(id, l)| {
            let community = graph::shown_id(ctx, net.ids[l as usize]).0 as i64;
            bind(vec![Val::Node(*id), Val::Int(community)])
        })
        .collect()
}

/// Breadth-first distances from `source` along out-edges; `None` where unreachable.
fn distances(
    ctx: &Context<'_, '_>,
    net: &Net,
    source: usize,
    queue: &mut Vec<usize>,
    dist: &mut [i64],
) -> Result<(), ExecError> {
    dist.fill(-1);
    queue.clear();
    dist[source] = 0;
    queue.push(source);
    let mut head = 0;
    while head < queue.len() {
        ctx.budget.tick()?;
        let u = queue[head];
        head += 1;
        for &v in net.out.row(u) {
            let v = v as usize;
            if dist[v] < 0 {
                dist[v] = dist[u] + 1;
                queue.push(v);
            }
        }
    }
    Ok(())
}

fn betweenness(
    ctx: &Context<'_, '_>,
    args: &[Val],
    bind: Bind<'_>,
) -> Result<Vec<Bindings>, ExecError> {
    let map = config(
        "algo.betweenness",
        args,
        &[
            "nodeLabels",
            "relationshipTypes",
            "samplingSize",
            "samplingSeed",
        ],
    )?;
    let sample = count(&map, "samplingSize", 32, 1_000_000)?;
    let seed = match map.get("samplingSeed") {
        None | Some(Val::Null) => 0,
        Some(Val::Int(n)) => *n,
        Some(_) => return Err(semantic("samplingSeed must be an integer")),
    };
    let net = load(
        ctx,
        "algo.betweenness",
        &map,
        selection(ctx, &map)?,
        Shape::Both,
    )?;
    let n = net.ids.len();
    ctx.budget.charge(n * 80)?;
    let mut sources: Vec<usize> = (0..n).collect();
    if sample < n {
        // Partial Fisher-Yates with xorshift64; seed 0 means "any".
        let mut state = if seed == 0 {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(1, |d| d.as_nanos() as u64)
        } else {
            seed as u64
        } | 1;
        for i in 0..sample {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            sources.swap(i, i + (state % (n - i) as u64) as usize);
        }
        sources.truncate(sample);
    }
    let mut score = vec![0.0f64; n];
    let (mut dist, mut sigma, mut delta) = (vec![-1i64; n], vec![0.0f64; n], vec![0.0f64; n]);
    let mut order: Vec<usize> = Vec::new();
    for s in sources {
        distances(ctx, &net, s, &mut order, &mut dist)?;
        sigma.fill(0.0);
        delta.fill(0.0);
        sigma[s] = 1.0;
        for &u in &order {
            ctx.budget.tick()?;
            for &v in net.out.row(u) {
                let v = v as usize;
                if dist[v] == dist[u] + 1 {
                    sigma[v] += sigma[u];
                }
            }
        }
        for &w in order.iter().rev() {
            ctx.budget.tick()?;
            for &v in net.inn.row(w) {
                let v = v as usize;
                if dist[v] >= 0 && dist[w] == dist[v] + 1 {
                    delta[v] += sigma[v] / sigma[w] * (1.0 + delta[w]);
                }
            }
            if w != s {
                score[w] += delta[w];
            }
        }
    }
    net.ids
        .iter()
        .zip(score)
        .map(|(id, s)| bind(vec![Val::Node(*id), Val::Float(s)]))
        .collect()
}

fn harmonic(
    ctx: &Context<'_, '_>,
    args: &[Val],
    bind: Bind<'_>,
) -> Result<Vec<Bindings>, ExecError> {
    let map = config(
        "algo.HarmonicCentrality",
        args,
        &["nodeLabels", "relationshipTypes"],
    )?;
    let net = load(
        ctx,
        "algo.HarmonicCentrality",
        &map,
        selection(ctx, &map)?,
        Shape::Out,
    )?;
    let n = net.ids.len();
    // Exact (FalkorDB estimates with sketches): one search per node.
    let work = n.saturating_mul(n + net.count);
    if work > 400_000_000 {
        return Err(semantic(format!(
            "algo.HarmonicCentrality: {n} nodes is too many for the exact computation; restrict it with nodeLabels/relationshipTypes"
        )));
    }
    ctx.budget.charge(n * 24)?;
    let (mut dist, mut queue) = (vec![-1i64; n], Vec::new());
    let mut rows = Vec::with_capacity(n);
    for u in 0..n {
        distances(ctx, &net, u, &mut queue, &mut dist)?;
        let score = dist
            .iter()
            .filter(|d| **d > 0)
            .fold(0.0, |sum, d| sum + 1.0 / *d as f64);
        let reachable = dist.iter().filter(|d| **d > 0).count();
        rows.push(bind(vec![
            Val::Node(net.ids[u]),
            Val::Float(score),
            Val::Int(reachable as i64),
        ])?);
    }
    Ok(rows)
}

fn bfs(ctx: &Context<'_, '_>, args: &[Val], bind: Bind<'_>) -> Result<Vec<Bindings>, ExecError> {
    let start = match &args[0] {
        Val::Node(id) => *id,
        Val::Null => return Ok(vec![]),
        _ => return Err(semantic("Source must be a node or null")),
    };
    let depth = match &args[1] {
        Val::Int(n) => *n,
        _ => return Err(semantic("algo.BFS max depth must be an integer")),
    };
    let types = match &args[2] {
        Val::Null => None,
        Val::Str(s) => type_ids(ctx, Some(vec![s.clone()])),
        _ => {
            return Err(semantic(
                "algo.BFS relationship type must be a string or null",
            ))
        }
    };
    if !graph::visible(ctx, start)? {
        return Ok(vec![]);
    }
    let mut seen = HashSet::from([start]);
    let mut level = vec![start];
    let (mut nodes, mut edges) = (Vec::new(), Vec::new());
    let mut reached = 0;
    while !level.is_empty() && (depth <= 0 || reached < depth) {
        // Ascending id within a level; the lowest-id parent claims a node.
        let mut next: BTreeMap<NodeId, Relationship> = BTreeMap::new();
        for &u in &level {
            ctx.budget.tick()?;
            store::visit_edges::<ExecError>(ctx.txn, Cf::Out, u, |e| {
                ctx.budget.tick()?;
                if types.as_ref().is_some_and(|t| !t.contains(&e.edge_type))
                    || seen.contains(&e.other)
                    || next.contains_key(&e.other)
                {
                    return Ok(());
                }
                let rel = Relationship {
                    source: u,
                    edge_type: e.edge_type,
                    target: e.other,
                    id: e.id,
                };
                if graph::visible(ctx, e.other)? && graph::edge_visible(ctx, &rel)? {
                    ctx.budget.charge(160)?;
                    next.insert(e.other, rel);
                }
                Ok(())
            })?;
        }
        level = next.keys().copied().collect();
        for (node, rel) in next {
            seen.insert(node);
            nodes.push(Val::Node(node));
            edges.push(Val::Rel(rel));
        }
        reached += 1;
    }
    Ok(vec![bind(vec![
        Val::List(nodes.into()),
        Val::List(edges.into()),
    ])?])
}

struct Partial {
    weight: f64,
    cost: f64,
    seq: u64,
    nodes: Vec<NodeId>,
    rels: Vec<Relationship>,
}
impl PartialEq for Partial {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for Partial {}
impl PartialOrd for Partial {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Partial {
    /// Reversed: the heap pops the lightest, then shortest, then oldest path.
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .weight
            .total_cmp(&self.weight)
            .then(other.rels.len().cmp(&self.rels.len()))
            .then(other.seq.cmp(&self.seq))
    }
}

/// Hands `each` the visible relationships leaving `tip` and the node each one leads to; a
/// node `skip` accepts is passed over before it is judged.
fn neighbours(
    ctx: &Context<'_, '_>,
    (families, types): (&[Cf], Option<&[EdgeTypeId]>),
    tip: NodeId,
    skip: impl Fn(NodeId) -> bool,
    mut each: impl FnMut(NodeId, Relationship) -> Result<(), ExecError>,
) -> Result<(), ExecError> {
    for &cf in families {
        store::visit_edges::<ExecError>(ctx.txn, cf, tip, |e| {
            ctx.budget.tick()?;
            if types.is_some_and(|t| !t.contains(&e.edge_type)) || skip(e.other) {
                return Ok(());
            }
            let (source, target) = if cf == Cf::Out {
                (tip, e.other)
            } else {
                (e.other, tip)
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
            each(e.other, rel)
        })?;
    }
    Ok(())
}

fn step_weight(
    ctx: &Context<'_, '_>,
    rel: &Relationship,
    property: Option<&str>,
    without: f64,
) -> Result<f64, ExecError> {
    let weight = property.map_or(Ok(without), |p| rel_weight(ctx, rel, p))?;
    if weight < 0.0 {
        return Err(semantic("weights and costs must be non-negative"));
    }
    Ok(weight)
}

/// The lightest path between two nodes (then the one with fewest relationships), each node
/// expanded once. `max_len` counts relationships, so it is exact only without a weight.
fn lightest(
    ctx: &Context<'_, '_>,
    walk: (&[Cf], Option<&[EdgeTypeId]>),
    source: NodeId,
    target: NodeId,
    weight: Option<&str>,
    max_len: usize,
) -> Result<Option<(f64, PathVal)>, ExecError> {
    // Weights are never negative, so their bits sort as they do.
    let mut heap = BinaryHeap::from([Reverse((0u64, 0usize, 0u64, source))]);
    let mut best = HashMap::from([(source, ((0u64, 0usize), None::<(NodeId, Relationship)>))]);
    let mut seq = 0;
    while let Some(Reverse((bits, hops, _, tip))) = heap.pop() {
        ctx.budget.tick()?;
        if tip == target {
            let (mut nodes, mut rels) = (vec![target], vec![]);
            while let Some((before, rel)) = best[&nodes[nodes.len() - 1]].1 {
                nodes.push(before);
                rels.push(rel);
            }
            nodes.reverse();
            rels.reverse();
            return Ok(Some((f64::from_bits(bits), PathVal { nodes, rels })));
        }
        if best[&tip].0 < (bits, hops) || hops >= max_len {
            continue;
        }
        neighbours(
            ctx,
            walk,
            tip,
            |_| false,
            |other, rel| {
                let total = f64::from_bits(bits) + step_weight(ctx, &rel, weight, 1.0)?;
                let key = (total.to_bits(), hops + 1);
                if best.get(&other).is_some_and(|(known, _)| *known <= key) {
                    return Ok(());
                }
                ctx.budget.charge(256)?;
                best.insert(other, (key, Some((tip, rel))));
                seq += 1;
                heap.push(Reverse((key.0, key.1, seq, other)));
                Ok(())
            },
        )?;
    }
    Ok(None)
}

/// `algo.SPpaths` / `algo.SSpaths`: simple paths in order of increasing weight
/// (best-first search), at most `pathCount`; 0 means every path of the lightest weight.
fn paths(
    name: &str,
    ctx: &Context<'_, '_>,
    args: &[Val],
    bind: Bind<'_>,
) -> Result<Vec<Bindings>, ExecError> {
    let single = name == "algo.SSpaths";
    let map = config(
        name,
        args,
        &[
            "sourceNode",
            "targetNode",
            "relTypes",
            "weightProp",
            "costProp",
            "maxCost",
            "maxLen",
            "relDirection",
            "pathCount",
        ],
    )?;
    let node = |key: &str| match map.get(key) {
        Some(Val::Node(id)) => Ok(Some(*id)),
        None | Some(Val::Null) => Ok(None),
        Some(_) => Err(semantic(format!("{key} must be a node"))),
    };
    let source = node("sourceNode")?;
    let target = node("targetNode")?;
    let Some(source) = source else {
        return Err(semantic(if single {
            "sourceNode is required"
        } else {
            "sourceNode and targetNode are required"
        }));
    };
    if !single && target.is_none() {
        return Err(semantic("sourceNode and targetNode are required"));
    }
    let target = if single { None } else { target };
    let types = type_ids(ctx, names(&map, "relTypes")?);
    let (weight_prop, cost_prop) = (text(&map, "weightProp")?, text(&map, "costProp")?);
    let max_cost = number(&map, "maxCost")?;
    let max_len = count(&map, "maxLen", NO_LIMIT, NO_LIMIT)?;
    let wanted = count(&map, "pathCount", 1, 1_000_000)?;
    let families: &[Cf] = match text(&map, "relDirection")?.as_deref() {
        None | Some("outgoing") => &[Cf::Out],
        Some("incoming") => &[Cf::In],
        Some("both") => &[Cf::Out, Cf::In],
        Some(_) => return Err(semantic("relDirection must be outgoing, incoming or both")),
    };
    for end in std::iter::once(source).chain(target) {
        if !graph::visible(ctx, end)? {
            return Ok(vec![]);
        }
    }
    let walk = (families, types.as_deref());
    let (weight_prop, cost_prop) = (weight_prop.as_deref(), cost_prop.as_deref());
    let row = |weight: f64, cost: f64, path: PathVal| {
        let cost = if cost_prop.is_some() {
            cost
        } else if weight_prop.is_none() {
            weight
        } else {
            0.0
        };
        bind(vec![Val::Path(Box::new(path)), num(weight), num(cost)])
    };
    if let Some(target) = target {
        if source == target {
            return Ok(vec![]);
        }
        // One path with no limit a lighter prefix could break is a plain shortest path.
        let plain = wanted == 1
            && (max_cost.is_none() || cost_prop.is_none())
            && (weight_prop.is_none() || max_len == NO_LIMIT);
        let weight = weight_prop.filter(|_| plain);
        let Some((total, path)) = lightest(ctx, walk, source, target, weight, max_len)? else {
            // No path at all: trying every simple one would find that out far too late.
            return Ok(vec![]);
        };
        if plain {
            let mut cost = 0.0;
            for rel in &path.rels {
                cost += step_weight(ctx, rel, cost_prop, 0.0)?;
            }
            return Ok(vec![row(total, cost, path)?]);
        }
    }
    let mut heap = BinaryHeap::new();
    heap.push(Partial {
        weight: 0.0,
        cost: 0.0,
        seq: 0,
        nodes: vec![source],
        rels: vec![],
    });
    let mut seq = 1;
    let (mut rows, mut best) = (Vec::new(), None::<f64>);
    while let Some(path) = heap.pop() {
        ctx.budget.tick()?;
        let tip = *path.nodes.last().expect("a path has a node");
        if path.nodes.len() > 1 && target.is_none_or(|t| t == tip) {
            if wanted == 0 && best.is_some_and(|b| path.weight > b + EPS) {
                break;
            }
            best.get_or_insert(path.weight);
            let found = PathVal {
                nodes: path.nodes.clone(),
                rels: path.rels.clone(),
            };
            rows.push(row(path.weight, path.cost, found)?);
            if wanted > 0 && rows.len() == wanted {
                break;
            }
            if target.is_some() {
                continue;
            }
        }
        if path.rels.len() >= max_len {
            continue;
        }
        neighbours(
            ctx,
            walk,
            tip,
            |other| path.nodes.contains(&other),
            |other, rel| {
                let step = step_weight(ctx, &rel, weight_prop, 1.0)?;
                let cost = path.cost + step_weight(ctx, &rel, cost_prop, 0.0)?;
                if max_cost.is_some_and(|m| cost > m) {
                    return Ok(());
                }
                ctx.budget.charge(96 + 40 * (path.rels.len() + 1))?;
                let mut nodes = path.nodes.clone();
                nodes.push(other);
                let mut rels = path.rels.clone();
                rels.push(rel);
                seq += 1;
                heap.push(Partial {
                    weight: path.weight + step,
                    cost,
                    seq,
                    nodes,
                    rels,
                });
                Ok(())
            },
        )?;
    }
    Ok(rows)
}

fn find(parent: &mut [usize], mut x: usize) -> usize {
    while parent[x] != x {
        parent[x] = parent[parent[x]];
        x = parent[x];
    }
    x
}

/// A tree of the forest, at the place of its root: its relationships and its nodes.
type Tree = (Vec<Val>, Vec<Val>);

fn msf(ctx: &Context<'_, '_>, args: &[Val], bind: Bind<'_>) -> Result<Vec<Bindings>, ExecError> {
    let map = config(
        "algo.MSF",
        args,
        &[
            "nodeLabels",
            "relationshipTypes",
            "objective",
            "weightAttribute",
        ],
    )?;
    let maximize = match text(&map, "objective")?.as_deref() {
        None | Some("minimize") => false,
        Some("maximize") => true,
        Some(_) => return Err(semantic("objective must be minimize or maximize")),
    };
    let weight = text(&map, "weightAttribute")?;
    let net = load(ctx, "algo.MSF", &map, selection(ctx, &map)?, Shape::Edges)?;
    let n = net.ids.len();
    // A union-find entry, a chosen relationship and a tree's two lists per node, and what the
    // lists hold, which can have twice the room they need.
    let per_node = 16 + size_of::<Tree>() + 4 * size_of::<Val>();
    ctx.budget.charge(net.edges.len() * 16 + n * per_node)?;
    let mut order: Vec<(f64, usize)> = Vec::with_capacity(net.edges.len());
    for (i, e) in net.edges.iter().enumerate() {
        ctx.budget.tick()?;
        let w = match &weight {
            Some(p) => rel_weight(ctx, &e.rel, p)?,
            None => 0.0,
        };
        order.push((if maximize { -w } else { w }, i));
    }
    order.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
    ctx.budget.check_deadline()?;
    let mut parent: Vec<usize> = (0..n).collect();
    let mut chosen = Vec::new();
    for (_, i) in order {
        ctx.budget.tick()?;
        let (a, b) = (
            find(&mut parent, net.edges[i].from as usize),
            find(&mut parent, net.edges[i].to as usize),
        );
        if a != b {
            parent[a] = b;
            chosen.push(i);
        }
    }
    // One row per tree, an isolated node being a tree of its own, as FalkorDB.
    let mut trees = vec![Tree::default(); n];
    for v in 0..n {
        ctx.budget.tick()?;
        trees[find(&mut parent, v)].1.push(Val::Node(net.ids[v]));
    }
    for i in chosen {
        ctx.budget.tick()?;
        let root = find(&mut parent, net.edges[i].from as usize);
        trees[root].0.push(Val::Rel(net.edges[i].rel));
    }
    trees
        .into_iter()
        .filter(|(_, nodes)| !nodes.is_empty())
        .map(|(edges, nodes)| bind(vec![Val::List(edges.into()), Val::List(nodes.into())]))
        .collect()
}

fn max_flow(
    ctx: &Context<'_, '_>,
    args: &[Val],
    bind: Bind<'_>,
) -> Result<Vec<Bindings>, ExecError> {
    let map = config(
        "algo.maxFlow",
        args,
        &[
            "sourceNodes",
            "targetNodes",
            "relationshipTypes",
            "capacityProperty",
            "nodeLabels",
        ],
    )?;
    let ends = |key: &str| match map.get(key) {
        Some(Val::List(items)) if !items.is_empty() => items
            .iter()
            .map(|v| match v {
                Val::Node(id) => Ok(*id),
                _ => Err(semantic(format!("{key} must be an array of nodes"))),
            })
            .collect::<Result<Vec<_>, _>>(),
        _ => Err(semantic(format!("{key} must be an array of nodes"))),
    };
    let (sources, targets) = (ends("sourceNodes")?, ends("targetNodes")?);
    if names(&map, "relationshipTypes")?.is_none_or(|t| t.len() != 1) {
        return Err(semantic(
            "relationshipTypes is required and must contain exactly one type",
        ));
    }
    let capacity = text(&map, "capacityProperty")?.unwrap_or_else(|| "capacity".into());
    let net = load(
        ctx,
        "algo.maxFlow",
        &map,
        selection(ctx, &map)?,
        Shape::Edges,
    )?;
    let (n, m) = (net.ids.len(), net.edges.len());
    let index = |ids: &[NodeId]| -> Vec<usize> {
        ids.iter()
            .filter_map(|id| net.ids.binary_search(id).ok())
            .collect()
    };
    let (sources, targets) = (index(&sources), index(&targets));
    if sources.iter().any(|s| targets.contains(s)) {
        return Err(semantic("a node cannot be both a source and a target"));
    }
    // Arc 2k is relationship k, arc 2k+1 its reverse; the super source/sink are n and n+1.
    let (s, t) = (n, n + 1);
    ctx.budget.charge(2 * (m + n) * 48 + (n + 2) * 48)?;
    let mut cap: Vec<f64> = Vec::with_capacity(2 * (m + n));
    let mut arcs: Vec<(usize, usize)> = Vec::with_capacity(2 * (m + n));
    for e in &net.edges {
        let c = match graph::edge_property(ctx, &e.rel, &capacity)? {
            Value::Int(c) if c >= 0 => c as f64,
            Value::Float(c) if c.is_finite() && c >= 0.0 => c,
            Value::Null => 0.0,
            _ => {
                return Err(semantic(format!(
                    "{capacity} must be a non-negative number"
                )))
            }
        };
        let (from, to) = (e.from as usize, e.to as usize);
        arcs.extend([(from, to), (to, from)]);
        cap.extend([c, 0.0]);
    }
    for &x in &sources {
        arcs.extend([(s, x), (x, s)]);
        cap.extend([f64::INFINITY, 0.0]);
    }
    for &x in &targets {
        arcs.extend([(x, t), (t, x)]);
        cap.extend([f64::INFINITY, 0.0]);
    }
    let mut adjacent = vec![Vec::new(); n + 2];
    for (a, &(from, _)) in arcs.iter().enumerate() {
        ctx.budget.tick()?;
        adjacent[from].push(a);
    }
    let original = cap.clone();
    let mut total = 0.0;
    loop {
        let mut level = vec![-1i32; n + 2];
        level[s] = 0;
        let mut queue = VecDeque::from([s]);
        while let Some(u) = queue.pop_front() {
            ctx.budget.tick()?;
            for &a in &adjacent[u] {
                if cap[a] > EPS && level[arcs[a].1] < 0 {
                    level[arcs[a].1] = level[u] + 1;
                    queue.push_back(arcs[a].1);
                }
            }
        }
        if level[t] < 0 {
            break;
        }
        let mut next = vec![0usize; n + 2];
        let (mut u, mut stack): (usize, Vec<usize>) = (s, vec![]);
        loop {
            ctx.budget.tick()?;
            if u == t {
                let push = stack.iter().map(|&a| cap[a]).fold(f64::INFINITY, f64::min);
                for &a in &stack {
                    cap[a] -= push;
                    cap[a ^ 1] += push;
                }
                total += push;
                (u, stack) = (s, vec![]);
                continue;
            }
            let found = (next[u]..adjacent[u].len()).find(|&i| {
                let a = adjacent[u][i];
                cap[a] > EPS && level[arcs[a].1] == level[u] + 1
            });
            match found {
                Some(i) => {
                    next[u] = i;
                    stack.push(adjacent[u][i]);
                    u = arcs[adjacent[u][i]].1;
                }
                None if u == s => break,
                None => {
                    level[u] = -1;
                    let a = stack.pop().expect("not at the source");
                    u = arcs[a].0;
                    next[u] += 1;
                }
            }
        }
    }
    let (mut nodes, mut edges, mut flows) = (BTreeSet::new(), Vec::new(), Vec::new());
    for (k, e) in net.edges.iter().enumerate() {
        ctx.budget.tick()?;
        let flow = original[2 * k] - cap[2 * k];
        if flow > EPS {
            nodes.extend([e.from as usize, e.to as usize]);
            edges.push(Val::Rel(e.rel));
            flows.push(Val::Float(flow));
        }
    }
    let nodes = nodes.into_iter().map(|v| Val::Node(net.ids[v])).collect();
    Ok(vec![bind(vec![
        Val::List(nodes),
        Val::List(edges.into()),
        Val::List(flows.into()),
        num(total),
    ])?])
}

#[cfg(test)]
mod tests {
    use super::*;
    use brainwire_store::db::{Resources, StoreConfig};

    #[test]
    fn a_call_after_a_match_loads_each_projection_once() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
        db.apply_ontology(
            &serde_json::from_value(serde_json::json!({
                "version": "1",
                "nodes": [{"label":"A"}, {"label":"B"}],
                "edges": [{"type":"T","from":{"label":"A"},"to":{"label":"A"}}]
            }))
            .unwrap(),
        )
        .unwrap();
        let run = |q: &str| {
            LOADS.with(|n| n.set(0));
            let rows = execute(&db, q, &BTreeMap::new())
                .unwrap_or_else(|e| panic!("{q}: {e}"))
                .rows;
            (
                LOADS.with(|n| n.get()),
                rows.first().cloned().unwrap_or_default(),
            )
        };
        run("UNWIND range(1, 50) AS i CREATE (:A {entity_id: toString(i)})");
        run("MATCH (a:A {entity_id:'1'}), (b:A {entity_id:'2'}) CREATE (a)-[:T]->(b)");
        let rows = |n: i64| vec![Out::Value(Value::Int(n))];
        for call in [
            "algo.WCC()",
            "algo.pageRank('A', 'T')",
            "algo.pageRank(null, null)",
            "algo.labelPropagation({nodeLabels:['A', 'B'], relationshipTypes:['T']})",
            "algo.betweenness({samplingSeed: 7})",
            "algo.HarmonicCentrality()",
            "algo.louvain()",
            "algo.triangleCount()",
            "algo.kCore()",
            "algo.closeness()",
            "algo.fastRP({embeddingDimension: 8})",
            "algo.eigenvectorCentrality()",
        ] {
            let q = format!("MATCH (a:A) CALL {call} YIELD node RETURN count(node)");
            assert_eq!(run(&q), (1, rows(2500)), "{call}");
        }
        assert_eq!(
            run("MATCH (a:A) CALL algo.nodeSimilarity() YIELD node1 RETURN count(node1)"),
            (1, rows(0))
        );
        assert_eq!(
            run("MATCH (a:A) CALL algo.MSF() YIELD nodes RETURN count(nodes)"),
            (1, rows(50 * 49))
        );
        assert_eq!(
            run("MATCH (a:A), (b:A {entity_id:'2'}) WHERE a <> b CALL algo.maxFlow({sourceNodes:[a], targetNodes:[b], relationshipTypes:['T']}) YIELD maxFlow RETURN count(maxFlow)"),
            (1, rows(49))
        );
        // Another projection is another graph.
        assert_eq!(
            run("UNWIND ['A', 'A', 'B', 'B'] AS l CALL algo.pageRank(l, null) YIELD node RETURN count(node)"),
            (2, rows(100))
        );
    }
}
