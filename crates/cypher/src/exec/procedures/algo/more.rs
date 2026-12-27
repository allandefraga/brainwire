//! Louvain, node similarity, triangles, k-core, closeness, FastRP and eigenvector centrality,
//! over the same visible projection as the rest of `algo.*` (see its `load`): the same options,
//! the same memory accounting, the same deadline checks.
use super::*;

type Tick<'a> = &'a mut dyn FnMut() -> Result<(), ExecError>;

/// A count option that has to be at least 1.
fn positive(map: &Map, key: &str, default: usize, max: usize) -> Result<usize, ExecError> {
    match count(map, key, default, max)? {
        0 => Err(semantic(format!("{key} must be at least 1"))),
        n => Ok(n),
    }
}

/// The weight of every relationship: 1, or the property, which must be finite and not negative.
fn weights(
    ctx: &Context<'_, '_>,
    net: &Net,
    property: Option<&str>,
) -> Result<Vec<f64>, ExecError> {
    let Some(property) = property else {
        return Ok(vec![1.0; net.edges.len()]);
    };
    net.edges
        .iter()
        .map(|e| {
            ctx.budget.tick()?;
            match rel_weight(ctx, &e.rel, property)? {
                w if w < 0.0 => Err(semantic("weights must be non-negative")),
                w => Ok(w),
            }
        })
        .collect()
}

/// An undirected weighted graph: parallel relationships merged by summing, self loops kept
/// apart (a loop of weight w adds 2w to its node's degree).
struct Und {
    off: Vec<usize>,
    adj: Vec<u32>,
    w: Vec<f64>,
    own: Vec<f64>,
}

impl Und {
    fn new(
        n: usize,
        pairs: impl Iterator<Item = (u32, u32, f64)>,
        mut own: Vec<f64>,
        tick: Tick<'_>,
    ) -> Result<Und, ExecError> {
        own.resize(n, 0.0);
        let mut both = Vec::new();
        for (a, b, w) in pairs {
            tick()?;
            if a == b {
                own[a as usize] += w;
            } else if w > 0.0 {
                both.push((a, b, w));
                both.push((b, a, w));
            }
        }
        both.sort_unstable_by_key(|e| (e.0, e.1));
        let (mut off, mut adj, mut w) = (vec![0; n + 1], Vec::new(), Vec::new());
        for (a, b, x) in both {
            tick()?;
            if off[a as usize + 1] > 0 && adj.last() == Some(&b) && off[a as usize + 1] == adj.len()
            {
                *w.last_mut().unwrap() += x;
                continue;
            }
            adj.push(b);
            w.push(x);
            off[a as usize + 1] = adj.len();
        }
        // A node without entries left its offset at 0: carry the previous one forward.
        for i in 1..=n {
            off[i] = off[i].max(off[i - 1]);
        }
        Ok(Und { off, adj, w, own })
    }
    fn len(&self) -> usize {
        self.own.len()
    }
    fn row(&self, i: usize) -> std::ops::Range<usize> {
        self.off[i]..self.off[i + 1]
    }
    fn degree(&self, i: usize) -> f64 {
        self.w[self.row(i)].iter().sum::<f64>() + 2.0 * self.own[i]
    }
}

/// Modularity of `community` on `g`, computed from the sums over its communities.
fn modularity(g: &Und, community: &[u32]) -> f64 {
    let n = g.len();
    let (mut inside, mut total) = (vec![0.0; n], vec![0.0; n]);
    let mut m2 = 0.0;
    for i in 0..n {
        let (c, d) = (community[i] as usize, g.degree(i));
        m2 += d;
        total[c] += d;
        inside[c] += 2.0 * g.own[i];
        for e in g.row(i) {
            if community[g.adj[e] as usize] as usize == c {
                inside[c] += g.w[e];
            }
        }
    }
    if m2 == 0.0 {
        return 0.0;
    }
    (0..n)
        .map(|c| inside[c] / m2 - (total[c] / m2).powi(2))
        .sum()
}

/// One level of Louvain: nodes move, in order, to the neighbouring community that gains the
/// most modularity, until a pass moves none or `passes` are used. Returns whether any moved.
fn local_moves(
    g: &Und,
    passes: usize,
    comm: &mut [u32],
    tick: Tick<'_>,
) -> Result<bool, ExecError> {
    let k = g.len();
    let deg: Vec<f64> = (0..k).map(|i| g.degree(i)).collect();
    let m2: f64 = deg.iter().sum();
    if m2 == 0.0 {
        return Ok(false);
    }
    let mut total = deg.clone();
    let (mut to, mut touched) = (vec![0.0f64; k], Vec::<u32>::new());
    let mut any = false;
    for _ in 0..passes {
        let mut moved = false;
        for i in 0..k {
            tick()?;
            let own = comm[i] as usize;
            touched.clear();
            for e in g.row(i) {
                let c = comm[g.adj[e] as usize] as usize;
                if to[c] == 0.0 {
                    touched.push(c as u32);
                }
                to[c] += g.w[e];
            }
            total[own] -= deg[i];
            let gain = |c: usize, to: &[f64]| to[c] - total[c] * deg[i] / m2;
            let (mut best, mut best_gain) = (own, gain(own, &to));
            for &c in &touched {
                let x = gain(c as usize, &to);
                if x > best_gain + 1e-12 {
                    (best, best_gain) = (c as usize, x);
                }
            }
            total[best] += deg[i];
            if best != own {
                comm[i] = best as u32;
                moved = true;
            }
            for &c in &touched {
                to[c as usize] = 0.0;
            }
        }
        if !moved {
            break;
        }
        any = true;
    }
    Ok(any)
}

/// The community of every node, numbered by its first member.
fn louvain(g: Und, levels: usize, passes: usize, tick: Tick<'_>) -> Result<Vec<u32>, ExecError> {
    let n = g.len();
    let mut member: Vec<u32> = (0..n as u32).collect();
    let mut g = g;
    for _ in 0..levels {
        let mut comm: Vec<u32> = (0..g.len() as u32).collect();
        if !local_moves(&g, passes, &mut comm, tick)? {
            break;
        }
        // Renumber by first appearance, so the result does not depend on the moves' history.
        let mut renumber = vec![u32::MAX; g.len()];
        let mut next = 0;
        for c in comm.iter_mut() {
            if renumber[*c as usize] == u32::MAX {
                renumber[*c as usize] = next;
                next += 1;
            }
            *c = renumber[*c as usize];
        }
        for m in member.iter_mut() {
            *m = comm[*m as usize];
        }
        let k = next as usize;
        let mut own = vec![0.0; k];
        let mut pairs = Vec::new();
        for i in 0..g.len() {
            tick()?;
            own[comm[i] as usize] += g.own[i];
            for e in g.row(i) {
                let j = g.adj[e] as usize;
                if j > i {
                    if comm[i] == comm[j] {
                        own[comm[i] as usize] += g.w[e];
                    } else {
                        pairs.push((comm[i], comm[j], g.w[e]));
                    }
                }
            }
        }
        g = Und::new(k, pairs.into_iter(), own, tick)?;
    }
    Ok(member)
}

/// The undirected graph of the projection, with `weight` on each relationship.
fn undirected(ctx: &Context<'_, '_>, net: &Net, weight: &[f64]) -> Result<Und, ExecError> {
    let n = net.ids.len();
    ctx.budget.charge(net.edges.len() * 72 + n * 56)?;
    let pairs = net
        .edges
        .iter()
        .zip(weight)
        .map(|(e, w)| (e.from as u32, e.to as u32, *w));
    Und::new(n, pairs, Vec::new(), &mut || ctx.budget.tick())
}

pub(super) fn louvain_call(
    ctx: &Context<'_, '_>,
    args: &[Val],
    bind: Bind<'_>,
) -> Result<Vec<Bindings>, ExecError> {
    let map = config(
        "algo.louvain",
        args,
        &[
            "nodeLabels",
            "relationshipTypes",
            "weightAttribute",
            "maxLevels",
            "maxIterations",
        ],
    )?;
    let levels = positive(&map, "maxLevels", 10, 100)?;
    let passes = positive(&map, "maxIterations", 10, 1000)?;
    let weight = text(&map, "weightAttribute")?;
    let (labels, types) = selection(ctx, &map)?;
    let net = load(ctx, "algo.louvain", &map, labels, types)?;
    let w = weights(ctx, &net, weight.as_deref())?;
    let g = undirected(ctx, &net, &w)?;
    let n = net.ids.len();
    ctx.budget.charge(n * 40)?;
    let community = louvain(g, levels, passes, &mut || ctx.budget.tick())?;
    // Rebuilt, not kept from the search, so the number is the one of the answer returned.
    let g = undirected(ctx, &net, &w)?;
    let q = modularity(&g, &community);
    let mut first = vec![usize::MAX; n];
    for (i, c) in community.iter().enumerate() {
        first[*c as usize] = first[*c as usize].min(i);
    }
    net.ids
        .iter()
        .zip(&community)
        .map(|(id, c)| {
            let rep = graph::shown_id(ctx, net.ids[first[*c as usize]]).0 as i64;
            bind(vec![Val::Node(*id), Val::Int(rep), Val::Float(q)])
        })
        .collect()
}
