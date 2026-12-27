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

/// Above this a sum of squares over a big graph would no longer be a finite number.
const MAX_WEIGHT: f64 = 1e100;

/// The weight of every relationship: 1, or the property, from 0 to [`MAX_WEIGHT`].
fn weights(
    ctx: &Context<'_, '_>,
    net: &Net,
    property: Option<&str>,
) -> Result<Vec<f64>, ExecError> {
    ctx.budget.charge(net.edges.len() * 8)?;
    let Some(property) = property else {
        return Ok(vec![1.0; net.edges.len()]);
    };
    net.edges
        .iter()
        .map(|e| {
            ctx.budget.tick()?;
            match rel_weight(ctx, &e.rel, property)? {
                w if w < 0.0 => Err(semantic("weights must be non-negative")),
                w if w > MAX_WEIGHT => Err(semantic("weights must be at most 1e100")),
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

/// Distinct `(from, to)` pairs of the projection, as a compressed list of targets per node.
/// Self loops stay: a node can be its own neighbour. Returns the offsets and the targets.
fn successors(
    ctx: &Context<'_, '_>,
    net: &Net,
    reverse: bool,
) -> Result<(Vec<usize>, Vec<u32>), ExecError> {
    let n = net.ids.len();
    ctx.budget.charge(net.edges.len() * 16 + n * 8)?;
    let mut pairs: Vec<(u32, u32)> = net
        .edges
        .iter()
        .map(|e| {
            let (a, b) = (e.from as u32, e.to as u32);
            if reverse {
                (b, a)
            } else {
                (a, b)
            }
        })
        .collect();
    ctx.budget.check_deadline()?;
    pairs.sort_unstable();
    pairs.dedup();
    let mut off = vec![0usize; n + 1];
    for (a, _) in &pairs {
        off[*a as usize + 1] += 1;
    }
    for i in 0..n {
        off[i + 1] += off[i];
    }
    Ok((off, pairs.into_iter().map(|p| p.1).collect()))
}

pub(super) fn similarity_call(
    ctx: &Context<'_, '_>,
    args: &[Val],
    bind: Bind<'_>,
) -> Result<Vec<Bindings>, ExecError> {
    let map = config(
        "algo.nodeSimilarity",
        args,
        &[
            "nodeLabels",
            "relationshipTypes",
            "topK",
            "similarityCutoff",
            "degreeCutoff",
        ],
    )?;
    let top = positive(&map, "topK", 10, 1_000_000)?;
    let degree_cutoff = positive(&map, "degreeCutoff", 1, NO_LIMIT)?;
    let cutoff = number(&map, "similarityCutoff")?.unwrap_or(0.0);
    if !(0.0..=1.0).contains(&cutoff) {
        return Err(semantic("similarityCutoff must be between 0 and 1"));
    }
    let (labels, types) = selection(ctx, &map)?;
    let net = load(ctx, "algo.nodeSimilarity", &map, labels, types)?;
    let n = net.ids.len();
    let (out_off, out) = successors(ctx, &net, false)?;
    let (in_off, inn) = successors(ctx, &net, true)?;
    // One counter per node, reused for every start node: the memory is linear, never n squared.
    // The two lists grow by doubling, up to every node when all share one neighbour.
    ctx.budget.charge(n * 60 + 1024)?;
    let degree = |v: usize| out_off[v + 1] - out_off[v];
    let (mut shared, mut touched) = (vec![0u32; n], Vec::<u32>::new());
    let mut best: Vec<(f64, u32)> = Vec::new();
    let mut rows = Vec::new();
    for u in 0..n {
        let du = degree(u);
        if du < degree_cutoff {
            continue;
        }
        touched.clear();
        for &w in &out[out_off[u]..out_off[u + 1]] {
            ctx.budget.tick()?;
            for &v in &inn[in_off[w as usize]..in_off[w as usize + 1]] {
                ctx.budget.tick()?;
                if v as usize != u && degree(v as usize) >= degree_cutoff {
                    if shared[v as usize] == 0 {
                        touched.push(v);
                    }
                    shared[v as usize] += 1;
                }
            }
        }
        best.clear();
        for &v in &touched {
            let common = shared[v as usize] as f64;
            shared[v as usize] = 0;
            let similarity = common / ((du + degree(v as usize)) as f64 - common);
            if similarity >= cutoff && similarity > 0.0 {
                best.push((similarity, v));
            }
        }
        best.sort_unstable_by(|a, b| b.0.total_cmp(&a.0).then(a.1.cmp(&b.1)));
        best.truncate(top);
        for &(similarity, v) in &best {
            rows.push(bind(vec![
                Val::Node(net.ids[u]),
                Val::Node(net.ids[v as usize]),
                Val::Float(similarity),
            ])?);
        }
    }
    Ok(rows)
}

pub(super) fn triangles_call(
    ctx: &Context<'_, '_>,
    args: &[Val],
    bind: Bind<'_>,
) -> Result<Vec<Bindings>, ExecError> {
    let map = config(
        "algo.triangleCount",
        args,
        &["nodeLabels", "relationshipTypes"],
    )?;
    let (labels, types) = selection(ctx, &map)?;
    let net = load(ctx, "algo.triangleCount", &map, labels, types)?;
    let n = net.ids.len();
    let ones = weights(ctx, &net, None)?;
    let g = undirected(ctx, &net, &ones)?;
    drop(ones);
    ctx.budget.charge(n * 48 + g.adj.len() * 4)?;
    let degree = |v: usize| g.off[v + 1] - g.off[v];
    // Each triangle is found once, from its lowest node in (degree, id) order, which keeps the
    // work near the number of relationships times the square root of it.
    let before = |a: usize, b: usize| (degree(a), a) < (degree(b), b);
    let (mut start, mut ahead) = (vec![0usize; n + 1], Vec::<u32>::new());
    for v in 0..n {
        ctx.budget.tick()?;
        ahead.extend(g.adj[g.row(v)].iter().filter(|&&w| before(v, w as usize)));
        start[v + 1] = ahead.len();
    }
    let (mut mark, mut found) = (vec![usize::MAX; n], vec![0u64; n]);
    for u in 0..n {
        ctx.budget.tick()?;
        for &v in &ahead[start[u]..start[u + 1]] {
            mark[v as usize] = u;
        }
        for &v in &ahead[start[u]..start[u + 1]] {
            ctx.budget.tick()?;
            for &w in &ahead[start[v as usize]..start[v as usize + 1]] {
                if mark[w as usize] == u {
                    found[u] += 1;
                    found[v as usize] += 1;
                    found[w as usize] += 1;
                }
            }
        }
    }
    net.ids
        .iter()
        .enumerate()
        .map(|(i, id)| {
            let d = degree(i) as f64;
            let coefficient = if d < 2.0 {
                0.0
            } else {
                2.0 * found[i] as f64 / (d * (d - 1.0))
            };
            bind(vec![
                Val::Node(*id),
                Val::Int(found[i] as i64),
                Val::Float(coefficient),
            ])
        })
        .collect()
}

pub(super) fn k_core_call(
    ctx: &Context<'_, '_>,
    args: &[Val],
    bind: Bind<'_>,
) -> Result<Vec<Bindings>, ExecError> {
    let map = config("algo.kCore", args, &["nodeLabels", "relationshipTypes"])?;
    let (labels, types) = selection(ctx, &map)?;
    let net = load(ctx, "algo.kCore", &map, labels, types)?;
    let n = net.ids.len();
    let ones = weights(ctx, &net, None)?;
    let g = undirected(ctx, &net, &ones)?;
    drop(ones);
    ctx.budget.charge(n * 32)?;
    // Batagelj and Zaversnik: nodes sorted by remaining degree in buckets, the lowest one
    // removed first and its neighbours moved one bucket down.
    let mut degree: Vec<usize> = (0..n).map(|v| g.off[v + 1] - g.off[v]).collect();
    let top = degree.iter().copied().max().unwrap_or(0);
    let mut bin = vec![0usize; top + 2];
    for &d in &degree {
        bin[d + 1] += 1;
    }
    for d in 0..=top {
        bin[d + 1] += bin[d];
    }
    let (mut order, mut at) = (vec![0usize; n], vec![0usize; n]);
    let mut fill = bin.clone();
    for v in 0..n {
        at[v] = fill[degree[v]];
        order[at[v]] = v;
        fill[degree[v]] += 1;
    }
    for i in 0..n {
        ctx.budget.tick()?;
        let v = order[i];
        for e in g.row(v) {
            let w = g.adj[e] as usize;
            if degree[w] > degree[v] {
                let first = bin[degree[w]];
                let (x, y) = (order[first], w);
                order.swap(first, at[w]);
                (at[x], at[y]) = (at[y], at[x]);
                bin[degree[w]] += 1;
                degree[w] -= 1;
            }
        }
    }
    net.ids
        .iter()
        .zip(degree)
        .map(|(id, core)| bind(vec![Val::Node(*id), Val::Int(core as i64)]))
        .collect()
}

pub(super) fn closeness_call(
    ctx: &Context<'_, '_>,
    args: &[Val],
    bind: Bind<'_>,
) -> Result<Vec<Bindings>, ExecError> {
    let map = config(
        "algo.closeness",
        args,
        &["nodeLabels", "relationshipTypes", "wassermanFaust"],
    )?;
    let faust = match map.get("wassermanFaust") {
        None | Some(Val::Null) => false,
        Some(Val::Bool(b)) => *b,
        Some(_) => return Err(semantic("wassermanFaust must be a boolean")),
    };
    let (labels, types) = selection(ctx, &map)?;
    let net = load(ctx, "algo.closeness", &map, labels, types)?;
    let n = net.ids.len();
    // Exact: one search per node, as for the harmonic centrality.
    if n.saturating_mul(n + net.edges.len()) > 400_000_000 {
        return Err(semantic(format!(
            "algo.closeness: {n} nodes is too many for the exact computation; restrict it with nodeLabels/relationshipTypes"
        )));
    }
    ctx.budget.charge(n * 24)?;
    let (mut dist, mut queue) = (vec![-1i64; n], Vec::new());
    let mut rows = Vec::with_capacity(n);
    for u in 0..n {
        distances(ctx, &net, u, &mut queue, &mut dist)?;
        let (reached, sum) = dist
            .iter()
            .filter(|d| **d > 0)
            .fold((0usize, 0i64), |(r, s), d| (r + 1, s + d));
        let r = reached as f64;
        let score = match (reached, faust) {
            (0, _) => 0.0,
            (_, false) => r / sum as f64,
            (_, true) => r * r / ((n - 1) as f64 * sum as f64),
        };
        rows.push(bind(vec![
            Val::Node(net.ids[u]),
            Val::Float(score),
            Val::Int(reached as i64),
        ])?);
    }
    Ok(rows)
}

/// SplitMix64: a fixed, portable hash, so a seed gives the same numbers on every machine.
fn mix(mut z: u64) -> u64 {
    z = z.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

fn unit(row: &mut [f64]) -> bool {
    let norm = row.iter().map(|x| x * x).sum::<f64>().sqrt();
    if norm > 0.0 {
        row.iter_mut().for_each(|x| *x /= norm);
    }
    norm > 0.0
}

pub(super) fn fast_rp_call(
    ctx: &Context<'_, '_>,
    args: &[Val],
    bind: Bind<'_>,
) -> Result<Vec<Bindings>, ExecError> {
    let map = config(
        "algo.fastRP",
        args,
        &[
            "nodeLabels",
            "relationshipTypes",
            "embeddingDimension",
            "iterationWeights",
            "normalizationStrength",
            "randomSeed",
        ],
    )?;
    let dim = positive(&map, "embeddingDimension", 128, 4096)?;
    let weight = match map.get("iterationWeights") {
        None | Some(Val::Null) => vec![0.0, 1.0, 1.0],
        Some(Val::List(items)) if (1..=10).contains(&items.len()) => items
            .iter()
            .map(|v| match v {
                Val::Int(n) if *n >= 0 => Ok(*n as f64),
                Val::Float(f) if f.is_finite() && *f >= 0.0 => Ok(*f),
                _ => Err(semantic("iterationWeights must be non-negative numbers")),
            })
            .collect::<Result<Vec<_>, _>>()?,
        Some(_) => {
            return Err(semantic(
                "iterationWeights must be a list of 1 to 10 non-negative numbers",
            ))
        }
    };
    let strength = number(&map, "normalizationStrength")?.unwrap_or(0.0);
    let seed = match map.get("randomSeed") {
        None | Some(Val::Null) => 42,
        Some(Val::Int(n)) => *n as u64,
        Some(_) => return Err(semantic("randomSeed must be an integer")),
    };
    let (labels, types) = selection(ctx, &map)?;
    let net = load(ctx, "algo.fastRP", &map, labels, types)?;
    let n = net.ids.len();
    let ones = weights(ctx, &net, None)?;
    let g = undirected(ctx, &net, &ones)?;
    drop(ones);
    // Three n x dim tables of floats, and the lists the rows are made of.
    let cells = n.saturating_mul(dim);
    ctx.budget
        .charge(cells.saturating_mul(24 + size_of::<Val>()))?;
    // A very sparse random projection: +-sqrt(3) with probability 1/6 each, else 0. The start
    // of a node is drawn from its place among the visible nodes and the seed, so what a reader
    // cannot see changes neither the numbers nor leaves a gap in them.
    let mut now = vec![0.0f64; cells];
    for v in 0..n {
        ctx.budget.tick()?;
        let scale = match g.row(v).len() {
            0 => 1.0,
            d => (d as f64).powf(strength),
        };
        for j in 0..dim {
            let h = mix(seed ^ mix((v as u64) << 20 ^ j as u64 ^ 0x5851_F42D_4C95_7F2D));
            now[v * dim + j] = match h % 6 {
                0 => 3f64.sqrt() * scale,
                1 => -(3f64.sqrt()) * scale,
                _ => 0.0,
            };
        }
    }
    let (mut next, mut sum) = (vec![0.0f64; cells], vec![0.0f64; cells]);
    for w in weight {
        next.fill(0.0);
        for v in 0..n {
            ctx.budget.tick()?;
            let row = g.row(v);
            let k = row.len() as f64;
            for e in row {
                ctx.budget.tick()?;
                let u = g.adj[e] as usize;
                for j in 0..dim {
                    next[v * dim + j] += now[u * dim + j] / k;
                }
            }
            if w > 0.0 {
                let mut copy = next[v * dim..(v + 1) * dim].to_vec();
                unit(&mut copy);
                for j in 0..dim {
                    sum[v * dim + j] += w * copy[j];
                }
            }
        }
        std::mem::swap(&mut now, &mut next);
    }
    net.ids
        .iter()
        .enumerate()
        .map(|(v, id)| {
            let row = &mut sum[v * dim..(v + 1) * dim];
            unit(row);
            // As the vector index keeps it: single precision.
            let list = row.iter().map(|x| Val::Float(*x as f32 as f64)).collect();
            bind(vec![Val::Node(*id), Val::List(list)])
        })
        .collect()
}

pub(super) fn eigenvector_call(
    ctx: &Context<'_, '_>,
    args: &[Val],
    bind: Bind<'_>,
) -> Result<Vec<Bindings>, ExecError> {
    let map = config(
        "algo.eigenvectorCentrality",
        args,
        &[
            "nodeLabels",
            "relationshipTypes",
            "weightAttribute",
            "maxIterations",
            "tolerance",
        ],
    )?;
    let rounds = positive(&map, "maxIterations", 100, 10_000)?;
    let tolerance = number(&map, "tolerance")?.unwrap_or(1e-7);
    if tolerance < 0.0 {
        return Err(semantic("tolerance must not be negative"));
    }
    let weight = text(&map, "weightAttribute")?;
    let (labels, types) = selection(ctx, &map)?;
    let net = load(ctx, "algo.eigenvectorCentrality", &map, labels, types)?;
    let w = weights(ctx, &net, weight.as_deref())?;
    let n = net.ids.len();
    ctx.budget.charge(n * 16)?;
    if n == 0 {
        return Ok(vec![]);
    }
    // Power iteration on A + I, so a graph that only alternates (a pair of nodes, a bipartite
    // graph) still settles; the shift leaves the eigenvectors as they are.
    let mut x = vec![1.0 / (n as f64).sqrt(); n];
    let mut y = x.clone();
    for _ in 0..rounds {
        ctx.budget.tick()?;
        y.copy_from_slice(&x);
        for (e, w) in net.edges.iter().zip(&w) {
            ctx.budget.tick()?;
            y[e.to] += w * x[e.from];
        }
        let norm = y.iter().map(|v| v * v).sum::<f64>().sqrt();
        y.iter_mut().for_each(|v| *v /= norm);
        let change = x
            .iter()
            .zip(&y)
            .map(|(a, b)| (a - b).abs())
            .fold(0.0, f64::max);
        std::mem::swap(&mut x, &mut y);
        if change <= tolerance {
            break;
        }
    }
    net.ids
        .iter()
        .zip(x)
        .map(|(id, s)| bind(vec![Val::Node(*id), Val::Float(s)]))
        .collect()
}
