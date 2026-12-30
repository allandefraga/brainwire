//! Which pattern of a `MATCH` comes next, and the node it starts at.
//!
//! What a node is looked up by decides first: a value named by its key, one already bound, an
//! index, a scan. That is all a restricted reader's plan may depend on, so it is all it gets.
//! For any other reader the counts the store keeps (nodes per label, relationships per type)
//! say how far apart two starts are, and another one is taken only when it is clearly cheaper.
use super::plan::{free_vars, Access, Planner, Scope};
use super::*;
use brainwire_store::counts::Counts;

/// How many times cheaper another start must look: the guesses below are rough.
const CLEARLY: f64 = 1.5;
/// Below this a query that starts with the pattern is quick from anywhere, and is left alone: its
/// rows then keep their order while a small graph changes. The tests here choose for any size.
const WORTH: f64 = if cfg!(test) { 0.0 } else { 10_000.0 };
/// Reading the next node of a scan, where following a relationship is 1.
const SCANNED: f64 = 0.3;
/// Nodes that share one indexed value.
const NAMED: f64 = 10.0;
/// The hops an unbounded length is taken for, past its least.
const FAR: u32 = 4;

/// What is known of one node of a pattern before it is matched.
struct Guess {
    /// `None`: any label.
    labels: Option<Vec<TypeId>>,
    /// Nodes of those labels.
    count: f64,
    /// The share of them that passes the conditions on the node alone.
    keep: f64,
    access: Access,
}

/// What a pattern costs from one start, and the rows it makes, for each row before it.
#[derive(Clone, Copy)]
struct Cost {
    work: f64,
    rows: f64,
}

pub(super) struct Known<'k> {
    pub before: &'k Scope,
    pub bound: &'k BTreeSet<String>,
    pub conjuncts: &'k [Expr],
}

impl Planner<'_, '_, '_> {
    /// The place in `left` of the pattern to match next.
    pub(super) fn next_pattern(&self, left: &[&Pattern], known: &Known<'_>) -> usize {
        // A virtual graph joins its patterns in the source, and `shortestPath` finds its ends.
        if left.len() == 1 || self.as_written() || left.iter().any(|p| p.shortest.is_some()) {
            return 0;
        }
        #[cfg(test)]
        if let Some(chosen) = tests::chosen(left.len(), || 0) {
            return chosen;
        }
        // A node named by a value makes a row or few, and gives other patterns an end.
        let rank = |pattern: &&Pattern| {
            let nodes = nodes(pattern);
            let least = nodes.iter().map(|node| self.look_up(node, known).score());
            match least.min().unwrap_or(u8::MAX) {
                score if nodes.len() == 1 && score <= 3 => 0,
                score => score + 1,
            }
        };
        let ranks: Vec<u8> = left.iter().map(rank).collect();
        let first = (0..left.len()).min_by_key(|at| ranks[*at]).unwrap_or(0);
        // The only one that starts at a bound node or a key, or a node on its own.
        let others = ranks.iter().filter(|rank| **rank <= 2).count() > 1;
        if ranks[first] == 0 || ranks[first] <= 2 && !others {
            return first;
        }
        let Some(counts) = self.counts() else {
            return first;
        };
        let cost = |pattern: &Pattern| {
            let guesses = self.guesses(pattern, known, counts);
            let costs = (0..guesses.len()).map(|at| self.cost(pattern, &guesses, at, counts));
            costs
                .map(|cost| cost.work + cost.rows)
                .fold(f64::MAX, f64::min)
        };
        let costs: Vec<f64> = left.iter().map(|pattern| cost(pattern)).collect();
        cheapest(first, &costs, known)
    }

    /// The node of `pattern` to start at, and how to find it.
    pub(super) fn anchor(&self, pattern: &Pattern, known: &Known<'_>) -> (usize, Access) {
        let nodes = nodes(pattern);
        let mut all: Vec<Access> = nodes.iter().map(|n| self.look_up(n, known)).collect();
        let scores: Vec<u8> = all.iter().map(Access::score).collect();
        let first = (0..all.len())
            .min_by_key(|at| scores[*at])
            .expect("a pattern has a node");
        #[cfg(test)]
        if let Some(chosen) = tests::chosen(all.len(), || first) {
            return (chosen, all.swap_remove(chosen));
        }
        let others = |most: u8| (0..all.len()).any(|at| at != first && scores[at] <= most);
        let settled = match (&all[first], scores[first]) {
            (Access::Empty, _) => true,
            // Both ends of one hop are known: it is looked up.
            (_, 0) => !others(4) || all.len() == 2 && others(1),
            (_, 1 | 2) => true,
            _ => all.len() == 1,
        };
        let best = match (!settled).then(|| self.counts()).flatten() {
            None => first,
            Some(counts) => {
                let guesses = self.guesses(pattern, known, counts);
                let cost = |at| self.cost(pattern, &guesses, at, counts).work;
                cheapest(first, &(0..all.len()).map(cost).collect::<Vec<_>>(), known)
            }
        };
        (best, all.swap_remove(best))
    }

    /// A virtual graph is planned for its source, which answers a clause as a whole.
    pub(super) fn as_written(&self) -> bool {
        self.ctx.hybrid.is_some() || self.ctx.catalog.virtual_source.is_some()
    }

    fn look_up(&self, node: &NodePat, known: &Known<'_>) -> Access {
        self.access(node, known.bound, known.before, known.conjuncts)
    }

    /// Exact counts of the snapshot, read once for a statement and only when a choice needs
    /// them. A restricted reader's plan must not tell what is hidden: there are none for it.
    fn counts(&self) -> Option<&Counts> {
        if self.as_written() || self.ctx.visibility.is_some() {
            return None;
        }
        let read = || self.ctx.txn.counts().ok().flatten();
        self.counted.get_or_init(read).as_ref()
    }

    fn guesses(&self, pattern: &Pattern, known: &Known<'_>, counts: &Counts) -> Vec<Guess> {
        let guess = |node: &&NodePat| {
            let id = |label: &String| self.ctx.catalog.node_type(label).map(|ty| ty.id);
            let named = |labels: &[String]| Some(labels.iter().filter_map(id).collect::<Vec<_>>());
            let mut labels = (!node.labels.is_empty())
                .then(|| named(&node.labels))
                .flatten();
            let mut keep = 0.1f64.powi(node.props.len() as i32);
            for test in known.conjuncts.iter().filter(|_| node.var.is_some()) {
                let var = node.var.as_ref().expect("filtered above");
                if let Some(among) = any_label(test, var) {
                    labels = labels.or_else(|| named(&among));
                    continue;
                }
                let mut read = BTreeSet::new();
                free_vars(test, &mut read);
                if read.remove(var) && read.iter().all(|name| known.before.contains_key(name)) {
                    keep *= share(test);
                }
            }
            let count = match &labels {
                Some(labels) => sum(labels, counts),
                None => counts.total_nodes() as f64,
            };
            Guess {
                labels,
                count,
                keep,
                access: self.look_up(node, known),
            }
        };
        nodes(pattern).iter().map(guess).collect()
    }

    /// The hops run right from `anchor` to the end and then left, as the steps do.
    fn cost(&self, pattern: &Pattern, guesses: &[Guess], anchor: usize, counts: &Counts) -> Cost {
        let start = &guesses[anchor];
        let (work, rows) = match &start.access {
            Access::Empty => {
                return Cost {
                    work: 0.0,
                    rows: 0.0,
                }
            }
            Access::Bound | Access::EntityEq(_) | Access::NodeId(_) => (1.0, 1.0),
            Access::EntityIn(_) | Access::IndexEq(..) | Access::IndexIn(..) => {
                let named = start.count.min(NAMED);
                (named, named)
            }
            Access::Scan => (start.count * SCANNED, start.count * start.keep),
            // A range of ids or of an index; its bounds are among the conditions.
            _ => (start.count * 0.3, start.count * start.keep.min(0.3)),
        };
        let mut cost = Cost { work, rows };
        for hop in anchor..pattern.hops.len() {
            self.hop(
                &mut cost,
                &pattern.hops[hop].0,
                false,
                [&guesses[hop], &guesses[hop + 1]],
                counts,
            );
        }
        for hop in (0..anchor).rev() {
            self.hop(
                &mut cost,
                &pattern.hops[hop].0,
                true,
                [&guesses[hop + 1], &guesses[hop]],
                counts,
            );
        }
        cost
    }

    fn hop(
        &self,
        cost: &mut Cost,
        rel: &RelPat,
        reversed: bool,
        [from, to]: [&Guess; 2],
        counts: &Counts,
    ) {
        // Relationships of one node, those of them that end on a node of the right label, and
        // how many nodes such an end is one of.
        let (mut degree, mut ending, mut ends) = (0.0, 0.0, 0.0);
        for ty in &self.ctx.catalog.edge_types {
            let edges = counts.edges.get(&ty.id).copied().unwrap_or(0) as f64;
            if edges == 0.0 || !rel.types.is_empty() && !rel.types.contains(&ty.name) {
                continue;
            }
            let side = |second: bool| -> Vec<TypeId> {
                let one =
                    |&(source, target): &(TypeId, TypeId)| if second { target } else { source };
                let set: BTreeSet<TypeId> = ty.signatures.iter().map(one).collect();
                set.into_iter().collect()
            };
            let among = |types: &[TypeId], guess: &Guess| match &guess.labels {
                Some(labels) => types
                    .iter()
                    .filter(|t| labels.contains(t))
                    .copied()
                    .collect(),
                None => types.to_vec(),
            };
            for out in [true, false] {
                let skipped = match rel.direction {
                    Direction::Both => false,
                    Direction::Out => out == reversed,
                    Direction::In => out != reversed,
                };
                let (near, far) = (side(!out), side(out));
                if skipped || among(&near, from).is_empty() {
                    continue;
                }
                let each = edges / sum(&near, counts).max(1.0);
                let right = sum(&among(&far, to), counts);
                degree += each;
                ending += each * right / sum(&far, counts).max(1.0);
                ends += right;
            }
        }
        let known = matches!(to.access, Access::Bound | Access::EntityEq(_));
        let one = |ending: f64| (ending / ends.max(1.0)).min(1.0);
        let Some((min, max)) = rel.length else {
            if known {
                cost.work += cost.rows;
                cost.rows *= one(ending);
                return;
            }
            let read = if to.keep < 1.0 { 2.0 } else { 1.0 };
            cost.work += cost.rows * degree * read;
            cost.rows *= ending * to.keep;
            return;
        };
        let (mut reached, mut found) = (0.0, 0.0);
        let mut level = 1.0;
        for depth in 0..=max.unwrap_or(u32::MAX).min(min.saturating_add(FAR)) {
            if depth > 0 {
                level = (level * degree).min(counts.total_nodes() as f64);
                reached += level;
            }
            if depth >= min {
                found += level;
            }
            if depth > 64 {
                break;
            }
        }
        cost.work += cost.rows * reached;
        let right = if degree > 0.0 { ending / degree } else { 1.0 };
        cost.rows *= found * right * if known { one(1.0) } else { to.keep };
    }
}

fn nodes(pattern: &Pattern) -> Vec<&NodePat> {
    let ends = pattern.hops.iter().map(|(_, node)| node);
    std::iter::once(&pattern.start).chain(ends).collect()
}

/// `first`, unless another of `costs` is clearly lower.
fn cheapest(first: usize, costs: &[f64], known: &Known<'_>) -> usize {
    // With rows before it, the costs are those of each row.
    if known.bound.is_empty() && costs[first] < WORTH {
        return first;
    }
    let least = (0..costs.len()).min_by(|a, b| costs[*a].total_cmp(&costs[*b]));
    let least = least.unwrap_or(first);
    if costs[least] * CLEARLY < costs[first] {
        least
    } else {
        first
    }
}

fn sum(labels: &[TypeId], counts: &Counts) -> f64 {
    let count = |label| counts.nodes.get(label).copied().unwrap_or(0);
    labels.iter().map(count).sum::<u64>() as f64
}

/// The labels of `var:A OR var:B`, the only thing `test` asks.
pub(super) fn any_label(test: &Expr, var: &str) -> Option<Vec<String>> {
    match test {
        Expr::Or(a, b) => {
            let mut labels = any_label(a, var)?;
            labels.extend(any_label(b, var)?);
            Some(labels)
        }
        Expr::HasLabels(of, labels) => match (of.as_ref(), labels.as_slice()) {
            (Expr::Var(name), [label]) if name == var => Some(vec![label.clone()]),
            _ => None,
        },
        _ => None,
    }
}

/// How much of what `test` is asked of passes, by its form.
fn share(test: &Expr) -> f64 {
    match test {
        Expr::Cmp(_, CmpOp::Eq, _) => 0.1,
        Expr::Cmp(_, CmpOp::Ne, _) | Expr::IsNull(_, true) => 0.9,
        Expr::Cmp(..) | Expr::Chain(..) | Expr::Text(..) | Expr::In(..) => 0.3,
        _ => 0.5,
    }
}

#[cfg(test)]
pub(super) mod tests;
