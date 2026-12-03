//! The table combinations one `MATCH` clause can bind: a vertex table per node pattern and an
//! (edge table, orientation) per relationship pattern, consistent with every explicit label and
//! type, every label a variable already has, and every edge's endpoint labels. One combination
//! is a plain join; several are translated as a `UNION ALL` of one select per combination.

use std::collections::BTreeMap;

use brainwire_cypher::ast::{Direction, NodePat, Pattern, RelPat};

use crate::mapping::{EdgeTable, Endpoint, VertexTable, VirtualMapping};
use crate::translate::TranslateError;

type Res<T> = Result<T, TranslateError>;

pub(crate) const MAX_COMBINATIONS: usize = 64;
/// Table references summed over the selects of every union in one query. DuckDB keeps about
/// 1 MiB per scan and hash join of such a plan however small the tables are (measured
/// 2026-12-03 with DuckDB 1.5.5 and 2 threads on the per-type test fixture: 125 references
/// needed at most 155 MiB, 448 needed 322 MiB), so 150 keeps the worst accepted union well
/// inside the default 256 MiB `virtual_duckdb_memory_mib`.
pub(crate) const MAX_UNION_TABLE_REFS: usize = 150;
pub(crate) const TOO_MANY: TranslateError = TranslateError::Unsupported {
    construct: "ambiguous pattern (too many table combinations)",
};
/// Search steps before giving up: a bound on work for patterns whose partial paths die late.
const MAX_STEPS: usize = 1 << 16;

#[derive(Clone, Copy, Debug)]
pub(crate) struct Hop<'a> {
    pub edge: &'a EdgeTable,
    /// `Out` walks source to target, `In` target to source.
    pub dir: Direction,
    /// An undirected hop over a self-typed edge reads both orientations in one table reference
    /// (a self-loop once).
    pub both: bool,
}

impl<'a> Hop<'a> {
    pub fn near(&self) -> &'a Endpoint {
        if self.dir == Direction::Out {
            &self.edge.source
        } else {
            &self.edge.target
        }
    }
    pub fn far(&self) -> &'a Endpoint {
        if self.dir == Direction::Out {
            &self.edge.target
        } else {
            &self.edge.source
        }
    }
}

/// Per pattern: the vertex table of each node pattern and the hop of each relationship pattern.
#[derive(Clone, Debug)]
pub(crate) struct Combo<'a> {
    pub nodes: Vec<Vec<&'a VertexTable>>,
    pub hops: Vec<Vec<Hop<'a>>>,
}

fn hop_candidates<'a>(m: &'a VirtualMapping, rel: &RelPat) -> Res<Vec<Hop<'a>>> {
    if rel.length.is_some() {
        return Err(TranslateError::Unsupported {
            construct: "variable-length relationship",
        });
    }
    // Like a stored graph, a type the mapping does not declare matches nothing.
    let edges = m
        .edges
        .iter()
        .filter(|e| rel.types.is_empty() || rel.types.contains(&e.rel_type));
    let mut out = vec![];
    for edge in edges {
        let hop = |dir, both| Hop { edge, dir, both };
        match rel.direction {
            Direction::Both if edge.source.label == edge.target.label => {
                out.push(hop(Direction::Out, true))
            }
            Direction::Both => out.extend([hop(Direction::Out, false), hop(Direction::In, false)]),
            d => out.push(hop(d, false)),
        }
    }
    Ok(out)
}

/// The tables a node pattern can be: its explicit label (none when the mapping does not declare
/// it, as a stored graph matches nothing), the labels its variable already has (`bound`), or
/// every label.
fn node_candidates<'a>(
    m: &'a VirtualMapping,
    np: &NodePat,
    bound: &BTreeMap<String, Vec<&'a VertexTable>>,
) -> Res<Vec<&'a VertexTable>> {
    if np.labels.len() > 1 {
        return Err(TranslateError::Unsupported {
            construct: "multiple labels",
        });
    }
    let from_var = np.var.as_ref().and_then(|n| bound.get(n));
    Ok(m.nodes
        .iter()
        .filter(|v| np.labels.first().is_none_or(|l| *l == v.label))
        .filter(|v| from_var.is_none_or(|b| b.iter().any(|x| x.label == v.label)))
        .collect())
}

struct Search<'a, 'p> {
    patterns: &'p [Pattern],
    nodes: Vec<Vec<Vec<&'a VertexTable>>>,
    hops: Vec<Vec<Vec<Hop<'a>>>>,
    out: Vec<Combo<'a>>,
    steps: usize,
}

impl<'a, 'p> Search<'a, 'p> {
    /// Extends `cur` at pattern `p`, node position `i`, with table `v`.
    fn walk(
        &mut self,
        p: usize,
        i: usize,
        v: &'a VertexTable,
        cur: &mut Combo<'a>,
        assign: &mut BTreeMap<&'p str, &'a VertexTable>,
    ) -> Res<()> {
        self.steps += 1;
        if self.steps > MAX_STEPS {
            return Err(TOO_MANY);
        }
        let patterns: &'p [Pattern] = self.patterns;
        let pat = &patterns[p];
        let np = if i == 0 {
            &pat.start
        } else {
            &pat.hops[i - 1].1
        };
        // A variable repeated inside the clause binds one table.
        let var = np.var.as_deref();
        let fresh = match var.and_then(|n| assign.get(n)) {
            Some(t) if t.label != v.label => return Ok(()),
            Some(_) => false,
            None => true,
        };
        if let (Some(n), true) = (var, fresh) {
            assign.insert(n, v);
        }
        cur.nodes[p].push(v);
        if i < pat.hops.len() {
            for h in self.hops[p][i].clone() {
                if h.near().label != v.label {
                    continue;
                }
                let Some(next) = self.nodes[p][i + 1]
                    .iter()
                    .copied()
                    .find(|t| t.label == h.far().label)
                else {
                    continue;
                };
                cur.hops[p].push(h);
                self.walk(p, i + 1, next, cur, assign)?;
                cur.hops[p].pop();
            }
        } else if p + 1 < self.patterns.len() {
            for v in self.nodes[p + 1][0].clone() {
                self.walk(p + 1, 0, v, cur, assign)?;
            }
        } else {
            if self.out.len() == MAX_COMBINATIONS {
                return Err(TOO_MANY);
            }
            self.out.push(cur.clone());
        }
        cur.nodes[p].pop();
        if let (Some(n), true) = (var, fresh) {
            assign.remove(n);
        }
        Ok(())
    }
}

/// Every consistent combination, in mapping order; more than `MAX_COMBINATIONS` is refused.
/// `bound` holds the tables a variable bound by an earlier clause can be.
pub(crate) fn combinations<'a>(
    m: &'a VirtualMapping,
    patterns: &[Pattern],
    bound: &BTreeMap<String, Vec<&'a VertexTable>>,
) -> Res<Vec<Combo<'a>>> {
    let mut nodes = vec![];
    let mut hops = vec![];
    for p in patterns {
        if p.path.is_some() {
            return Err(TranslateError::Unsupported {
                construct: "path variable",
            });
        }
        let mut n = vec![node_candidates(m, &p.start, bound)?];
        let mut h = vec![];
        for (rel, np) in &p.hops {
            h.push(hop_candidates(m, rel)?);
            n.push(node_candidates(m, np, bound)?);
        }
        // Backwards, keep only the tables from which the rest of the pattern can be walked.
        for i in (0..h.len()).rev() {
            let (left, right) = n.split_at_mut(i + 1);
            let (here, next) = (&mut left[i], &right[0]);
            here.retain(|v| {
                h[i].iter().any(|hop| {
                    hop.near().label == v.label && next.iter().any(|t| t.label == hop.far().label)
                })
            });
        }
        nodes.push(n);
        hops.push(h);
    }
    let mut s = Search {
        patterns,
        nodes,
        hops,
        out: vec![],
        steps: 0,
    };
    let mut cur = Combo {
        nodes: vec![vec![]; patterns.len()],
        hops: vec![vec![]; patterns.len()],
    };
    if let Some(first) = s.nodes.first().map(|n| n[0].clone()) {
        for v in first {
            s.walk(0, 0, v, &mut cur, &mut BTreeMap::new())?;
        }
    }
    Ok(s.out)
}
