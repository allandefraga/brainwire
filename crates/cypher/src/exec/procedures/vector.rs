//! Vector search: `db.index.vector.queryNodes` (Neo4j) and `db.idx.vector.queryNodes`
//! (FalkorDB), and the options of `CREATE VECTOR INDEX`.
//!
//! Workers scan the one-byte codes of the index and keep the best candidates, judging the
//! ACL before a candidate takes a place, so a hidden node never uses up `k`. The candidates
//! are then scored exactly from the stored property.
//! See docs/design/2026-12-23-vector-index.md.
use super::*;
use brainwire_core::schema::{NodeType, VectorIndex};
use brainwire_core::vector::{code_bytes, coordinate, Probe, Similarity, MAX_DIMENSIONS};
use brainwire_store::graph::{decode_node_field_with_control, node_seq_bound};
use brainwire_store::txn::Cf;
use brainwire_store::vector::{indexed_vector, key, key_node, population_percent};
use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering::Relaxed};
use val::Val;

pub(super) const NEO4J: &str = "db.index.vector.queryNodes";
pub(super) const FALKORDB: &str = "db.idx.vector.queryNodes";
const MAX_K: usize = 10_000;
/// Candidates scored exactly for `k` results: four times as many, and `k + 100` at least.
// ponytail: a fixed oversampling. Data with more than that many near-equal neighbours loses
// recall among them; a second scan with more candidates is the upgrade.
const OVERSAMPLE: usize = 4;
const EXTRA: usize = 100;
/// Node ids of one unit of work. A cached unit stays under the length at which a storage scan
/// stops filling the block cache.
const CACHED_CHUNK: u64 = 4_000;
const CHUNK: u64 = 16_000;

/// A candidate; the greatest is the worst: the lowest rank, then the highest node id.
#[derive(Clone, Copy)]
pub(super) struct Hit {
    rank: f64,
    pub node: NodeId,
}

impl Hit {
    /// Neo4j's score: 1 for the same vector, near 0 for the farthest.
    pub fn similarity(&self, index: &VectorIndex) -> f64 {
        let distance = -self.rank;
        match index.similarity {
            Similarity::Cosine => 1.0 - distance / 2.0,
            Similarity::Euclidean => 1.0 / (1.0 + distance),
        }
    }
}

impl Ord for Hit {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .rank
            .total_cmp(&self.rank)
            .then(self.node.cmp(&other.node))
    }
}

impl PartialOrd for Hit {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Hit {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for Hit {}

/// The `size` best hits of several lists, best first.
fn best(lists: Vec<Vec<Hit>>, size: usize) -> Vec<Hit> {
    let mut hits: Vec<Hit> = lists.into_iter().flatten().collect();
    hits.sort_unstable();
    hits.truncate(size);
    hits
}

pub(super) fn run(
    name: &str,
    values: &[Val],
    ctx: &Context<'_, '_>,
    bind: &dyn Fn(Vec<Binding>) -> Result<Bindings, ExecError>,
) -> Result<Vec<Bindings>, ExecError> {
    let (label, index, k, vector) = match (name, values) {
        (NEO4J, [Val::Str(index), k, vector]) => {
            let found = ctx.catalog.node_types.iter().find_map(|ty| {
                let found = ty.vector.iter().find(|i| i.name == *index)?;
                Some((ty, found))
            });
            let (ty, found) =
                found.ok_or_else(|| semantic(format!("no vector index named {index}")))?;
            (ty, found, k, vector)
        }
        (FALKORDB, [Val::Str(label), Val::Str(property), k, vector]) => {
            let ty = ctx
                .catalog
                .node_type(label)
                .ok_or_else(|| semantic(format!("unknown label {label}")))?;
            let found = ty.vector.iter().find(|i| i.property == *property);
            let found = found.ok_or_else(|| {
                semantic(format!(
                    "no vector index on {label}.{property}; create one with CREATE VECTOR INDEX FOR (n:{label}) ON (n.{property}) OPTIONS {{dimension: 768, similarityFunction: 'cosine'}}"
                ))
            })?;
            (ty, found, k, vector)
        }
        (NEO4J, _) => {
            return Err(semantic(format!(
                "{name} takes an index name, a number of results and a vector"
            )))
        }
        _ => {
            return Err(semantic(format!(
                "{name} takes a label, a property, a number of results and a vector"
            )))
        }
    };
    let k = match k {
        Val::Int(k) if (1..=MAX_K as i64).contains(k) => *k as usize,
        _ => {
            return Err(semantic(format!(
                "the number of results must be an integer from 1 to {MAX_K}"
            )))
        }
    };
    search(ctx, label, index, vector, k)?
        .into_iter()
        .map(|hit| {
            let distance = -hit.rank;
            let score = match (name, index.similarity) {
                (FALKORDB, Similarity::Cosine) => distance,
                (FALKORDB, Similarity::Euclidean) => distance.sqrt(),
                _ => hit.similarity(index),
            };
            bind(vec![Binding::Node(hit.node), value(Value::Float(score))])
        })
        .collect()
}

/// The `k` nodes of a ready index nearest to `vector`, as [`nearest`] ranks them.
pub(super) fn search(
    ctx: &Context<'_, '_>,
    ty: &NodeType,
    index: &VectorIndex,
    vector: &Val,
    k: usize,
) -> Result<Vec<Hit>, ExecError> {
    ctx.budget.charge(8 * index.dimensions)?;
    let query = query_vector(index, vector)?;
    if index.populating {
        let percent = population_percent(ctx.txn, ty.id, index)?;
        return Err(populating(ctx, &index.name, percent));
    }
    nearest(ctx, ty.id, index, ty.column(&index.property), &query, k)
}

/// The `k` nearest visible nodes, best first, ranked by minus the exact distance.
fn nearest(
    ctx: &Context<'_, '_>,
    ty: TypeId,
    index: &VectorIndex,
    column: Option<u16>,
    query: &[f32],
    k: usize,
) -> Result<Vec<Hit>, ExecError> {
    if let Some(policy) = ctx.visibility {
        policy.validate().map_err(GraphError::from)?;
    }
    let size = (k * OVERSAMPLE).max(k + EXTRA);
    let probe = Probe::new(index.similarity, query);
    let (first, last) = NodeId::type_range(0, ty).map_err(GraphError::from)?;
    let nodes = node_seq_bound(ctx.txn, ty)?;
    // An index much smaller than the block cache is served from it; a large one passes by.
    let bytes = nodes.saturating_mul(code_bytes(index.dimensions) as u64);
    let cached = bytes <= ctx.txn.database().block_cache_stats().capacity_bytes as u64 / 4;
    let chunk = if cached { CACHED_CHUNK } else { CHUNK };
    // Nodes this transaction created may lie past the counter: the last chunk has no end.
    let chunks = (nodes / chunk + 1) as usize;
    let next = AtomicUsize::new(0);
    // The worst rank of a worker with a full heap: nothing below it can be among the best.
    let floor = AtomicU32::new(f32::NEG_INFINITY.to_bits());
    // How many threads share the scan depends on every node of the label, seen or not, so the
    // heaps of as many as there can be are paid for: the limit must not tell.
    ctx.budget
        .charge(workers(usize::MAX) * size * size_of::<Hit>())?;
    let scan = |_: usize, ctx: &Context<'_, '_>| -> Result<Vec<Hit>, ExecError> {
        let mut heap: BinaryHeap<Hit> = BinaryHeap::with_capacity(size + 1);
        let mut judge = fulltext::judge(ctx)?;
        loop {
            let at = next.fetch_add(1, Relaxed);
            if at >= chunks {
                return Ok(heap.into_vec());
            }
            let lo = key(index.id, NodeId(first.0 + at as u64 * chunk));
            let hi = match at + 1 == chunks {
                true => key(index.id, NodeId(last.0 + 1)),
                false => key(index.id, NodeId(first.0 + (at as u64 + 1) * chunk)),
            };
            let mut visit = |key: &[u8], entry: &[u8]| -> Result<(), ExecError> {
                ctx.budget.tick()?;
                let rank = probe
                    .estimate(entry)
                    .ok_or_else(|| StoreError::Corrupt("vector index entry".into()))?;
                let full = heap.len() == size;
                if rank < f32::from_bits(floor.load(Relaxed)) {
                    return Ok(());
                }
                let hit = Hit {
                    rank: f64::from(rank),
                    node: key_node(key)?,
                };
                if full && heap.peek().is_some_and(|worst| hit >= *worst) {
                    return Ok(());
                }
                let visible = fulltext::visible(&mut judge, ctx, hit.node)?;
                if !visible || graph::node_property_hidden(ctx, hit.node, &index.property)? {
                    return Ok(());
                }
                heap.push(hit);
                if full {
                    heap.pop();
                }
                if heap.len() == size {
                    let worst = heap.peek().expect("full heap").rank as f32;
                    let _ = floor.fetch_update(Relaxed, Relaxed, |now| {
                        (worst > f32::from_bits(now)).then(|| worst.to_bits())
                    });
                }
                Ok(())
            };
            if cached {
                ctx.txn.visit_range(Cf::VectorIdx, &lo, &hi, &mut visit)?;
            } else {
                ctx.txn
                    .visit_range_uncached(Cf::VectorIdx, &lo, &hi, &mut visit)?;
            }
        }
    };
    let workers = workers(chunks);
    let candidates = best(parallel::on_workers(ctx, workers, scan)?, size);
    let next = AtomicUsize::new(0);
    ctx.budget.charge(candidates.len() * size_of::<Hit>())?;
    let rescore = |_: usize, ctx: &Context<'_, '_>| -> Result<Vec<Hit>, ExecError> {
        let mut hits = vec![];
        while let Some(hit) = candidates.get(next.fetch_add(1, Relaxed)) {
            let _scope = ctx.budget.scope();
            ctx.budget.tick()?;
            let id = hit.node.0.to_be_bytes();
            let stored = ctx.txn.with_get(Cf::Node, &id, |bytes| {
                let bytes = bytes.ok_or_else(|| {
                    StoreError::Corrupt("vector index entry without its node".into())
                })?;
                decode_node_field_with_control::<ExecError>(bytes, column, &index.property, |n| {
                    ctx.budget.charge(n)
                })
            })?;
            let stored = indexed_vector(index, &stored)
                .ok_or_else(|| StoreError::Corrupt("vector index entry without a vector".into()))?;
            hits.push(Hit {
                rank: -index.similarity.distance(query, &stored),
                node: hit.node,
            });
        }
        Ok(hits)
    };
    // Reading a node is slow only when it comes from disk, where threads do help.
    let workers = workers.min(candidates.len().div_ceil(16)).max(1);
    Ok(best(parallel::on_workers(ctx, workers, rescore)?, k))
}

/// The refusal of a search while its index is built; how far it is counts hidden nodes too, so a
/// reader is not told.
pub(super) fn populating(ctx: &Context<'_, '_>, name: &str, percent: u8) -> ExecError {
    let progress = match ctx.visibility {
        Some(v) if !v.sees_everything() => String::new(),
        _ => format!(" ({percent}%)"),
    };
    semantic(format!("index {name} is populating{progress}"))
}

fn workers(chunks: usize) -> usize {
    std::thread::available_parallelism()
        .map_or(1, |n| n.get())
        .min(parallel::MAX_WORKERS)
        .min(chunks)
}

/// The index `CREATE VECTOR INDEX` describes, from Neo4j's or FalkorDB's options.
pub(super) fn declaration(
    name: &str,
    property: &str,
    options: Option<&Value>,
) -> Result<VectorIndex, ExecError> {
    let empty = BTreeMap::new();
    let options = match options {
        None | Some(Value::Null) => &empty,
        Some(Value::Map(map)) => map,
        Some(_) => return Err(semantic("vector index options must be a map")),
    };
    let config = match options.get("indexConfig") {
        None => options,
        Some(Value::Map(config)) => config,
        Some(_) => return Err(semantic("indexConfig must be a map")),
    };
    let (mut dimensions, mut similarity) = (None, None);
    for (key, value) in config {
        match key.as_str() {
            "vector.dimensions" | "dimension" => dimensions = Some(value),
            "vector.similarity_function" | "similarityFunction" => similarity = Some(value),
            // Parameters of an approximate index. This one is exact.
            "vector.hnsw.m"
            | "vector.hnsw.ef_construction"
            | "vector.quantization.enabled"
            | "M"
            | "efConstruction"
            | "efRuntime" => {}
            "indexProvider" if options.get("indexConfig").is_none() => {}
            _ => return Err(semantic(format!("unknown vector index option {key}"))),
        }
    }
    if let Some(key) = options.keys().find(|key| {
        !std::ptr::eq(options, config) && !["indexConfig", "indexProvider"].contains(&key.as_str())
    }) {
        return Err(semantic(format!("unknown vector index option {key}")));
    }
    let dimensions = match dimensions {
        Some(Value::Int(n)) if (1..=MAX_DIMENSIONS as i64).contains(n) => *n as usize,
        Some(_) => {
            return Err(semantic(format!(
                "vector dimensions must be an integer from 1 to {MAX_DIMENSIONS}"
            )))
        }
        None => {
            return Err(semantic(
                "a vector index needs its dimensions: OPTIONS {indexConfig: {`vector.dimensions`: 768, `vector.similarity_function`: 'cosine'}}",
            ))
        }
    };
    let similarity = match similarity {
        // Neo4j's default.
        None => Similarity::Cosine,
        Some(Value::Str(name)) => Similarity::from_name(name).ok_or_else(|| {
            semantic(format!(
                "unknown similarity function {name}; use cosine or euclidean"
            ))
        })?,
        Some(_) => {
            return Err(semantic(
                "the similarity function must be 'cosine' or 'euclidean'",
            ))
        }
    };
    Ok(VectorIndex {
        id: 0,
        name: name.into(),
        property: property.into(),
        dimensions,
        similarity,
        populating: true,
    })
}

/// The options column of `SHOW INDEXES`, in Neo4j's shape.
pub(super) fn shown_options(index: &VectorIndex) -> BTreeMap<String, Value> {
    let config = BTreeMap::from([
        (
            "vector.dimensions".into(),
            Value::Int(index.dimensions as i64),
        ),
        (
            "vector.similarity_function".into(),
            Value::Str(index.similarity.name().into()),
        ),
    ]);
    BTreeMap::from([("indexConfig".into(), Value::Map(config))])
}

fn query_vector(index: &VectorIndex, vector: &Val) -> Result<Vec<f32>, ExecError> {
    let Val::List(items) = vector else {
        return Err(semantic("the query vector must be a list of numbers"));
    };
    if items.len() != index.dimensions {
        return Err(semantic(format!(
            "index {} has {} dimensions, the query vector has {}",
            index.name,
            index.dimensions,
            items.len()
        )));
    }
    let query: Option<Vec<f32>> = items
        .iter()
        .map(|item| match item {
            Val::Int(n) => coordinate(*n as f64),
            Val::Float(x) => coordinate(*x),
            _ => None,
        })
        .collect();
    query
        .filter(|v| index.similarity.accepts(v))
        .ok_or_else(|| {
            semantic(
                "the query vector must hold numbers that are finite in 32 bits and, for cosine, not all zeros",
            )
        })
}
