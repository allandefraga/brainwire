//! `db.index.fulltext.queryNodes`: exact BM25F top-K over the posting ranges,
//! document at a time, with the ACL checked as candidates enter the heap.
use super::*;
use brainwire_core::fulltext::{
    parse_query, Occur, QueryError, B, DEFAULT_LIMIT, K1, MAX_FIELDS, MAX_WINDOW,
};
use brainwire_core::schema::{FulltextIndex, FulltextState};
use brainwire_store::fulltext::{
    decode_posting, key_node, population_percent, term_prefix, FieldStats, IndexStats,
};
use brainwire_store::graph::NodeJudge;
use brainwire_store::txn::Cf;
use std::{cmp::Ordering, collections::BinaryHeap, collections::VecDeque};

pub(super) const NAME: &str = "db.index.fulltext.queryNodes";
/// Postings one cursor holds at a time; charged up front at `REFILL_BYTES` each.
const REFILL: usize = 256;
/// Worst-case buffered posting: every field of a 16-field index with two
/// 5-byte varints, plus the buffer slot.
const REFILL_BYTES: usize = MAX_FIELDS * (1 + 5 + 5) + std::mem::size_of::<(NodeId, Vec<u8>)>();
const HIT_BYTES: usize = 64;

pub(super) struct Query<'a> {
    index: &'a FulltextIndex,
    terms: Vec<(String, Occur)>,
    skip: usize,
    limit: usize,
}

fn window(options: Option<Value>) -> Result<(usize, usize), ExecError> {
    let map = match options {
        None | Some(Value::Null) => BTreeMap::new(),
        Some(Value::Map(map)) => map,
        Some(_) => return Err(semantic(format!("{NAME} options must be a map"))),
    };
    if let Some(key) = map
        .keys()
        .find(|k| !["skip", "limit"].contains(&k.as_str()))
    {
        return Err(semantic(format!(
            "unknown option {key} for {NAME}; supported: skip, limit"
        )));
    }
    let limit = match map.get("limit") {
        None => DEFAULT_LIMIT,
        Some(Value::Int(n)) if (1..=MAX_WINDOW as i64).contains(n) => *n as usize,
        Some(_) => {
            return Err(semantic(
                "limit must be between 1 and 10000; page with skip and limit",
            ))
        }
    };
    let skip = match map.get("skip") {
        None => 0,
        Some(Value::Int(n)) if *n >= 0 => usize::try_from(*n).unwrap_or(usize::MAX),
        Some(_) => return Err(semantic("skip must be a non-negative integer")),
    };
    if skip.saturating_add(limit) > MAX_WINDOW {
        return Err(semantic(
            "skip + limit must not exceed 10000; page with skip and limit",
        ));
    }
    Ok((skip, limit))
}

/// Every refusal, before any posting is read.
pub(super) fn prepare<'a>(args: &[Expr], ctx: &Context<'a, '_>) -> Result<Query<'a>, ExecError> {
    let (name, text, options) = match args {
        [name, text] => (name, text, None),
        [name, text, options] => (name, text, Some(eval::constant(options, ctx)?)),
        _ => {
            return Err(semantic(format!(
                "{NAME} requires an index name, a query and an optional options map"
            )))
        }
    };
    let (skip, limit) = window(options)?;
    let Value::Str(name) = eval::constant(name, ctx)? else {
        return Err(semantic(format!("{NAME} index name must be a string")));
    };
    let Value::Str(text) = eval::constant(text, ctx)? else {
        return Err(semantic(format!("{NAME} query must be a string")));
    };
    let catalog: &'a Catalog = ctx.catalog;
    let (ty, index) = catalog
        .node_types
        .iter()
        .find_map(|ty| ty.fulltext.iter().find(|i| i.name == name).map(|i| (ty, i)))
        .ok_or_else(|| semantic(format!("no full-text index named {name}")))?;
    let terms = parse_query(index.analyzer, &text)
        .map_err(|e| match e {
            QueryError::Syntax { .. } => ExecError::Unsupported(e.to_string()),
            e => semantic(e.to_string()),
        })?
        .terms;
    if index.state != FulltextState::Ready {
        let percent = population_percent(ctx.txn, ty, index)?;
        return Err(semantic(format!("index {name} is populating ({percent}%)")));
    }
    Ok(Query {
        index,
        terms,
        skip,
        limit,
    })
}

enum Halt {
    Full,
    Error(ExecError),
}
impl From<StoreError> for Halt {
    fn from(error: StoreError) -> Self {
        Halt::Error(error.into())
    }
}

/// One term's postings in node id order, read `REFILL` entries at a time.
struct Cursor {
    prefix: Vec<u8>,
    occur: Occur,
    buffer: VecDeque<(NodeId, Vec<u8>)>,
    next: Option<Vec<u8>>,
    exhausted: bool,
}

impl Cursor {
    fn head(&mut self, ctx: &Context<'_, '_>) -> Result<Option<NodeId>, ExecError> {
        if self.buffer.is_empty() && !self.exhausted {
            ctx.budget.check_deadline()?;
            let lo = self.next.take().unwrap_or_else(|| self.prefix.clone());
            let hi = [&self.prefix[..], &[0xFF; 9]].concat();
            let mut last = None;
            let buffer = &mut self.buffer;
            match ctx
                .txn
                .visit_range::<Halt>(Cf::Idx, &lo, &hi, |key, value| {
                    buffer.push_back((key_node(key)?, value.to_vec()));
                    if buffer.len() == REFILL {
                        last = Some(key.to_vec());
                        return Err(Halt::Full);
                    }
                    Ok(())
                }) {
                Ok(()) => self.exhausted = true,
                Err(Halt::Full) => {}
                Err(Halt::Error(error)) => return Err(error),
            }
            // The smallest key after the last one read.
            self.next = last.map(|mut key| {
                key.push(0);
                key
            });
        }
        Ok(self.buffer.front().map(|(node, _)| *node))
    }

    fn pop(&mut self) -> Option<Vec<u8>> {
        self.buffer.pop_front().map(|(_, value)| value)
    }

    /// Drop postings below `node`; true when `node` itself has the term.
    fn seek(&mut self, ctx: &Context<'_, '_>, node: NodeId) -> Result<bool, ExecError> {
        while let Some(head) = self.head(ctx)? {
            match head.cmp(&node) {
                Ordering::Less => {
                    self.pop();
                }
                Ordering::Equal => return Ok(true),
                Ordering::Greater => return Ok(false),
            }
        }
        Ok(false)
    }
}

/// The lowest node id any of the `positive` cursors is at.
fn lowest(
    cursors: &mut [Cursor],
    positive: &[usize],
    ctx: &Context<'_, '_>,
) -> Result<Option<NodeId>, ExecError> {
    let mut next: Option<NodeId> = None;
    for &i in positive {
        if let Some(node) = cursors[i].head(ctx)? {
            next = Some(next.map_or(node, |n| n.min(node)));
        }
    }
    Ok(next)
}

fn judge<'a, 't>(ctx: &Context<'a, 't>) -> Result<Option<NodeJudge<'a, 't>>, ExecError> {
    let judge = |policy| NodeJudge::new(ctx.txn, ctx.catalog, policy);
    Ok(ctx.visibility.map(judge).transpose()?)
}

/// Whether the reader sees a document, asked in node id order.
fn visible(
    judge: &mut Option<NodeJudge<'_, '_>>,
    ctx: &Context<'_, '_>,
    node: NodeId,
) -> Result<bool, ExecError> {
    let _scope = ctx.budget.scope();
    judge.as_mut().map_or(Ok(true), |judge| {
        judge.visible(node, |bytes| ctx.budget.charge(bytes))
    })
}

struct Hit {
    node: NodeId,
    score: f64,
}
impl PartialEq for Hit {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for Hit {}
impl PartialOrd for Hit {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Hit {
    fn cmp(&self, other: &Self) -> Ordering {
        // Greater is worse: the heap root is the worst kept hit.
        other
            .score
            .total_cmp(&self.score)
            .then(self.node.cmp(&other.node))
    }
}

fn idf(documents: u64, df: u64) -> f64 {
    let (n, df) = (documents.max(df) as f64, df as f64);
    (1.0 + (n - df + 0.5) / (df + 0.5)).ln()
}

pub(super) fn run(
    args: &[Expr],
    ctx: &Context<'_, '_>,
    bind: impl Fn(Vec<Binding>) -> Result<Bindings, ExecError>,
) -> Result<Vec<Bindings>, ExecError> {
    let query = prepare(args, ctx)?;
    let k = query.skip + query.limit;
    let cursor_bytes = query.terms.len() * REFILL * REFILL_BYTES;
    ctx.budget
        .charge(k.saturating_mul(HIT_BYTES).saturating_add(cursor_bytes))?;
    let id = query.index.id;
    let open = || -> Vec<Cursor> {
        let cursor = |(term, occur): &(String, Occur)| Cursor {
            prefix: term_prefix(id, term),
            occur: *occur,
            buffer: VecDeque::new(),
            next: None,
            exhausted: false,
        };
        query.terms.iter().map(cursor).collect()
    };
    let positive: Vec<usize> = (0..query.terms.len())
        .filter(|&i| query.terms[i].1 != Occur::MustNot)
        .collect();
    let mut df = vec![0u64; query.terms.len()];
    let restricted = ctx.visibility.is_some_and(|v| !v.sees_everything());
    // Pass 1: df per positive term, also for a single term, so every score is
    // final before it enters the heap and ties are exact at the K boundary.
    // ponytail: one extra key scan per single-term query; skip it (scaling by
    // IDF afterwards) only if the benchmark shows that scan matters.
    let stats = if restricted {
        // The collection a restricted reader's scores are measured on is the documents it can
        // see that hold a query term: a hidden document moves nothing (M3), and the cost
        // follows the matches instead of the size of the index.
        let _scope = ctx.budget.scope();
        ctx.budget.charge(cursor_bytes)?;
        let mut stats = IndexStats {
            fields: vec![FieldStats::default(); MAX_FIELDS],
            ..Default::default()
        };
        let (mut cursors, mut judge) = (open(), judge(ctx)?);
        while let Some(node) = lowest(&mut cursors, &positive, ctx)? {
            let _scope = ctx.budget.scope();
            ctx.budget.tick()?;
            let visible = visible(&mut judge, ctx, node)?;
            let mut lengths = [None; MAX_FIELDS];
            for &i in &positive {
                if cursors[i].head(ctx)? != Some(node) {
                    continue;
                }
                let value = cursors[i].pop().expect("present posting");
                if !visible {
                    continue;
                }
                df[i] += 1;
                ctx.budget.charge(value.len().saturating_mul(4))?;
                for hit in decode_posting(&value)? {
                    *lengths
                        .get_mut(usize::from(hit.field))
                        .ok_or_else(|| StoreError::Corrupt("invalid fulltext field".into()))? =
                        Some(hit.len);
                }
            }
            if visible {
                stats.documents += 1;
                for (field, length) in stats.fields.iter_mut().zip(lengths) {
                    if let Some(length) = length {
                        field.documents += 1;
                        field.length += u64::from(length);
                    }
                }
            }
        }
        stats
    } else {
        for &i in &positive {
            ctx.txn.visit_prefix::<ExecError>(
                Cf::Idx,
                &term_prefix(id, &query.terms[i].0),
                |_, _| {
                    df[i] += 1;
                    ctx.budget.tick()
                },
            )?;
        }
        ctx.txn.fulltext_stats(id)
    };
    let avgdl: Vec<f64> = stats
        .fields
        .iter()
        .map(|f| {
            if f.documents == 0 {
                1.0
            } else {
                f.length as f64 / f.documents as f64
            }
        })
        .collect();
    let weights: Vec<f64> = df.iter().map(|&df| idf(stats.documents, df)).collect();
    let mut cursors = open();
    let mut judge = judge(ctx)?;
    // Pass 2: merge the positive cursors in node id order.
    let mut heap = BinaryHeap::with_capacity(k);
    while let Some(node) = lowest(&mut cursors, &positive, ctx)? {
        let _scope = ctx.budget.scope();
        ctx.budget.tick()?;
        let mut matched = true;
        let mut score = 0.0;
        for (i, cursor) in cursors.iter_mut().enumerate() {
            let present = cursor.seek(ctx, node)?;
            match cursor.occur {
                Occur::MustNot => matched &= !present,
                Occur::Must => matched &= present,
                Occur::Should => {}
            }
            if !present || cursor.occur == Occur::MustNot {
                continue;
            }
            let value = cursor.pop().expect("present posting");
            ctx.budget.charge(value.len().saturating_mul(4))?;
            let mut saturation = 0.0;
            for hit in decode_posting(&value)? {
                let (tf, len) = (f64::from(hit.tf), f64::from(hit.len));
                let avgdl = avgdl.get(usize::from(hit.field)).copied().unwrap_or(1.0);
                saturation += tf * (K1 + 1.0) / (tf + K1 * (1.0 - B + B * len / avgdl));
            }
            score += weights[i] * saturation;
        }
        if !matched {
            continue;
        }
        // Later nodes have higher ids, so an equal score loses the tie.
        if heap.len() == k && heap.peek().is_some_and(|worst: &Hit| score <= worst.score) {
            continue;
        }
        if !visible(&mut judge, ctx, node)? {
            continue;
        }
        heap.push(Hit { node, score });
        if heap.len() > k {
            heap.pop();
        }
    }
    heap.into_sorted_vec()
        .into_iter()
        .skip(query.skip)
        .map(|hit| {
            bind(vec![
                Binding::Node(hit.node),
                value(Value::Float(hit.score)),
            ])
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use brainwire_store::fulltext::{encode_posting, FieldHit};

    #[test]
    fn refill_charge_covers_the_widest_posting() {
        let hits: Vec<FieldHit> = (0..MAX_FIELDS as u8)
            .map(|field| FieldHit {
                field,
                tf: u32::MAX,
                len: u32::MAX,
            })
            .collect();
        let slot = std::mem::size_of::<(NodeId, Vec<u8>)>();
        assert_eq!(encode_posting(&hits).len() + slot, REFILL_BYTES);
    }
}
