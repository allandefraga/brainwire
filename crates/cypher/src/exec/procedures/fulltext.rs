//! `db.index.fulltext.queryNodes`: exact BM25F top-K over the posting ranges,
//! document at a time, with the ACL checked as candidates enter the heap.
use super::*;
use brainwire_core::fulltext::{
    count_phrase, parse_query, tokens, Edits, Occur, QueryError, Term, B, DEFAULT_LIMIT, K1,
    MAX_FIELDS, MAX_QUERY_BYTES, MAX_QUERY_TERMS, MAX_WINDOW,
};
use brainwire_core::schema::{FulltextIndex, FulltextState, NodeType};
use brainwire_store::fulltext::{
    decode_posting, encode_posting, key_node, key_term, population_percent, term_prefix,
    terms_from, FieldHit, FieldStats, IndexStats,
};
use brainwire_store::graph::{node_field_with_control, NodeJudge};
use brainwire_store::txn::Cf;
use std::{borrow::Cow, cmp::Ordering, collections::BinaryHeap, collections::VecDeque};

pub(super) const NAME: &str = "db.index.fulltext.queryNodes";
/// Postings one cursor holds at a time; charged up front at `REFILL_BYTES` each.
const REFILL: usize = 256;
/// Worst-case buffered posting: every field of a 16-field index with two
/// 5-byte varints, plus the buffer slot.
const REFILL_BYTES: usize = MAX_FIELDS * (1 + 5 + 5) + std::mem::size_of::<(NodeId, Vec<u8>)>();
const HIT_BYTES: usize = 64;

/// One entry of a list a prefix, a fuzzy word or a phrase puts together: a posting and its allocation.
const LISTED_BYTES: usize = std::mem::size_of::<(NodeId, Vec<u8>)>() + 32;

pub(super) struct Query<'a> {
    ty: &'a NodeType,
    index: &'a FulltextIndex,
    terms: Vec<(Term, Occur)>,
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
    ready(ctx, ty, index)?;
    Ok(Query {
        ty,
        index,
        terms,
        skip,
        limit,
    })
}

fn ready(ctx: &Context<'_, '_>, ty: &NodeType, index: &FulltextIndex) -> Result<(), ExecError> {
    if index.state == FulltextState::Ready {
        return Ok(());
    }
    let percent = population_percent(ctx.txn, ty, index)?;
    Err(super::vector::populating(ctx, &index.name, percent))
}

/// A query for any of the words of `text`, where no character has a meaning of its own.
/// `None`: the index's analyzer finds no word in it.
pub(super) fn any_word<'a>(
    ctx: &Context<'_, '_>,
    (ty, index): (&'a NodeType, &'a FulltextIndex),
    text: &str,
    limit: usize,
) -> Result<Option<Query<'a>>, ExecError> {
    ready(ctx, ty, index)?;
    let refused = |e: QueryError| semantic(e.to_string());
    if text.len() > MAX_QUERY_BYTES {
        return Err(refused(QueryError::TooLong));
    }
    let words: BTreeSet<String> = tokens(index.analyzer, text).collect();
    if words.len() > MAX_QUERY_TERMS {
        return Err(refused(QueryError::TooManyTerms));
    }
    let word = |word| (Term::Word(word), Occur::Should);
    Ok((!words.is_empty()).then(|| Query {
        ty,
        index,
        terms: words.into_iter().map(word).collect(),
        skip: 0,
        limit,
    }))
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

/// One term's postings in node id order: a word's are read `REFILL` entries at a time, those
/// of a prefix, a fuzzy word or a phrase were put together in `list`.
struct Cursor<'q> {
    list: &'q [(NodeId, Vec<u8>)],
    prefix: Vec<u8>,
    occur: Occur,
    buffer: VecDeque<(NodeId, Vec<u8>)>,
    next: Option<Vec<u8>>,
    exhausted: bool,
}

impl<'q> Cursor<'q> {
    fn word(index: u32, word: &str, occur: Occur) -> Self {
        Cursor {
            list: &[],
            prefix: term_prefix(index, word),
            occur,
            buffer: VecDeque::new(),
            next: None,
            exhausted: false,
        }
    }

    fn listed(list: &'q [(NodeId, Vec<u8>)], occur: Occur) -> Self {
        Cursor {
            list,
            prefix: Vec::new(),
            occur,
            buffer: VecDeque::new(),
            next: None,
            exhausted: true,
        }
    }

    fn head(&mut self, ctx: &Context<'_, '_>) -> Result<Option<NodeId>, ExecError> {
        if let Some((node, _)) = self.list.first() {
            return Ok(Some(*node));
        }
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

    fn pop(&mut self) -> Option<Cow<'q, [u8]>> {
        if let Some(((_, value), rest)) = self.list.split_first() {
            self.list = rest;
            return Some(Cow::Borrowed(value));
        }
        self.buffer.pop_front().map(|(_, value)| Cow::Owned(value))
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

/// Adds the postings of every key that starts with `prefix` to `found`, without those the
/// reader may not see: kept until the search ends, they would count against its limit.
fn gather(
    ctx: &Context<'_, '_>,
    ruled: &[(u16, &str)],
    prefix: &[u8],
    found: &mut Vec<(NodeId, FieldHit)>,
) -> Result<(), ExecError> {
    ctx.txn
        .visit_prefix::<ExecError>(Cf::Idx, prefix, |key, value| {
            ctx.budget.tick()?;
            let node = key_node(key)?;
            if !graph::visible(ctx, node)? {
                return Ok(());
            }
            let hits = read_hits(value, hidden_fields(ctx, ruled, node)?)?;
            // Twice, for the room a growing vector keeps.
            ctx.budget
                .charge(hits.len() * 2 * std::mem::size_of::<(NodeId, FieldHit)>())?;
            found.extend(hits.into_iter().map(|hit| (node, hit)));
            Ok(())
        })
}

/// The postings of every word at most `edits` away from `word`. The words are sorted, so a
/// start that is already too far skips every word that shares it.
fn fuzzy_list(
    ctx: &Context<'_, '_>,
    ruled: &[(u16, &str)],
    index: u32,
    word: &str,
    edits: u8,
) -> Result<Vec<(NodeId, Vec<u8>)>, ExecError> {
    let close = Edits::new(word, edits);
    let mut found = Vec::new();
    // No UTF-8 byte is 0xFF, so it sorts after whatever follows.
    let after = |start: &str| [&terms_from(index, start)[..], &[0xFF]].concat();
    let (mut lo, hi) = (terms_from(index, ""), after(""));
    loop {
        ctx.budget.check_deadline()?;
        let mut first = None;
        let halt = |key: &[u8], _: &[u8]| {
            first = Some(key.to_vec());
            Err(Halt::Full)
        };
        match ctx.txn.visit_range::<Halt>(Cf::Idx, &lo, &hi, halt) {
            Ok(()) => break,
            Err(Halt::Full) => {}
            Err(Halt::Error(error)) => return Err(error),
        }
        let term = key_term(&first.expect("the key that halted"))?;
        lo = match close.compare(&term) {
            Err(start) if start < term.len() => after(&term[..start]),
            near => {
                let postings = term_prefix(index, &term);
                if near.is_ok() {
                    gather(ctx, ruled, &postings, &mut found)?;
                }
                [&postings[..], &[0xFF; 9]].concat()
            }
        };
    }
    listed(ctx, found)
}

/// `found` as the postings of one word.
fn listed(
    ctx: &Context<'_, '_>,
    mut found: Vec<(NodeId, FieldHit)>,
) -> Result<Vec<(NodeId, Vec<u8>)>, ExecError> {
    found.sort_unstable_by_key(|(node, hit)| (*node, hit.field));
    let mut list = Vec::new();
    for hits in found.chunk_by(|a, b| a.0 == b.0) {
        ctx.budget.tick()?;
        ctx.budget.charge(2 * LISTED_BYTES)?;
        let fields = hits.chunk_by(|a, b| a.1.field == b.1.field);
        let fields: Vec<FieldHit> = fields
            .map(|hits| FieldHit {
                tf: hits
                    .iter()
                    .fold(0, |tf, (_, hit)| tf.saturating_add(hit.tf)),
                ..hits[0].1
            })
            .collect();
        list.push((hits[0].0, encode_posting(&fields)));
    }
    Ok(list)
}

/// The documents the reader sees that hold `words` side by side. The index keeps no
/// positions, so the text of each document that holds every word in one field is read.
// ponytail: a phrase of common words reads many texts; positions in the postings would
// avoid it, at the price of a larger index and a new format.
fn phrase_list(
    ctx: &Context<'_, '_>,
    query: &Query<'_>,
    words: &[String],
) -> Result<Vec<(NodeId, Vec<u8>)>, ExecError> {
    let mut distinct: Vec<&String> = words.iter().collect();
    distinct.sort_unstable();
    distinct.dedup();
    ctx.budget.charge(distinct.len() * REFILL * REFILL_BYTES)?;
    let word = |word: &&String| Cursor::word(query.index.id, word, Occur::Must);
    let mut cursors: Vec<Cursor<'_>> = distinct.iter().map(word).collect();
    let mut judge = judge(ctx)?;
    let ruled = ruled_fields(ctx, query);
    let mut list = Vec::new();
    while let Some(node) = cursors[0].head(ctx)? {
        ctx.budget.tick()?;
        let mut fields = u16::MAX;
        for cursor in &mut cursors {
            let mut present = 0u16;
            if cursor.seek(ctx, node)? {
                let value = cursor.pop().expect("present posting");
                for hit in decode_posting(&value)? {
                    present |= 1u16.checked_shl(u32::from(hit.field)).unwrap_or(0);
                }
            }
            fields &= present;
            if fields == 0 {
                break;
            }
        }
        if fields == 0 || !visible(&mut judge, ctx, node)? {
            continue;
        }
        fields &= !hidden_fields(ctx, &ruled, node)?;
        let mut hits = Vec::new();
        for (field, name) in query.index.fields.iter().enumerate() {
            if fields & (1 << field) == 0 {
                continue;
            }
            let _scope = ctx.budget.scope();
            let column = query.ty.column(name);
            let text =
                node_field_with_control::<ExecError>(ctx.txn, node, column, name, |bytes| {
                    ctx.budget.charge(bytes)
                })?;
            let Some(Value::Str(text)) = text else {
                continue;
            };
            let (tf, len) = count_phrase(query.index.analyzer, &text, words);
            if tf > 0 {
                let field = field as u8;
                hits.push(FieldHit { field, tf, len });
            }
            ctx.budget.check_deadline()?;
        }
        if !hits.is_empty() {
            ctx.budget.charge(2 * LISTED_BYTES)?;
            list.push((node, encode_posting(&hits)));
        }
    }
    Ok(list)
}

/// The lowest node id any of the `positive` cursors is at.
fn lowest(
    cursors: &mut [Cursor<'_>],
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

pub(super) fn judge<'a, 't>(ctx: &Context<'a, 't>) -> Result<Option<NodeJudge<'a, 't>>, ExecError> {
    let judge = |policy| NodeJudge::new(ctx.txn, ctx.catalog, policy);
    Ok(ctx.visibility.map(judge).transpose()?)
}

/// Whether the reader sees a document, asked in node id order.
pub(super) fn visible(
    judge: &mut Option<NodeJudge<'_, '_>>,
    ctx: &Context<'_, '_>,
    node: NodeId,
) -> Result<bool, ExecError> {
    let _scope = ctx.budget.scope();
    judge.as_mut().map_or(Ok(true), |judge| {
        judge.visible(node, |bytes| ctx.budget.charge(bytes))
    })
}

/// The fields of the index the reader's property scope may hide, each with its bit.
fn ruled_fields<'a>(ctx: &Context<'_, '_>, query: &'a Query<'_>) -> Vec<(u16, &'a str)> {
    let rules = ctx.visibility.and_then(|policy| policy.property_rules());
    let ruled = |name: &str| rules.is_some_and(|rules| rules.rule(name).is_some());
    let fields = query.index.fields.iter().enumerate();
    fields
        .filter(|(_, name)| ruled(name))
        .map(|(field, name)| (1 << field, name.as_str()))
        .collect()
}

/// The bits of the fields of `node` the reader may not read: their text is not in the
/// collection it searches, so a term found only there is no hit, scores nothing and excludes
/// nothing.
fn hidden_fields(
    ctx: &Context<'_, '_>,
    ruled: &[(u16, &str)],
    node: NodeId,
) -> Result<u16, ExecError> {
    let mut hidden = 0;
    for &(bit, name) in ruled {
        if graph::node_property_hidden(ctx, node, name)? {
            hidden |= bit;
        }
    }
    Ok(hidden)
}

/// The hits of one posting outside the `hidden` fields.
fn read_hits(value: &[u8], hidden: u16) -> Result<Vec<FieldHit>, ExecError> {
    let mut hits = decode_posting(value)?;
    hits.retain(|hit| 1u16.checked_shl(u32::from(hit.field)).unwrap_or(0) & hidden == 0);
    Ok(hits)
}

pub(super) struct Hit {
    pub node: NodeId,
    pub score: f64,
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
    ranked(&query, ctx)?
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

/// The `skip + limit` best visible documents, best first; of two that score the same, the one
/// with the lower node id.
pub(super) fn ranked(query: &Query<'_>, ctx: &Context<'_, '_>) -> Result<Vec<Hit>, ExecError> {
    let k = query.skip + query.limit;
    let cursor_bytes = query.terms.len() * REFILL * REFILL_BYTES;
    ctx.budget
        .charge(k.saturating_mul(HIT_BYTES).saturating_add(cursor_bytes))?;
    let id = query.index.id;
    let ruled = ruled_fields(ctx, query);
    let lists = query
        .terms
        .iter()
        .map(|(term, _)| match term {
            Term::Word(_) => Ok(Vec::new()),
            Term::Prefix(start) => {
                let mut found = Vec::new();
                gather(ctx, &ruled, &terms_from(id, start), &mut found)?;
                listed(ctx, found)
            }
            Term::Fuzzy(word, edits) => fuzzy_list(ctx, &ruled, id, word, *edits),
            Term::Phrase(words) => phrase_list(ctx, query, words),
        })
        .collect::<Result<Vec<_>, _>>()?;
    let open = || -> Vec<Cursor<'_>> {
        let cursors = query.terms.iter().zip(&lists);
        cursors
            .map(|((term, occur), list)| match term {
                Term::Word(word) => Cursor::word(id, word, *occur),
                _ => Cursor::listed(list, *occur),
            })
            .collect()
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
            let hidden = match visible {
                true => hidden_fields(ctx, &ruled, node)?,
                false => 0,
            };
            let mut found = false;
            let mut lengths = [None; MAX_FIELDS];
            for &i in &positive {
                if cursors[i].head(ctx)? != Some(node) {
                    continue;
                }
                let value = cursors[i].pop().expect("present posting");
                if !visible {
                    continue;
                }
                ctx.budget.charge(value.len().saturating_mul(4))?;
                let hits = read_hits(&value, hidden)?;
                if hits.is_empty() {
                    continue;
                }
                found = true;
                df[i] += 1;
                for hit in hits {
                    *lengths
                        .get_mut(usize::from(hit.field))
                        .ok_or_else(|| StoreError::Corrupt("invalid fulltext field".into()))? =
                        Some(hit.len);
                }
            }
            if found {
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
            let Term::Word(word) = &query.terms[i].0 else {
                df[i] = lists[i].len() as u64;
                continue;
            };
            ctx.txn
                .visit_prefix::<ExecError>(Cf::Idx, &term_prefix(id, word), |_, _| {
                    df[i] += 1;
                    ctx.budget.tick()
                })?;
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
        // Whether the node itself is hidden is asked last, when no field is: nothing of a hidden
        // one is read.
        let hidden = if ruled.is_empty() || visible(&mut judge, ctx, node)? {
            hidden_fields(ctx, &ruled, node)?
        } else {
            u16::MAX
        };
        let mut matched = true;
        let mut found = false;
        let mut score = 0.0;
        for (i, cursor) in cursors.iter_mut().enumerate() {
            let mut present = cursor.seek(ctx, node)?;
            let mut hits = Vec::new();
            if present && (hidden != 0 || cursor.occur != Occur::MustNot) {
                let value = cursor.pop().expect("present posting");
                ctx.budget.charge(value.len().saturating_mul(4))?;
                hits = read_hits(&value, hidden)?;
                present = !hits.is_empty();
            }
            match cursor.occur {
                Occur::MustNot => matched &= !present,
                Occur::Must => matched &= present,
                Occur::Should => {}
            }
            if !present || cursor.occur == Occur::MustNot {
                continue;
            }
            found = true;
            let mut saturation = 0.0;
            for hit in hits {
                let (tf, len) = (f64::from(hit.tf), f64::from(hit.len));
                let avgdl = avgdl.get(usize::from(hit.field)).copied().unwrap_or(1.0);
                saturation += tf * (K1 + 1.0) / (tf + K1 * (1.0 - B + B * len / avgdl));
            }
            score += weights[i] * saturation;
        }
        if !matched || !found {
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
    Ok(heap.into_sorted_vec())
}

#[cfg(test)]
mod tests {
    use super::*;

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
