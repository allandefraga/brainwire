//! Full-text index declarations: DDL, ontology `fulltext_fields`, ids and jobs.
//!
//! A declaration starts `Populating` with a `fulltext-build/<id>` job; a drop
//! removes it from the catalog at once and leaves `fulltext-drop/<id>` to
//! delete its keys. See docs/design/2026-12-04-fulltext-bm25-design.md §1, §8.
//!
//! Postings and document entries live in `idx` under `FF 'f' <index u32 BE>`
//! (§2) and are kept exact by every node write in the writing transaction (§4).

use std::collections::{BTreeMap, BTreeSet};

use brainwire_core::codec::{get_varint, put_varint, CodecError, Row};
use brainwire_core::fulltext::{
    tokens, Analyzer, MAX_DOC_TERMS, MAX_FIELDS, MAX_FIELD_TOKENS, MAX_INDEXES,
};
use brainwire_core::ids::{NodeId, TypeId};
use brainwire_core::keys::put_bytes;
use brainwire_core::schema::{Catalog, FulltextIndex, FulltextState, GraphMapping, NodeType};
use brainwire_core::value::Value;

use crate::catalog::{self, index_name_exists, store_next, take_keys};
use crate::db::{Database, StoreError};
use crate::graph::{catalog_error, decode_node, node_id_value, GraphError, CATALOG_KEY};
use crate::txn::{Cf, Txn};

pub(crate) const BUILD_JOB: &[u8] = b"fulltext-build/";
pub(crate) const DROP_JOB: &[u8] = b"fulltext-drop/";
/// Per label: its full-text and vector declarations without state, absent for none.
/// Rewritten only when they change (create, drop, ontology), never on the
/// ready flip, so a writer depends on its own label's declarations only.
const DECL_KEY: &[u8] = b"fulltext-decl/";

fn decl_key(ty: TypeId) -> Vec<u8> {
    [DECL_KEY, &ty.0.to_be_bytes()].concat()
}

/// Encoding of a label's declarations (id, name, fields, analyzer); empty for none.
/// The vector declarations follow only where there are any, so a store without
/// them keeps the bytes every earlier release reads.
fn decl_value(ty: &NodeType) -> Vec<u8> {
    let indexes = &ty.fulltext;
    if indexes.is_empty() && ty.vector.is_empty() {
        return Vec::new();
    }
    let plain: Vec<_> = indexes
        .iter()
        .map(|index| (index.id, &index.name, &index.fields, index.analyzer))
        .collect();
    if ty.vector.is_empty() {
        return serde_json::to_vec(&plain).expect("plain data serializes");
    }
    let vectors: Vec<_> = ty
        .vector
        .iter()
        .map(|index| {
            (
                index.id,
                &index.property,
                index.dimensions,
                index.similarity,
            )
        })
        .collect();
    serde_json::to_vec(&(plain, vectors)).expect("plain data serializes")
}

pub(crate) fn store_decl(txn: &mut Txn, ty: &NodeType) {
    txn.fulltext.checked.remove(&ty.id);
    match decl_value(ty) {
        value if value.is_empty() => txn.delete(Cf::Meta, decl_key(ty.id)),
        value => txn.put(Cf::Meta, decl_key(ty.id), value),
    }
}

pub(crate) fn job_key(tag: &[u8], id: u32) -> Vec<u8> {
    [tag, &id.to_be_bytes()].concat()
}

fn rejected(message: impl Into<String>) -> GraphError {
    GraphError::Catalog(message.into())
}

fn count(catalog: &Catalog) -> usize {
    catalog.node_types.iter().map(|ty| ty.fulltext.len()).sum()
}

/// Smallest id neither declared nor still being removed by a drop job.
pub(crate) fn allocate_id(txn: &Txn, catalog: &Catalog) -> Result<u32, StoreError> {
    let used = catalog
        .node_types
        .iter()
        .flat_map(|ty| ty.fulltext.iter().map(|index| index.id));
    free_id(txn, used.collect(), DROP_JOB)
}

/// Smallest id neither in `used` nor in a pending job tagged `drop_job`.
pub(crate) fn free_id(
    txn: &Txn,
    mut used: BTreeSet<u32>,
    drop_job: &[u8],
) -> Result<u32, StoreError> {
    txn.visit_prefix::<StoreError>(Cf::Meta, drop_job, |key, _| {
        if let Ok(id) = <[u8; 4]>::try_from(&key[drop_job.len()..]) {
            used.insert(u32::from_be_bytes(id));
        }
        Ok(())
    })?;
    (0..=u32::MAX)
        .find(|id| !used.contains(id))
        .ok_or_else(|| StoreError::Catalog("no ids left for indexes".into()))
}

fn validate_fields(fields: &[String]) -> Result<(), GraphError> {
    if fields.is_empty() {
        return Err(rejected("a full-text index needs at least one property"));
    }
    if fields.len() > MAX_FIELDS {
        return Err(rejected(format!(
            "a full-text index covers at most {MAX_FIELDS} properties"
        )));
    }
    for (position, field) in fields.iter().enumerate() {
        if fields[..position].contains(field) {
            return Err(rejected(format!(
                "duplicate property {field} in a full-text index"
            )));
        }
    }
    for field in fields {
        if field.to_ascii_lowercase().starts_with("acl_") {
            return Err(GraphError::ReservedProperty(field.clone()));
        }
        if field == "entity_id" {
            return Err(rejected("entity_id cannot be in a full-text index"));
        }
    }
    Ok(())
}

/// Validate and add a `Populating` declaration plus its build job. The caller
/// stores the catalog.
fn declare(
    txn: &mut Txn,
    catalog: &mut Catalog,
    label: &str,
    index: FulltextIndex,
) -> Result<(), GraphError> {
    validate_fields(&index.fields)?;
    if count(catalog) >= MAX_INDEXES {
        return Err(rejected(format!(
            "a graph has at most {MAX_INDEXES} full-text indexes"
        )));
    }
    let id = allocate_id(txn, catalog)?;
    let ty = catalog
        .node_types
        .iter_mut()
        .find(|ty| ty.label == label)
        .ok_or_else(|| GraphError::UnknownLabel(label.into()))?;
    stage_create(txn, id, index.fields.len());
    ty.fulltext.push(FulltextIndex { id, ..index });
    store_decl(txn, ty);
    txn.put(Cf::Meta, job_key(BUILD_JOB, id), Vec::new());
    Ok(())
}

/// Remove a declaration and queue its key cleanup. The caller stores the catalog.
fn remove(txn: &mut Txn, catalog: &mut Catalog, name: &str) -> bool {
    for ty in &mut catalog.node_types {
        if let Some(position) = ty.fulltext.iter().position(|index| index.name == name) {
            let id = ty.fulltext.remove(position).id;
            store_decl(txn, ty);
            stage_drop(txn, id);
            txn.delete(Cf::Meta, job_key(BUILD_JOB, id));
            txn.put(Cf::Meta, job_key(DROP_JOB, id), Vec::new());
            return true;
        }
    }
    false
}

/// `CREATE FULLTEXT INDEX`: one catalog rewrite declaring the index populating.
pub fn create_fulltext_index(
    txn: &mut Txn,
    label: &str,
    name: &str,
    fields: &[String],
    analyzer: Analyzer,
    if_not_exists: bool,
) -> Result<(), GraphError> {
    let mut catalog = catalog::load(txn)?;
    if catalog.node_type(label).is_none() {
        return Err(GraphError::UnknownLabel(label.into()));
    }
    if name.is_empty() {
        return Err(rejected("index name must not be empty"));
    }
    if index_name_exists(&catalog, name) {
        return match if_not_exists {
            true => Ok(()),
            false => Err(rejected(format!("an index named {name} already exists"))),
        };
    }
    let index = FulltextIndex {
        id: 0,
        name: name.into(),
        fields: fields.to_vec(),
        analyzer,
        state: FulltextState::Populating,
        ontology: false,
    };
    declare(txn, &mut catalog, label, index)?;
    store_next(txn, &mut catalog)
}

/// `DROP INDEX name` for a full-text index; false when no such index exists.
pub(crate) fn drop_by_name(
    txn: &mut Txn,
    catalog: &mut Catalog,
    name: &str,
) -> Result<bool, GraphError> {
    if !remove(txn, catalog, name) {
        return Ok(false);
    }
    store_next(txn, catalog)?;
    Ok(true)
}

/// Bring each mapped label's `fulltext_<Label>` in line with its
/// `fulltext_fields` (union over the label's specs, first-appearance order).
/// Indexes created by DDL are left alone. The caller stores `next`.
pub(crate) fn reconcile_ontology(
    txn: &mut Txn,
    mapping: &GraphMapping,
    next: &mut Catalog,
) -> Result<(), GraphError> {
    let mut labels: Vec<&str> = Vec::new();
    for spec in &mapping.nodes {
        if !labels.contains(&spec.label.as_str()) {
            labels.push(&spec.label);
        }
    }
    for label in labels {
        let mut fields: Vec<String> = Vec::new();
        for spec in mapping.nodes.iter().filter(|spec| spec.label == label) {
            for field in &spec.fulltext_fields {
                if !fields.contains(field) {
                    fields.push(field.clone());
                }
            }
        }
        let current = next
            .node_type(label)
            .and_then(|ty| ty.fulltext.iter().find(|index| index.ontology))
            .map(|index| (index.name.clone(), index.fields.clone()));
        if current
            .as_ref()
            .map(|(_, fields)| fields.as_slice())
            .unwrap_or_default()
            == fields
        {
            continue;
        }
        if let Some((name, _)) = current {
            remove(txn, next, &name);
        }
        if fields.is_empty() {
            continue;
        }
        let name = format!("fulltext_{label}");
        if index_name_exists(next, &name) {
            return Err(rejected(format!("an index named {name} already exists")));
        }
        let index = FulltextIndex {
            id: 0,
            name,
            fields,
            analyzer: Analyzer::StandardFolding,
            state: FulltextState::Populating,
            ontology: true,
        };
        declare(txn, next, label, index)?;
    }
    Ok(())
}

/// Reserved first bytes of every full-text key in `idx`. Scalar keys start
/// with a type id below 4096, so their first byte is at most `0x0F`.
const NAMESPACE: [u8; 2] = [0xFF, b'f'];

/// True for postings and document entries.
pub fn is_fulltext_key(cf: Cf, key: &[u8]) -> bool {
    cf == Cf::Idx && key.starts_with(&NAMESPACE)
}

/// True for the full-text declaration and job keys in `meta`.
pub(crate) fn is_fulltext_meta(cf: Cf, key: &[u8]) -> bool {
    cf == Cf::Meta
        && [DECL_KEY, BUILD_JOB, DROP_JOB]
            .iter()
            .any(|tag| key.starts_with(tag))
}

/// True for postings only. They are never recorded in or checked against
/// the committer's conflict history: each one follows a document key the
/// same transaction reads for update and writes, and that key conflicts.
pub(crate) fn is_posting_key(cf: Cf, key: &[u8]) -> bool {
    is_fulltext_key(cf, key) && key.get(NAMESPACE.len() + 4) == Some(&b'p')
}

pub fn index_prefix(index: u32) -> Vec<u8> {
    [&NAMESPACE[..], &index.to_be_bytes()].concat()
}

pub fn term_prefix(index: u32, term: &str) -> Vec<u8> {
    let mut key = index_prefix(index);
    key.push(b'p');
    put_bytes(&mut key, term.as_bytes());
    key
}

/// The term of a posting key.
pub fn key_term(key: &[u8]) -> Result<String, StoreError> {
    let bytes = key.get(NAMESPACE.len() + 5..).unwrap_or_default();
    brainwire_core::keys::get_bytes(&mut &bytes[..])
        .ok()
        .and_then(|term| String::from_utf8(term).ok())
        .ok_or_else(|| StoreError::Corrupt("full-text key".into()))
}

/// What the postings of every term that starts with `start` begin with.
pub fn terms_from(index: u32, start: &str) -> Vec<u8> {
    let mut key = term_prefix(index, start);
    key.truncate(key.len() - 2); // the terminator of the term
    key
}

pub fn posting_key(index: u32, term: &str, node: NodeId) -> Vec<u8> {
    let mut key = term_prefix(index, term);
    key.extend_from_slice(&node.0.to_be_bytes());
    key
}

pub fn doc_key(index: u32, node: NodeId) -> Vec<u8> {
    let mut key = index_prefix(index);
    key.push(b'd');
    key.extend_from_slice(&node.0.to_be_bytes());
    key
}

/// The node id in the last 8 bytes of a posting or document key.
pub fn key_node(key: &[u8]) -> Result<NodeId, StoreError> {
    key.len()
        .checked_sub(8)
        .and_then(|start| <[u8; 8]>::try_from(&key[start..]).ok())
        .map(|raw| NodeId(u64::from_be_bytes(raw)))
        .ok_or_else(|| StoreError::Corrupt("full-text key".into()))
}

/// One field of a document that holds a term: term frequency and field length.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FieldHit {
    pub field: u8,
    pub tf: u32,
    pub len: u32,
}

fn get_u32(input: &mut &[u8]) -> Result<u32, StoreError> {
    u32::try_from(get_varint(input)?).map_err(|_| StoreError::Corrupt("full-text varint".into()))
}

fn get_field(input: &mut &[u8]) -> Result<u8, StoreError> {
    let (&field, rest) = input.split_first().ok_or(CodecError::Truncated)?;
    *input = rest;
    Ok(field)
}

pub fn encode_posting(hits: &[FieldHit]) -> Vec<u8> {
    let mut out = Vec::with_capacity(hits.len() * 4);
    for hit in hits {
        out.push(hit.field);
        put_varint(&mut out, hit.tf.into());
        put_varint(&mut out, hit.len.into());
    }
    out
}

pub fn decode_posting(mut bytes: &[u8]) -> Result<Vec<FieldHit>, StoreError> {
    let mut hits = Vec::new();
    while !bytes.is_empty() {
        let field = get_field(&mut bytes)?;
        let tf = get_u32(&mut bytes)?;
        let len = get_u32(&mut bytes)?;
        hits.push(FieldHit { field, tf, len });
    }
    Ok(hits)
}

/// A document entry: the per-field lengths of fields with a kept token, and
/// whether a limit cut the text (owner decision 5: flagged, never refused).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DocEntry {
    pub truncated: bool,
    pub lengths: Vec<(u8, u32)>,
}

pub fn encode_doc(entry: &DocEntry) -> Vec<u8> {
    let mut out = vec![u8::from(entry.truncated)];
    for &(field, len) in &entry.lengths {
        out.push(field);
        put_varint(&mut out, len.into());
    }
    out
}

pub fn decode_doc(bytes: &[u8]) -> Result<DocEntry, StoreError> {
    let (&flags, mut rest) = bytes.split_first().ok_or(CodecError::Truncated)?;
    if flags > 1 {
        return Err(StoreError::Corrupt("full-text document flags".into()));
    }
    let mut lengths = Vec::new();
    while !rest.is_empty() {
        let field = get_field(&mut rest)?;
        lengths.push((field, get_u32(&mut rest)?));
    }
    Ok(DocEntry {
        truncated: flags == 1,
        lengths,
    })
}

/// What one node contributes to one index.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Document {
    pub entry: DocEntry,
    pub postings: BTreeMap<String, Vec<FieldHit>>,
}

/// Analyze the index's fields of `row`. Only string values count. A field's
/// length is its kept tokens, at most `MAX_FIELD_TOKENS`; the first
/// `MAX_DOC_TERMS` distinct terms (first occurrence, fields in declaration
/// order) get postings, later ones only count in the length. Either cut sets
/// `truncated`. `None` when no token is kept.
pub fn analyze_document(index: &FulltextIndex, ty: &NodeType, row: &Row) -> Option<Document> {
    let mut entry = DocEntry::default();
    // Term -> slot; per slot its hits so far and (field + 1, tf) in the field
    // being read, so one hash lookup per token does all the counting.
    let mut slots: std::collections::HashMap<String, usize> = Default::default();
    let mut hits: Vec<Vec<FieldHit>> = Vec::new();
    let mut current: Vec<(usize, u32)> = Vec::new();
    let mut touched: Vec<usize> = Vec::new();
    for (position, name) in index.fields.iter().enumerate() {
        let Some(Value::Str(text)) = crate::graph::property_value(row, ty, name) else {
            continue;
        };
        let field = position as u8;
        let mut len = 0u32;
        touched.clear();
        for token in tokens(index.analyzer, text) {
            if len as usize == MAX_FIELD_TOKENS {
                entry.truncated = true;
                break;
            }
            len += 1;
            let slot = match slots.get(token.as_str()) {
                Some(&slot) => slot,
                None if slots.len() < MAX_DOC_TERMS => {
                    slots.insert(token, hits.len());
                    hits.push(Vec::new());
                    current.push((0, 0));
                    hits.len() - 1
                }
                None => {
                    entry.truncated = true;
                    continue;
                }
            };
            let state = &mut current[slot];
            if state.0 != position + 1 {
                *state = (position + 1, 0);
                touched.push(slot);
            }
            state.1 += 1;
        }
        if len == 0 {
            continue;
        }
        entry.lengths.push((field, len));
        for &slot in &touched {
            hits[slot].push(FieldHit {
                field,
                tf: current[slot].1,
                len,
            });
        }
    }
    let postings = slots
        .into_iter()
        .map(|(term, slot)| (term, std::mem::take(&mut hits[slot])))
        .collect();
    (!entry.lengths.is_empty()).then_some(Document { entry, postings })
}

/// Keep every full-text index of `ty` (populating ones too) exact for a node
/// whose row goes from `old` to `new` (`Row::default()` for absent). An index
/// none of whose string fields changed writes nothing. The old document's postings
/// are removed only when its entry exists: a populating index may not have
/// reached this node yet, and then the build writes it later.
pub(crate) fn maintain(
    txn: &mut Txn,
    ty: &NodeType,
    id: NodeId,
    old: &Row,
    new: &Row,
) -> Result<(), GraphError> {
    use crate::graph::property_value;
    check_declarations(txn, ty)?;
    for index in &ty.fulltext {
        let text = |row, field: &String| match property_value(row, ty, field) {
            Some(Value::Str(text)) => Some(text),
            _ => None,
        };
        if index
            .fields
            .iter()
            .all(|field| text(old, field) == text(new, field))
        {
            continue;
        }
        let entry_key = doc_key(index.id, id);
        // For update: the online build writes this key without the node
        // row, so it is what makes a build batch and this writer conflict.
        let old_entry = txn
            .get_for_update(Cf::Idx, &entry_key)?
            .map(|bytes| decode_doc(&bytes))
            .transpose()?;
        let existed = old_entry.is_some();
        if existed {
            for term in analyze_document(index, ty, old)
                .into_iter()
                .flat_map(|doc| doc.postings.into_keys())
            {
                txn.delete(Cf::Idx, posting_key(index.id, &term, id));
            }
        }
        let new_doc = analyze_document(index, ty, new);
        stage_doc_change(
            txn,
            index.id,
            old_entry.as_ref(),
            new_doc.as_ref().map(|doc| &doc.entry),
        );
        match new_doc {
            Some(doc) => {
                for (term, hits) in &doc.postings {
                    txn.put(
                        Cf::Idx,
                        posting_key(index.id, term, id),
                        encode_posting(hits),
                    );
                }
                txn.put(Cf::Idx, entry_key, encode_doc(&doc.entry));
            }
            None if existed => txn.delete(Cf::Idx, entry_key),
            None => {}
        }
    }
    Ok(())
}

/// The writer's full-text declarations of `ty` must be the transaction's
/// own. A writer holding an older catalog could otherwise put keys under an
/// id that a drop freed and a new index reused, or skip an index it does not
/// know. Reading the label's declaration key for update also makes a change
/// to them that commits after this transaction began conflict at commit.
/// State is not encoded: populating and ready indexes are maintained alike.
///
/// The first check of a label reads the key (and records the dependency);
/// later ones compare against the value memoized in the transaction, which
/// `store_decl` invalidates, so a plain bulk load pays one read per label.
fn check_declarations(txn: &mut Txn, ty: &NodeType) -> Result<(), GraphError> {
    let expected = decl_value(ty);
    let stale = || GraphError::Catalog("catalog changed; reload catalog".into());
    if let Some(current) = txn.fulltext.checked.get(&ty.id) {
        return (*current == expected).then_some(()).ok_or_else(stale);
    }
    let current = txn
        .get_for_update(Cf::Meta, &decl_key(ty.id))?
        .unwrap_or_default();
    if current != expected {
        return Err(stale());
    }
    txn.fulltext.checked.insert(ty.id, current);
    Ok(())
}

/// Nodes one build batch reads at most, and the posting keys after which
/// it stops (§8).
const BUILD_NODES: usize = 1024;
const BUILD_POSTINGS: usize = 262_144;
/// Rows per analysis thread in one wave of a build batch.
const WAVE_ROWS: usize = 16;

/// A build job value: the last node handled (8 bytes) and the highest
/// population percent reported so far (1 byte). Empty before the first batch.
pub(crate) fn job_cursor(value: &[u8]) -> Result<Option<(NodeId, u8)>, StoreError> {
    if value.is_empty() {
        return Ok(None);
    }
    let node = node_id_value(value.get(..8).unwrap_or(value))?;
    Ok(Some((node, value.get(8).copied().unwrap_or(0))))
}

/// `cursor`'s share of the label's id counter, at most 99. The counter is
/// the end of the last reserved id block, not the nodes in use, so it can
/// grow while the cursor stands still; callers keep the highest value seen.
pub(crate) fn live_percent(txn: &Txn, ty: TypeId, cursor: NodeId) -> Result<u8, StoreError> {
    let counter = match txn.get(Cf::Meta, &crate::alloc::node_counter_key(ty))? {
        Some(bytes) => u64::from_be_bytes(
            bytes
                .as_slice()
                .try_into()
                .map_err(|_| StoreError::Corrupt("id counter".into()))?,
        ),
        None => 0,
    };
    if counter == 0 {
        return Ok(0);
    }
    Ok((u128::from(cursor.seq()) * 100 / u128::from(counter)).min(99) as u8)
}

pub(crate) fn job_id(job: &[u8], tag: &[u8]) -> Result<u32, StoreError> {
    <[u8; 4]>::try_from(&job[tag.len()..])
        .map(u32::from_be_bytes)
        .map_err(|_| StoreError::Corrupt("full-text job key".into()))
}

/// One batch of a `fulltext-build/<id>` job: index the next nodes of the
/// label after the cursor kept in the job value. Every node and its document
/// key are read for update, so a writer of the same node that commits first
/// makes this batch conflict; the driver retries it. A node that already has
/// a document entry was maintained by a writer and is skipped. The last
/// batch marks the index ready and deletes the job.
#[doc(hidden)]
pub fn build_batch(txn: &mut Txn, job: &[u8]) -> Result<(), GraphError> {
    let cursor = txn.get_for_update(Cf::Meta, job)?;
    let id = job_id(job, BUILD_JOB)?;
    let mut catalog = catalog::load(txn)?;
    let found = catalog.node_types.iter().find_map(|ty| {
        ty.fulltext
            .iter()
            .find(|index| index.id == id && index.state == FulltextState::Populating)
            .map(|index| (ty.clone(), index.clone()))
    });
    let Some((ty, index)) = found else {
        txn.delete(Cf::Meta, job.to_vec());
        return Ok(());
    };
    // Partition 0 is the only partition the id allocator issues.
    let (lo, hi) = NodeId::type_range(0, ty.id)?;
    let cursor = job_cursor(cursor.as_deref().unwrap_or_default())?;
    let start = cursor.map_or(lo.0, |(last, _)| last.0 + 1);
    let keys = take_keys(BUILD_NODES, |visit| {
        txn.visit_range(
            Cf::Node,
            &start.to_be_bytes(),
            &(hi.0 + 1).to_be_bytes(),
            |key, _| visit(key),
        )
    })?;
    // In waves of a few rows per thread: read each node and its document key
    // for update, in key order; analyze the wave in parallel (the analysis is
    // pure and most of a batch's CPU); stage in key order up to the posting
    // budget, and read nothing after the wave that reaches it.
    let threads = txn.database().build_threads.max(1);
    let mut splitters = None;
    let mut ranges: Vec<Vec<Postings>> = Vec::new();
    let mut postings = 0;
    let mut last = keys.last();
    let mut cut = None;
    for (wave, chunk) in keys.chunks(threads * WAVE_ROWS).enumerate() {
        let mut pending = Vec::new();
        for (offset, key) in chunk.iter().enumerate() {
            let node = node_id_value(key)?;
            let Some(bytes) = txn.get_for_update(Cf::Node, key)? else {
                continue;
            };
            if txn.get_for_update(Cf::Idx, &doc_key(id, node))?.is_some() {
                continue;
            }
            pending.push((
                wave * threads * WAVE_ROWS + offset,
                node,
                decode_node(&bytes)?.1,
            ));
        }
        #[cfg(test)]
        tests::BUILD_ROWS.with(|rows| rows.set(rows.get() + pending.len()));
        let splitters =
            splitters.get_or_insert_with(|| sample_splitters(&index, &ty, &pending, threads));
        let (entries, wave_ranges) = analyze_parallel(&index, &ty, &pending, splitters, threads);
        ranges.resize_with(wave_ranges.len(), Vec::new);
        for (range, parts) in ranges.iter_mut().zip(wave_ranges) {
            range.extend(parts);
        }
        for ((position, node, _), entry) in pending.iter().zip(entries) {
            let Some((entry, count)) = entry else {
                continue;
            };
            postings += count;
            stage_doc_change(txn, id, None, Some(&entry));
            txn.put(Cf::Idx, doc_key(id, *node), encode_doc(&entry));
            if postings >= BUILD_POSTINGS {
                last = Some(&keys[*position]);
                cut = Some(*node);
                break;
            }
        }
        if cut.is_some() {
            break;
        }
    }
    // Already in key order, so the commit's sort only confirms it.
    for (key, value) in sort_ranges(ranges, cut).into_iter().flatten() {
        txn.put_posting(key, value);
    }
    match last {
        Some(last) if keys.len() == BUILD_NODES || postings >= BUILD_POSTINGS => {
            let seen = cursor.map_or(0, |(_, seen)| seen);
            let percent = live_percent(txn, ty.id, node_id_value(last)?)?.max(seen);
            txn.put(Cf::Meta, job.to_vec(), [&last[..], &[percent]].concat());
        }
        _ => {
            for declared in catalog
                .node_types
                .iter_mut()
                .flat_map(|ty| &mut ty.fulltext)
            {
                if declared.id == id {
                    declared.state = FulltextState::Ready;
                }
            }
            // Same schema, so the version stays.
            catalog::store(txn, &catalog)?;
            txn.delete(Cf::Meta, job.to_vec());
        }
    }
    Ok(())
}

/// Encoded postings: (key, value), the node id in the key's last 8 bytes.
type Postings = Vec<(Vec<u8>, Vec<u8>)>;

/// Run `work` once on each of `threads` threads, this one included; results
/// in order.
fn on_threads<T: Send>(threads: usize, work: impl Fn(usize) -> T + Sync) -> Vec<T> {
    std::thread::scope(|scope| {
        let work = &work;
        let spawned: Vec<_> = (1..threads)
            .map(|n| brainwire_core::threads::spawn_scoped(scope, move || work(n)))
            .collect();
        let mut out = vec![work(0)];
        out.extend(spawned.into_iter().enumerate().map(|(n, worker)| {
            match worker {
                Ok(worker) => worker.join().expect("full-text build worker panicked"),
                // The system gave no thread: slower, but the same.
                Err(_) => work(n + 1),
            }
        }));
        out
    })
}

/// Key-range boundaries for `threads` ranges: quantiles of the posting keys
/// of the first 16 rows. Used for a whole batch; balance only, not order.
fn sample_splitters(
    index: &FulltextIndex,
    ty: &NodeType,
    rows: &[(usize, NodeId, Row)],
    threads: usize,
) -> Vec<Vec<u8>> {
    let mut sample: Vec<Vec<u8>> = rows
        .iter()
        .take(16)
        .filter_map(|(_, node, row)| Some((node, analyze_document(index, ty, row)?)))
        .flat_map(|(node, doc)| {
            doc.postings
                .into_keys()
                .map(move |term| posting_key(index.id, &term, *node))
        })
        .collect();
    sample.sort_unstable();
    (1..threads)
        .filter_map(|n| sample.get(n * sample.len() / threads).cloned())
        .collect()
}

/// The parallel half of a build wave. Analyzes and encodes `rows` on
/// `threads` threads pulling small chunks, each posting dropped into the key
/// range `splitters` assign it. Returns each row's entry and posting count,
/// in order, and the postings by key range, so `sort_ranges` can sort the
/// ranges in parallel too.
#[allow(clippy::type_complexity)]
fn analyze_parallel(
    index: &FulltextIndex,
    ty: &NodeType,
    rows: &[(usize, NodeId, Row)],
    splitters: &[Vec<u8>],
    threads: usize,
) -> (Vec<Option<(DocEntry, usize)>>, Vec<Vec<Postings>>) {
    const CHUNK: usize = 4;
    let next = std::sync::atomic::AtomicUsize::new(0);
    let parts = on_threads(threads, |_| {
        let mut entries = Vec::new();
        let mut ranges: Vec<Postings> = vec![Vec::new(); splitters.len() + 1];
        loop {
            let start = next.fetch_add(CHUNK, std::sync::atomic::Ordering::Relaxed);
            if start >= rows.len() {
                break;
            }
            for (offset, (_, node, row)) in rows[start..].iter().take(CHUNK).enumerate() {
                let entry = analyze_document(index, ty, row).map(|doc| {
                    for (term, hits) in &doc.postings {
                        let key = posting_key(index.id, term, *node);
                        let range = splitters.partition_point(|split| *split <= key);
                        ranges[range].push((key, encode_posting(hits)));
                    }
                    (doc.entry, doc.postings.len())
                });
                entries.push((start + offset, entry));
            }
        }
        (entries, ranges)
    });
    let mut entries: Vec<Option<(DocEntry, usize)>> = vec![None; rows.len()];
    let mut ranges: Vec<Vec<Postings>> = vec![Vec::new(); splitters.len() + 1];
    for (part, part_ranges) in parts {
        for (position, entry) in part {
            entries[position] = entry;
        }
        for (range, postings) in ranges.iter_mut().zip(part_ranges) {
            range.push(postings);
        }
    }
    (entries, ranges)
}

/// Each key range's postings of nodes up to `cut` (all for `None`), sorted
/// in parallel: concatenated in range order they are one sorted run.
fn sort_ranges(ranges: Vec<Vec<Postings>>, cut: Option<NodeId>) -> Vec<Postings> {
    if ranges.is_empty() {
        return Vec::new();
    }
    let ranges: Vec<_> = ranges.into_iter().map(std::sync::Mutex::new).collect();
    on_threads(ranges.len(), |n| {
        let parts = std::mem::take(
            &mut *ranges[n]
                .lock()
                .expect("full-text build worker panicked holding a range"),
        );
        let mut range: Postings = parts.into_iter().flatten().collect();
        if let Some(cut) = cut {
            range.retain(|(key, _)| key_node(key).is_ok_and(|node| node <= cut));
        }
        range.sort_unstable();
        range
    })
}

/// A `fulltext-drop/<id>` job, in one step: a range tombstone over the id's
/// keys. Nothing writes under a dropped id: `allocate_id` skips it while this
/// job exists, a writer holding the old catalog conflicts on its label's
/// declaration key, and a build batch of the id conflicts on its deleted
/// build job. Cluster graphs refuse full-text, so no replica applies it, and
/// a native checkpoint carries the tombstone.
pub(crate) fn drop_job(txn: &mut Txn, job: &[u8]) -> Result<(), GraphError> {
    txn.get_for_update(Cf::Meta, job)?;
    let prefix = index_prefix(job_id(job, DROP_JOB)?);
    let end = crate::txn::prefix_end(&prefix).expect("the prefix starts below 0xFF 0xFF");
    txn.delete_index_range(Cf::Idx, prefix, end);
    txn.delete(Cf::Meta, job.to_vec());
    Ok(())
}

/// Build progress: 100 when ready, 0 before the first batch, else the
/// cursor's share of the label's id counter (the end of the reserved id
/// block), at most 99 and never below the highest value already reported.
pub fn population_percent(
    txn: &Txn,
    ty: &NodeType,
    index: &FulltextIndex,
) -> Result<u8, StoreError> {
    if index.state == FulltextState::Ready {
        return Ok(100);
    }
    build_percent(txn, ty.id, &job_key(BUILD_JOB, index.id))
}

pub(crate) fn build_percent(txn: &Txn, ty: TypeId, job: &[u8]) -> Result<u8, StoreError> {
    let value = txn.get(Cf::Meta, job)?.unwrap_or_default();
    match job_cursor(&value)? {
        Some((last, seen)) => Ok(live_percent(txn, ty, last)?.max(seen)),
        None => Ok(0),
    }
}

/// What `audit` checked.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuditReport {
    pub indexes: usize,
    pub documents: u64,
}

/// Recompute every ready index from the rows and compare it exactly with the
/// stored keys and values and with the in-memory statistics. Each expected
/// key is read back by point lookup; the stored key count equal to the
/// expected one then rules out extra keys.
pub fn audit(db: &Database) -> Result<AuditReport, String> {
    // Statistics equal on both sides of the snapshot: no commit changed them.
    let (txn, table) = loop {
        let before = db.fulltext.read().clone();
        let txn = db.begin();
        if *db.fulltext.read() == before {
            break (txn, before);
        }
    };
    let catalog: Option<Catalog> = txn
        .get(Cf::Meta, CATALOG_KEY)
        .and_then(|bytes| {
            bytes
                .map(|bytes| serde_json::from_slice(&bytes).map_err(catalog_error))
                .transpose()
        })
        .map_err(|e| e.to_string())?;
    let mut report = AuditReport {
        indexes: 0,
        documents: 0,
    };
    for ty in catalog.iter().flat_map(|catalog| &catalog.node_types) {
        for index in &ty.fulltext {
            // A populating index is complete only up to its build cursor, so
            // its keys cannot be checked against the rows; its statistics
            // still count exactly its document entries.
            let stats = match index.state {
                FulltextState::Ready => audit_index(&txn, ty, index),
                FulltextState::Populating => recount(&txn, index).map_err(GraphError::from),
            }
            .map_err(|e| format!("full-text index {}: {e}", index.name))?;
            let persisted = txn
                .get(Cf::Meta, &stats_key(index.id))
                .map_err(|e| e.to_string())?
                .as_deref()
                .and_then(decode_stats);
            if persisted.as_ref() != Some(&stats) {
                return Err(format!(
                    "full-text index {}: statistics persisted {persisted:?}, recomputed {stats:?}",
                    index.name
                ));
            }
            if table.get(&index.id) != Some(&stats) {
                return Err(format!(
                    "full-text index {}: statistics in memory {:?}, recomputed {stats:?}",
                    index.name,
                    table.get(&index.id)
                ));
            }
            if index.state == FulltextState::Ready {
                report.indexes += 1;
                report.documents += stats.documents;
            }
        }
    }
    Ok(report)
}

fn audit_index(txn: &Txn, ty: &NodeType, index: &FulltextIndex) -> Result<IndexStats, GraphError> {
    let mismatch = |key: &[u8]| GraphError::Catalog(format!("missing or wrong key {key:02x?}"));
    let mut stats = IndexStats::sized(index.fields.len());
    let mut expected = 0u64;
    // Partition 0 is the only partition the id allocator issues.
    let (lo, hi) = NodeId::type_range(0, ty.id)?;
    txn.visit_range::<GraphError>(
        Cf::Node,
        &lo.0.to_be_bytes(),
        &(hi.0 + 1).to_be_bytes(),
        |key, bytes| {
            let node = node_id_value(key)?;
            let (_, row) = decode_node(bytes)?;
            let Some(doc) = analyze_document(index, ty, &row) else {
                return Ok(());
            };
            let wanted = doc
                .postings
                .iter()
                .map(|(term, hits)| (posting_key(index.id, term, node), encode_posting(hits)))
                .chain([(doc_key(index.id, node), encode_doc(&doc.entry))]);
            for (key, value) in wanted {
                if txn.get(Cf::Idx, &key)?.as_ref() != Some(&value) {
                    return Err(mismatch(&key));
                }
                expected += 1;
            }
            let mut change = Change::default();
            change.entry(&doc.entry, 1);
            stats.add(&change);
            Ok(())
        },
    )?;
    let mut stored = 0u64;
    txn.visit_prefix::<StoreError>(Cf::Idx, &index_prefix(index.id), |_, _| {
        stored += 1;
        Ok(())
    })?;
    if stored != expected {
        return Err(GraphError::Catalog(format!(
            "{stored} stored keys, {expected} expected"
        )));
    }
    Ok(stats)
}

/// Corpus totals of one index (§2 Statistics). `fields` is by field position.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct IndexStats {
    pub documents: u64,
    pub truncated: u64,
    pub fields: Vec<FieldStats>,
}

/// Documents with a kept token in one field, and the sum of their lengths.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FieldStats {
    pub documents: u64,
    pub length: u64,
}

impl IndexStats {
    fn sized(fields: usize) -> IndexStats {
        IndexStats {
            fields: vec![FieldStats::default(); fields],
            ..IndexStats::default()
        }
    }

    /// False when a total would go negative (and saturated at 0 instead).
    /// A committed delta is exact, so that is a bug there; a transaction's
    /// own view can dip below 0 when a newer commit already removed the
    /// documents it removes, and that transaction then conflicts.
    fn add(&mut self, change: &Change) -> bool {
        let mut exact = true;
        let mut add = |total: &mut u64, delta: i64| {
            exact &= total.checked_add_signed(delta).is_some();
            *total = total.saturating_add_signed(delta);
        };
        add(&mut self.documents, change.documents);
        add(&mut self.truncated, change.truncated);
        if self.fields.len() < change.fields.len() {
            self.fields
                .resize(change.fields.len(), FieldStats::default());
        }
        for (field, &(documents, length)) in self.fields.iter_mut().zip(&change.fields) {
            add(&mut field.documents, documents);
            add(&mut field.length, length);
        }
        exact
    }
}

/// Signed per-index counts a transaction contributes.
#[derive(Clone, Debug, Default)]
struct Change {
    documents: i64,
    truncated: i64,
    /// `(documents, length)` by field position.
    fields: Vec<(i64, i64)>,
}

impl Change {
    fn entry(&mut self, entry: &DocEntry, sign: i64) {
        self.documents += sign;
        self.truncated += sign * i64::from(entry.truncated);
        for &(field, len) in &entry.lengths {
            let field = usize::from(field);
            if self.fields.len() <= field {
                self.fields.resize(field + 1, (0, 0));
            }
            self.fields[field].0 += sign;
            self.fields[field].1 += sign * i64::from(len);
        }
    }
}

/// A transaction's staged statistics: applied by the committer after a
/// successful write while it holds its lock, discarded otherwise.
#[derive(Debug, Default)]
pub(crate) struct Delta {
    /// Indexes declared by this transaction, with their field counts.
    created: BTreeMap<u32, usize>,
    changes: BTreeMap<u32, Change>,
    dropped: BTreeSet<u32>,
    /// Labels whose declaration key this transaction already read, with the
    /// value read (see `check_declarations`). Not statistics: never applied.
    checked: BTreeMap<TypeId, Vec<u8>>,
}

impl Delta {
    /// No statistics to persist or apply.
    pub(crate) fn is_empty(&self) -> bool {
        self.created.is_empty() && self.changes.is_empty() && self.dropped.is_empty()
    }
}

/// Committed statistics of every declared index. Written only under the
/// committer lock. A delta for an index absent here (dropped, or written by
/// a transaction holding an outdated catalog) is ignored, so a dropped id
/// cannot come back with partial counts.
#[derive(Debug, Default)]
pub(crate) struct StatsTable(std::sync::RwLock<BTreeMap<u32, IndexStats>>);

impl StatsTable {
    fn read(&self) -> std::sync::RwLockReadGuard<'_, BTreeMap<u32, IndexStats>> {
        self.0
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn write(&self) -> std::sync::RwLockWriteGuard<'_, BTreeMap<u32, IndexStats>> {
        self.0
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Stage into the commit's write batch the statistics this delta leaves
    /// behind, so they become durable atomically with the keys they count.
    /// Caller holds the committer lock (the table cannot move until `apply`).
    ///
    /// Why this design: the committer is the only place that already
    /// serializes every write and knows the committed totals, so the stats
    /// keys cost no read and are kept out of `Txn::writes`, hence out of the
    /// conflict history: writers of different nodes never conflict on them.
    /// A merge operator would need a custom RocksDB operator and still a
    /// recount to validate it; a periodic snapshot would need a replay log.
    pub(crate) fn persist(
        &self,
        delta: &Delta,
        batch: &mut rocksdb::WriteBatch,
        meta: &impl rocksdb::AsColumnFamilyRef,
    ) {
        let ids: BTreeSet<u32> = delta
            .created
            .keys()
            .chain(delta.changes.keys())
            .chain(&delta.dropped)
            .copied()
            .collect();
        if ids.is_empty() {
            return;
        }
        let mut touched: BTreeMap<u32, IndexStats> = {
            let table = self.read();
            ids.iter()
                .filter_map(|id| table.get(id).map(|stats| (*id, stats.clone())))
                .collect()
        };
        let exact = apply_delta(&mut touched, delta);
        debug_assert!(exact, "a committed full-text delta drove a total negative");
        for id in ids {
            match touched.get(&id) {
                Some(stats) => batch.put_cf(meta, stats_key(id), encode_stats(stats)),
                None if delta.dropped.contains(&id) => batch.delete_cf(meta, stats_key(id)),
                None => {}
            }
        }
    }

    /// Caller holds the committer lock and has made the transaction durable.
    pub(crate) fn apply(&self, delta: &Delta) {
        if delta.is_empty() {
            return;
        }
        let mut table = self.write();
        apply_delta(&mut table, delta);
    }
}

/// False when a total went negative (see `IndexStats::add`).
fn apply_delta(table: &mut BTreeMap<u32, IndexStats>, delta: &Delta) -> bool {
    for (&id, &fields) in &delta.created {
        table.entry(id).or_insert_with(|| IndexStats::sized(fields));
    }
    let mut exact = true;
    for (id, change) in &delta.changes {
        if let Some(stats) = table.get_mut(id) {
            exact &= stats.add(change);
        }
    }
    for id in &delta.dropped {
        table.remove(id);
    }
    exact
}

/// Stage one document's change: `old` and `new` are the committed and the
/// written entries (`None` for absent). The caller has read `old` for update.
pub(crate) fn stage_doc_change(
    txn: &mut Txn,
    index: u32,
    old: Option<&DocEntry>,
    new: Option<&DocEntry>,
) {
    if old == new {
        return;
    }
    let change = txn.fulltext.changes.entry(index).or_default();
    if let Some(old) = old {
        change.entry(old, -1);
    }
    if let Some(new) = new {
        change.entry(new, 1);
    }
}

pub(crate) fn stage_create(txn: &mut Txn, index: u32, fields: usize) {
    txn.fulltext.created.insert(index, fields);
}

pub(crate) fn stage_drop(txn: &mut Txn, index: u32) {
    txn.fulltext.dropped.insert(index);
}

fn count_entry(stats: &mut IndexStats, value: &[u8]) -> Result<(), StoreError> {
    let mut change = Change::default();
    change.entry(&decode_doc(value)?, 1);
    stats.add(&change);
    Ok(())
}

/// Statistics of `index` counted from its document entries in `txn`'s view
/// (snapshot plus staged writes). The reference the in-memory table must equal.
pub fn recount(txn: &Txn, index: &FulltextIndex) -> Result<IndexStats, StoreError> {
    let mut stats = IndexStats::sized(index.fields.len());
    let mut prefix = index_prefix(index.id);
    prefix.push(b'd');
    txn.visit_prefix::<StoreError>(Cf::Idx, &prefix, |_, value| count_entry(&mut stats, value))?;
    Ok(stats)
}

/// Per index: its persisted statistics, written by the committer in the
/// batch of every commit that changes them (`StatsTable::persist`).
pub(crate) const STATS_KEY: &[u8] = b"fulltext-stats/";
const STATS_VERSION: u8 = 1;

pub(crate) fn stats_key(index: u32) -> Vec<u8> {
    [STATS_KEY, &index.to_be_bytes()].concat()
}

/// True for the persisted statistics, which only the committer writes.
pub(crate) fn is_stats_key(cf: Cf, key: &[u8]) -> bool {
    cf == Cf::Meta && key.starts_with(STATS_KEY)
}

fn encode_stats(stats: &IndexStats) -> Vec<u8> {
    let mut out = vec![STATS_VERSION];
    put_varint(&mut out, stats.documents);
    put_varint(&mut out, stats.truncated);
    put_varint(&mut out, stats.fields.len() as u64);
    for field in &stats.fields {
        put_varint(&mut out, field.documents);
        put_varint(&mut out, field.length);
    }
    out
}

/// `None` for anything but a complete current-version encoding.
fn decode_stats(bytes: &[u8]) -> Option<IndexStats> {
    let (&STATS_VERSION, mut rest) = bytes.split_first()? else {
        return None;
    };
    let mut next = || get_varint(&mut rest).ok();
    let documents = next()?;
    let truncated = next()?;
    let fields = (0..next()?)
        .map(|_| {
            Some(FieldStats {
                documents: next()?,
                length: next()?,
            })
        })
        .collect::<Option<Vec<_>>>()?;
    rest.is_empty().then_some(IndexStats {
        documents,
        truncated,
        fields,
    })
}

/// Load the table from the persisted statistics, O(indexes). An index whose
/// statistics are missing or unreadable (a store written before they were
/// persisted) is recounted from its document entries. Recounted values are
/// persisted. Runs under the committer lock throughout, so no commit lands in
/// between.
pub(crate) fn rebuild(db: &Database) -> Result<(), StoreError> {
    db.committer.exclusive(|| {
        let snapshot = db.db.snapshot();
        let meta = db.cf(Cf::Meta.name())?;
        let catalog: Option<Catalog> = snapshot
            .get_cf(&meta, crate::graph::CATALOG_KEY)?
            .map(|bytes| serde_json::from_slice(&bytes))
            .transpose()
            .map_err(|error| StoreError::Corrupt(format!("catalog: {error}")))?;
        let mut table = BTreeMap::new();
        let mut batch = rocksdb::WriteBatch::default();
        for index in catalog
            .iter()
            .flat_map(|c| &c.node_types)
            .flat_map(|ty| &ty.fulltext)
        {
            let persisted = snapshot
                .get_cf(&meta, stats_key(index.id))?
                .and_then(|bytes| decode_stats(&bytes))
                .filter(|stats| stats.fields.len() == index.fields.len());
            let stats = match persisted {
                Some(stats) => stats,
                None => {
                    let stats = count_snapshot(db, &snapshot, index)?;
                    batch.put_cf(&meta, stats_key(index.id), encode_stats(&stats));
                    stats
                }
            };
            table.insert(index.id, stats);
        }
        // Statistics of ids no longer declared.
        let mut iter = snapshot.raw_iterator_cf(&meta);
        iter.seek(STATS_KEY);
        while let Some(key) = iter.key().filter(|key| key.starts_with(STATS_KEY)) {
            let declared = <[u8; 4]>::try_from(&key[STATS_KEY.len()..])
                .is_ok_and(|id| table.contains_key(&u32::from_be_bytes(id)));
            if !declared {
                batch.delete_cf(&meta, key);
            }
            iter.next();
        }
        iter.status()?;
        if !batch.is_empty() {
            let mut options = rocksdb::WriteOptions::default();
            options.set_sync(true);
            db.db.write_opt(batch, &options)?;
        }
        *db.fulltext.write() = table;
        Ok(())
    })
}

fn count_snapshot(
    db: &Database,
    snapshot: &rocksdb::Snapshot<'_>,
    index: &FulltextIndex,
) -> Result<IndexStats, StoreError> {
    let mut stats = IndexStats::sized(index.fields.len());
    let mut prefix = index_prefix(index.id);
    prefix.push(b'd');
    let mut options = rocksdb::ReadOptions::default();
    if let Some(end) = crate::txn::prefix_end(&prefix) {
        options.set_iterate_upper_bound(end);
    }
    let mut iter = snapshot.raw_iterator_cf_opt(&db.cf(Cf::Idx.name())?, options);
    iter.seek(&prefix);
    while let (Some(key), Some(value)) = (iter.key(), iter.value()) {
        if !key.starts_with(&prefix) {
            break;
        }
        count_entry(&mut stats, value)?;
        iter.next();
    }
    iter.status()?;
    Ok(stats)
}

impl Database {
    /// Committed statistics of a declared index; default for any other id.
    pub fn fulltext_stats(&self, index: u32) -> IndexStats {
        self.fulltext
            .read()
            .get(&index)
            .cloned()
            .unwrap_or_default()
    }
}

impl Txn<'_> {
    /// Committed statistics plus this transaction's staged delta.
    pub fn fulltext_stats(&self, index: u32) -> IndexStats {
        let mut table = BTreeMap::new();
        if let Some(stats) = self.database().fulltext.read().get(&index) {
            table.insert(index, stats.clone());
        }
        apply_delta(&mut table, &self.fulltext);
        table.remove(&index).unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encode_decode_round_trip() {
        let hits = [
            FieldHit {
                field: 0,
                tf: 1,
                len: 3,
            },
            FieldHit {
                field: 15,
                tf: u32::MAX,
                len: u32::MAX,
            },
        ];
        assert_eq!(decode_posting(&encode_posting(&hits)).unwrap(), hits);
        assert_eq!(decode_posting(&[]).unwrap(), []);
        for truncated in [false, true] {
            let entry = DocEntry {
                truncated,
                lengths: vec![(0, 3), (1, u32::MAX)],
            };
            assert_eq!(decode_doc(&encode_doc(&entry)).unwrap(), entry);
        }
        assert_eq!(encode_doc(&DocEntry::default()), [0]);
        let node = NodeId(0x0102_0304_0506_0708);
        assert_eq!(key_node(&posting_key(7, "deploy", node)).unwrap(), node);
        assert_eq!(key_node(&doc_key(7, node)).unwrap(), node);
        assert!(is_fulltext_key(Cf::Idx, &doc_key(0, node)));
        assert!(!is_fulltext_key(Cf::Node, &doc_key(0, node)));
        assert!(!is_fulltext_key(Cf::Idx, &[0x0F, 0xFF]));
        assert!(is_posting_key(Cf::Idx, &posting_key(0, "p", node)));
        assert!(!is_posting_key(
            Cf::Idx,
            &doc_key(u32::from_be_bytes(*b"pppp"), node)
        ));
        assert!(!is_posting_key(Cf::Node, &posting_key(0, "p", node)));
    }

    #[test]
    fn an_unknown_write_outcome_is_recounted_on_reopen() {
        use crate::db::{Resources, StoreConfig};
        let dir = tempfile::tempdir().unwrap();
        let resources = Resources::new(StoreConfig::for_tests());
        let mapping: GraphMapping = serde_json::from_str(
            r#"{"version":"1","nodes":[{"label":"Page","properties":["title"],"fulltext_fields":["title"]}]}"#,
        )
        .unwrap();
        let write = |db: &Database, catalog: &Catalog, id: &str| {
            let mut txn = db.begin();
            let props = BTreeMap::from([("title".to_string(), Value::Str("a b".into()))]);
            crate::graph::merge_node(&mut txn, catalog, "Page", id, &props).unwrap();
            txn.commit()
        };
        let db = Database::open(dir.path(), &resources).unwrap();
        let catalog = db.apply_ontology(&mapping).unwrap();
        let index = catalog.node_types[0].fulltext[0].clone();
        write(&db, &catalog, "p1").unwrap();
        db.inject_unknown_result_after_next_write(StoreError::Corrupt("injected".into()));
        assert!(write(&db, &catalog, "p2").is_err());
        // The outcome is unknown: the table keeps the last known commit.
        assert_eq!(db.fulltext_stats(index.id).documents, 1);
        drop(db);
        let db = Database::open(dir.path(), &resources).unwrap();
        assert_eq!(db.fulltext_stats(index.id).documents, 2);
        assert_eq!(
            db.fulltext_stats(index.id),
            recount(&db.begin(), &index).unwrap()
        );
    }

    const PAGES: &str = r#"{"version":"1","nodes":[{"label":"Page","properties":["title"],"fulltext_fields":["title"]}]}"#;

    fn open_pages(dir: &std::path::Path) -> (Database, Catalog) {
        use crate::db::{Resources, StoreConfig};
        let resources = Box::leak(Box::new(Resources::new(StoreConfig::for_tests())));
        let db = Database::open(dir, resources).unwrap();
        let catalog = db
            .apply_ontology(&serde_json::from_str(PAGES).unwrap())
            .unwrap();
        (db, catalog)
    }

    fn assert_stats_current(db: &Database, catalog: &Catalog, what: &str) {
        for index in catalog.node_types.iter().flat_map(|ty| &ty.fulltext) {
            assert_eq!(
                db.fulltext_stats(index.id),
                recount(&db.begin(), index).unwrap(),
                "{what}"
            );
        }
        audit(db).unwrap_or_else(|error| panic!("{what}: {error}"));
    }

    /// Child half of the kill test: commit a round of writes, then abort
    /// the process without closing the store.
    fn kill_child(dir: &str, round: u32) -> ! {
        let (db, catalog) = open_pages(std::path::Path::new(dir));
        let mut ids = Vec::new();
        for n in 0..20 {
            let mut txn = db.begin();
            let title = format!("round {round} page {n} {}", "word ".repeat(n as usize));
            let props = BTreeMap::from([("title".to_string(), Value::Str(title))]);
            let id = format!("p{}", (round * 7 + n) % 50);
            ids.push(crate::graph::merge_node(&mut txn, &catalog, "Page", &id, &props).unwrap());
            txn.commit().unwrap();
            if n % 6 == 5 {
                let mut txn = db.begin();
                crate::graph::detach_delete(&mut txn, ids[n as usize / 2]).unwrap();
                let _ = txn.commit();
            }
        }
        // The build runs in the first round, so later rounds audit a ready index.
        if round == 0 {
            db.build_pending_indexes().unwrap();
        }
        std::process::abort();
    }

    #[test]
    fn statistics_survive_a_killed_process_between_commits() {
        if let (Ok(dir), Ok(round)) = (
            std::env::var("BW_FULLTEXT_KILL_DIR"),
            std::env::var("BW_FULLTEXT_KILL_ROUND"),
        ) {
            kill_child(&dir, round.parse().unwrap());
        }
        let dir = tempfile::tempdir().unwrap();
        for round in 0..4 {
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "fulltext::tests::statistics_survive_a_killed_process_between_commits",
                    "--nocapture",
                ])
                .env("BW_FULLTEXT_KILL_DIR", dir.path())
                .env("BW_FULLTEXT_KILL_ROUND", round.to_string())
                .status()
                .unwrap();
            assert!(!status.success(), "the child aborts");
            let (db, catalog) = open_pages(dir.path());
            assert!(
                db.fulltext_stats(catalog.node_types[0].fulltext[0].id)
                    .documents
                    > 0
            );
            assert_stats_current(&db, &catalog, &format!("after kill {round}"));
        }
    }

    #[test]
    fn open_trusts_persisted_statistics_and_recounts_missing_ones() {
        let dir = tempfile::tempdir().unwrap();
        let (db, catalog) = open_pages(dir.path());
        let index = catalog.node_types[0].fulltext[0].clone();
        for id in ["a", "b", "c"] {
            let mut txn = db.begin();
            let props = BTreeMap::from([("title".to_string(), Value::Str("x y".into()))]);
            crate::graph::merge_node(&mut txn, &catalog, "Page", id, &props).unwrap();
            txn.commit().unwrap();
        }
        db.build_pending_indexes().unwrap();
        assert_stats_current(&db, &catalog, "written");
        // A user transaction cannot write the statistics.
        let mut txn = db.begin();
        txn.put(Cf::Meta, stats_key(index.id), vec![1]);
        assert!(txn.commit().is_err());
        // Tamper below the committer: open reads the value, no scan, and
        // audit catches it against the recount.
        let meta = db.cf(Cf::Meta.name()).unwrap();
        let bogus = IndexStats {
            documents: 99,
            ..IndexStats::sized(1)
        };
        db.db
            .put_cf(&meta, stats_key(index.id), encode_stats(&bogus))
            .unwrap();
        drop(meta);
        drop(db);
        let (db, _) = open_pages(dir.path());
        assert_eq!(db.fulltext_stats(index.id), bogus);
        assert!(audit(&db).is_err());
        // Missing statistics fall back to a recount, which is persisted.
        db.db
            .delete_cf(&db.cf(Cf::Meta.name()).unwrap(), stats_key(index.id))
            .unwrap();
        drop(db);
        let (db, _) = open_pages(dir.path());
        assert_stats_current(&db, &catalog, "recounted");
        assert!(db
            .db
            .get_cf(&db.cf(Cf::Meta.name()).unwrap(), stats_key(index.id))
            .unwrap()
            .is_some());
    }

    #[test]
    fn blind_postings_stay_out_of_replicated_and_identified_commits() {
        let dir = tempfile::tempdir().unwrap();
        let (db, _) = open_pages(dir.path());
        let posting = || posting_key(0, "a", NodeId(1));
        let mut txn = db.begin().with_replicated_ids();
        txn.put_posting(posting(), vec![0, 1, 1]);
        assert!(txn.prepare_replication(Default::default()).is_err());
        let mut txn = db.begin();
        txn.put_posting(posting(), vec![0, 1, 1]);
        txn.commit().unwrap();
        assert!(db.begin().get(Cf::Idx, &posting()).unwrap().is_some());
    }

    thread_local! {
        /// Rows a build batch on this thread read for update and analyzed.
        pub(super) static BUILD_ROWS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    #[test]
    fn a_batch_of_large_documents_reads_at_most_one_wave_past_the_cut() {
        let dir = tempfile::tempdir().unwrap();
        let (db, catalog) = open_pages(dir.path());
        db.build_pending_indexes().unwrap();
        for node in 0..200 {
            let text: Vec<String> = (0..4_000).map(|word| format!("w{node}x{word}")).collect();
            let mut txn = db.begin();
            let props = BTreeMap::from([("title".to_string(), Value::Str(text.join(" ")))]);
            crate::graph::merge_node(&mut txn, &catalog, "Page", &format!("p{node}"), &props)
                .unwrap();
            txn.commit().unwrap();
        }
        let mut txn = db.begin();
        let fields = ["title".to_string()];
        create_fulltext_index(
            &mut txn,
            "Page",
            "late",
            &fields,
            Analyzer::StandardFolding,
            false,
        )
        .unwrap();
        txn.commit().unwrap();
        let catalog = db.catalog().unwrap().unwrap();
        let late = catalog.node_types[0].fulltext[1].clone();
        BUILD_ROWS.with(|rows| rows.set(0));
        assert!(db.index_step(crate::catalog::INDEX_BATCH).unwrap());
        let written = recount(&db.begin(), &late).unwrap().documents as usize;
        // 66 documents of 4,000 terms reach the 262,144-posting budget.
        assert_eq!(written, 66);
        let wave = db.build_threads * WAVE_ROWS;
        let read = BUILD_ROWS.with(|rows| rows.get());
        assert!(read < written + wave, "read {read}, wave {wave}");
        db.build_pending_indexes().unwrap();
        assert_stats_current(&db, &catalog, "built");
    }

    #[test]
    fn stats_encoding_round_trips_and_rejects_damage() {
        let stats = IndexStats {
            documents: 3,
            truncated: 1,
            fields: vec![
                FieldStats {
                    documents: 2,
                    length: u64::MAX,
                },
                FieldStats::default(),
            ],
        };
        let bytes = encode_stats(&stats);
        assert_eq!(decode_stats(&bytes), Some(stats));
        for end in 0..bytes.len() {
            assert_eq!(decode_stats(&bytes[..end]), None, "cut at {end}");
        }
        assert_eq!(decode_stats(&[bytes.as_slice(), &[0]].concat()), None);
        assert_eq!(decode_stats(&[[2].as_slice(), &bytes[1..]].concat()), None);
    }

    #[test]
    fn decode_rejects_truncated_bytes() {
        let posting = encode_posting(&[FieldHit {
            field: 1,
            tf: 300,
            len: 70_000,
        }]);
        for end in 1..posting.len() {
            assert!(
                decode_posting(&posting[..end]).is_err(),
                "posting cut at {end}"
            );
        }
        let doc = encode_doc(&DocEntry {
            truncated: true,
            lengths: vec![(2, 70_000)],
        });
        assert!(decode_doc(&[]).is_err());
        for end in 2..doc.len() {
            assert!(decode_doc(&doc[..end]).is_err(), "doc cut at {end}");
        }
        assert!(decode_doc(&[2]).is_err());
        // A varint above u32::MAX is corrupt, not silently cut.
        let mut big = vec![0];
        put_varint(&mut big, u64::from(u32::MAX) + 1);
        put_varint(&mut big, 1);
        assert!(decode_posting(&big).is_err());
        assert!(key_node(&[1, 2, 3]).is_err());
    }
}
