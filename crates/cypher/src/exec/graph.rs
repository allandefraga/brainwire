//! Node and relationship access for the executor: visibility, labels,
//! single-property reads, full property maps and output conversion.
use super::val::Val;
use super::*;
use brainwire_core::ids::IdKey;
use brainwire_store::graph::*;
use std::sync::Arc;
use std::sync::{
    atomic::{AtomicBool, AtomicU32, Ordering},
    OnceLock,
};

pub(super) fn acl_property(name: &str) -> bool {
    name.get(..4)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("acl_"))
}

/// The node the pipeline is running for on this thread: bound by a label
/// scan (its streamed value) or by a point lookup or expansion (its value
/// pinned by one point read, or no value when the binding only counts reads).
/// Set only by [`with_bound_node`] for the duration of that binding.
#[derive(Clone, Copy)]
struct Bound {
    /// Address of the transaction whose view produced `value`.
    txn: usize,
    id: NodeId,
    /// The stored value, or null when the binding holds none.
    value: *const u8,
    len: usize,
    /// The visibility decided for this node, with the address of the policy
    /// it was decided under: nothing can change it inside the binding.
    visible: Option<(usize, bool)>,
    /// Row reads (property, visibility, whole node) made for this binding.
    reads: u32,
}

thread_local! {
    static BOUND: std::cell::Cell<Option<Bound>> = const { std::cell::Cell::new(None) };
}

// The bound value stays valid only because nothing can mutate it while the
// binding holds `&Txn`: `Txn` has no interior mutability and every write
// takes `&mut Txn`. A `Cell` or `RefCell` field would make `Txn` `!Sync` and
// stop this from compiling; a `Mutex`-guarded overlay would not, so keep
// `Txn`'s write overlay behind `&mut self` (see `bound_value`).
const _: () = {
    const fn require_sync<T: Sync>() {}
    require_sync::<Txn<'static>>();
};

/// Run `f` (the rest of the pipeline for one node binding) with that node's
/// stored value, when given, visible to property, visibility and whole-node
/// reads on this thread, so they decode it instead of reading the row again.
/// Nothing is copied or retained: the value is the caller's borrow, and the
/// previous binding is restored when `f` returns or unwinds. Returns `f`'s
/// result and how many row reads the binding served or counted.
pub(super) fn with_bound_node<R>(
    ctx: &Context<'_, '_>,
    id: NodeId,
    value: Option<&[u8]>,
    f: impl FnOnce() -> R,
) -> (R, u32) {
    struct Restore {
        previous: Option<Bound>,
        id: NodeId,
    }
    impl Drop for Restore {
        fn drop(&mut self) {
            BOUND.with(|cell| {
                // Bindings nest like the calls that set them.
                debug_assert!(cell.get().is_some_and(|entry| entry.id == self.id));
                cell.set(self.previous)
            });
        }
    }
    let current = Some(Bound {
        txn: ctx.txn as *const Txn<'_> as usize,
        id,
        value: value.map_or(std::ptr::null(), <[u8]>::as_ptr),
        len: value.map_or(0, <[u8]>::len),
        visible: None,
        reads: 0,
    });
    let restore = Restore {
        previous: BOUND.with(|cell| cell.replace(current)),
        id,
    };
    let result = f();
    let reads = BOUND.with(|cell| cell.get().map_or(0, |entry| entry.reads));
    drop(restore);
    (result, reads)
}

/// The binding of `id` in this context's transaction, if it is current.
fn bound_entry(ctx: &Context<'_, '_>, id: NodeId) -> Option<Bound> {
    BOUND
        .with(std::cell::Cell::get)
        .filter(|entry| entry.txn == ctx.txn as *const Txn<'_> as usize && entry.id == id)
}

/// Count one row read of `id` against its current binding, if any.
fn count_read(ctx: &Context<'_, '_>, id: NodeId) {
    if let Some(mut entry) = bound_entry(ctx, id) {
        entry.reads = entry.reads.saturating_add(1);
        BOUND.with(|cell| cell.set(Some(entry)));
    }
}

/// Apply `read` to the bound value of `id` when this thread's pipeline is
/// running inside a binding of that node, in this same transaction, that
/// holds its value.
fn bound_value<R>(ctx: &Context<'_, '_>, id: NodeId, read: impl FnOnce(&[u8]) -> R) -> Option<R> {
    let Bound { value, len, .. } = bound_entry(ctx, id).filter(|entry| !entry.value.is_null())?;
    count_read(ctx, id);
    // SAFETY: `with_bound_node` set this entry from a `&[u8]` borrowed for
    // the whole call it wraps and restores the previous entry when that call
    // ends (also on unwind), so a set entry points at a live value. The value
    // is unmodified because it is a RocksDB iterator's current value (not
    // advanced inside the binding), a pinned point read, the copy the store
    // keeps in memory (shared, never changed), or a borrow of
    // `Txn`'s write overlay, and the binding only holds `&Txn`: `Txn` must
    // stay free of interior mutability (compile-time check above), every
    // write taking `&mut Txn`. The pointer never crosses threads: it lives in
    // a thread-local, and a raw pointer makes `Bound` neither `Send` nor
    // `Sync`; parallel workers start with their own empty entry. The
    // transaction check keeps another transaction on this thread from using
    // it, and the slice does not escape `read`.
    Some(read(unsafe { std::slice::from_raw_parts(value, len) }))
}

/// Records inside `id`'s binding that it is visible under the context's policy (decided by
/// the caller from the same view), so [`visible`] does not read its ACL again.
pub(super) fn preset_visible(ctx: &Context<'_, '_>, id: NodeId) {
    if let (Some(policy), Some(mut entry)) = (ctx.visibility, bound_entry(ctx, id)) {
        entry.visible = Some((Arc::as_ptr(policy) as usize, true));
        BOUND.with(|cell| cell.set(Some(entry)));
    }
}

/// Longest encoded row kept in a `NodeCache` slot (uncharged, so bounded).
pub(super) const KEPT_ROW_BYTES: usize = 4096;

/// Visibility verdicts of one RUN, a bit per node, filled a page of ids at a time from the
/// ACL rows alone: a query over most of a label judges a node with a memory read instead of
/// two point reads. A RUN has one policy and, being a restricted reader's, one unchanging
/// view, so a verdict cannot go stale. Point queries never pay for it: a page is filled only
/// once enough of its nodes were judged one by one.
#[derive(Default)]
pub(super) struct Verdicts {
    /// Nodes judged by point reads before any page table existed.
    judged: AtomicU32,
    /// By type id; `None` when memory was refused.
    types: OnceLock<Vec<OnceLock<Option<Pages>>>>,
}

struct Pages {
    list: Vec<Page>,
    /// Rows of this type are too wide to read a page of them: judge its nodes one by one.
    wide: AtomicBool,
}

#[derive(Default)]
struct Page {
    judged: AtomicU32,
    /// `None` when an ACL row of the page could not be read: its nodes are judged one by one.
    visible: OnceLock<Option<Box<[u64; VISIBLE_PAGE as usize / 64]>>>,
}

/// Point judgments of a RUN before it starts filling pages.
const FIRST_PAGE_AFTER: u32 = 1024;
/// Point judgments in one page before it is filled: reading it costs about as much.
const PAGE_AFTER: u32 = 32;

/// The verdict on a node (`false` when it does not exist) from its page, or `None` to judge it by its own ACL row.
/// `scan` asks for nodes in id order, so its pages are worth filling at once.
fn page_verdict(
    ctx: &Context<'_, '_>,
    policy: &Arc<ReadVisibility>,
    id: NodeId,
    scan: bool,
) -> Result<Option<bool>, ExecError> {
    let Some(verdicts) = ctx.cache.map(|cache| &cache.4) else {
        return Ok(None);
    };
    if id.partition() != 0 {
        return Ok(None);
    }
    if verdicts.types.get().is_none()
        && verdicts.judged.fetch_add(1, Ordering::Relaxed) < FIRST_PAGE_AFTER
    {
        return Ok(None);
    }
    let types = verdicts.types.get_or_init(|| {
        let last = ctx.catalog.node_types.iter().map(|ty| ty.id.0).max();
        (0..=last.unwrap_or(0)).map(|_| OnceLock::new()).collect()
    });
    let Some(ty) = types.get(usize::from(id.type_id().0)) else {
        return Ok(None);
    };
    let pages = match ty.get() {
        Some(pages) => pages,
        None => {
            let count = node_seq_bound(ctx.txn, id.type_id())?.div_ceil(VISIBLE_PAGE) as usize;
            let bytes = count.saturating_mul(
                std::mem::size_of::<Page>()
                    + std::mem::size_of::<[u64; VISIBLE_PAGE as usize / 64]>(),
            );
            // As many as the label has ids, hidden nodes included.
            let admitted = ctx.budget.set_aside(bytes);
            ty.get_or_init(|| {
                admitted.then(|| Pages {
                    list: (0..count).map(|_| Page::default()).collect(),
                    wide: AtomicBool::new(false),
                })
            })
        }
    };
    let Some(pages) = pages else {
        return Ok(None);
    };
    let Some(page) = pages.list.get((id.seq() / VISIBLE_PAGE) as usize) else {
        return Ok(None);
    };
    let at = (id.seq() % VISIBLE_PAGE) as usize;
    let visible = match page.visible.get() {
        Some(visible) => visible,
        None if pages.wide.load(Ordering::Relaxed) => return Ok(None),
        None => {
            if !scan && page.judged.fetch_add(1, Ordering::Relaxed) < PAGE_AFTER {
                return Ok(None);
            }
            let filled = visible_page::<ExecError>(
                ctx.txn,
                ctx.catalog,
                NodeId(id.0 - at as u64),
                policy,
                |bytes| {
                    let _scope = ctx.budget.scope();
                    ctx.budget.charge(bytes)
                },
            );
            let filled = match filled {
                Ok(Some(filled)) => Some(Box::new(filled)),
                Ok(None) => {
                    pages.wide.store(true, Ordering::Relaxed);
                    None
                }
                Err(ExecError::TimedOut) => return Err(ExecError::TimedOut),
                // A neighbor's row this query cannot read is not this node's problem: its own
                // point read answers, or fails, for it.
                Err(_) => None,
            };
            page.visible.get_or_init(|| filled)
        }
    };
    let Some(visible) = visible else {
        return Ok(None);
    };
    Ok(Some(visible[at / 64] >> (at % 64) & 1 == 1))
}

/// [`visible`] for the owner of a scanned relationship: it exists, and owners come in id order.
pub(super) fn owner_visible(ctx: &Context<'_, '_>, id: NodeId) -> Result<bool, ExecError> {
    if let Some(policy) = ctx.visibility {
        if let Some(visible) = page_verdict(ctx, policy, id, true)? {
            return Ok(visible);
        }
    }
    visible(ctx, id)
}

pub(super) fn visible(ctx: &Context<'_, '_>, id: NodeId) -> Result<bool, ExecError> {
    // A virtual node was filtered in SQL and rechecked when it was bound.
    if super::hybrid::is_virtual(id) {
        return Ok(true);
    }
    let _scope = ctx.budget.scope();
    match ctx.visibility {
        None => Ok(true),
        Some(policy) => {
            let key = Arc::as_ptr(policy) as usize;
            let charge = |bytes| ctx.budget.charge(bytes);
            let entry = bound_entry(ctx, id);
            if entry.is_none_or(|entry| entry.visible.is_none_or(|(decided, _)| decided != key)) {
                if let Some(visible) = page_verdict(ctx, policy, id, false)? {
                    return Ok(visible);
                }
            }
            let Some(entry) = entry else {
                return node_visible_with_control::<ExecError>(
                    ctx.txn,
                    ctx.catalog,
                    id,
                    policy,
                    charge,
                );
            };
            if let Some((decided, visible)) = entry.visible {
                if decided == key {
                    return Ok(visible);
                }
            }
            let visible = match bound_value(ctx, id, |value| {
                node_bytes_visible_with_control::<ExecError>(
                    ctx.txn,
                    ctx.catalog,
                    id,
                    value,
                    policy,
                    charge,
                )
            }) {
                Some(visible) => visible?,
                None => {
                    count_read(ctx, id);
                    node_visible_with_control::<ExecError>(
                        ctx.txn,
                        ctx.catalog,
                        id,
                        policy,
                        charge,
                    )?
                }
            };
            if let Some(mut entry) = bound_entry(ctx, id) {
                entry.visible = Some((key, visible));
                BOUND.with(|cell| cell.set(Some(entry)));
            }
            Ok(visible)
        }
    }
}

pub(super) fn node_type<'a>(
    ctx: &'a Context<'_, '_>,
    id: NodeId,
) -> Result<&'a brainwire_core::schema::NodeType, ExecError> {
    ctx.catalog
        .node_types
        .iter()
        .find(|ty| ty.id == id.type_id())
        .ok_or_else(|| ExecError::Semantic("node type absent from catalog".into()))
}

pub(super) fn label_of<'a>(
    ctx: &'a Context<'_, '_>,
    id: NodeId,
) -> Result<std::borrow::Cow<'a, str>, ExecError> {
    if super::hybrid::is_virtual(id) {
        return super::hybrid::label(ctx, id).map(std::borrow::Cow::Owned);
    }
    Ok(std::borrow::Cow::Borrowed(&node_type(ctx, id)?.label))
}

pub(super) fn type_of<'a>(
    ctx: &'a Context<'_, '_>,
    rel: &Relationship,
) -> Result<std::borrow::Cow<'a, str>, ExecError> {
    if super::hybrid::is_virtual_rel(rel) {
        return super::hybrid::rel_type(ctx, rel).map(std::borrow::Cow::Owned);
    }
    ctx.catalog
        .edge_types
        .iter()
        .find(|ty| ty.id == rel.edge_type)
        .map(|ty| std::borrow::Cow::Borrowed(ty.name.as_str()))
        .ok_or_else(|| ExecError::Semantic("relationship type absent from catalog".into()))
}

fn node_record(ctx: &Context<'_, '_>, id: NodeId) -> Result<NodeRecord, ExecError> {
    if let Some(policy) = ctx.visibility {
        let (result, node_charge) = {
            let _visibility_scope = ctx.budget.scope();
            let charge = |bytes| ctx.budget.charge(bytes);
            let result = match bound_value(ctx, id, |value| {
                node_with_visibility_from_bytes_and_control::<ExecError>(
                    ctx.txn,
                    ctx.catalog,
                    id,
                    value,
                    policy,
                    charge,
                )
            }) {
                Some(result) => Some(result?),
                None => {
                    count_read(ctx, id);
                    get_node_with_visibility_and_control::<ExecError>(
                        ctx.txn,
                        ctx.catalog,
                        id,
                        policy,
                        charge,
                    )?
                }
            };
            let charge = result.as_ref().map_or(0, |(_, _, charge)| *charge);
            (result, charge)
        };
        return match result {
            Some((record, true, _)) => {
                ctx.budget.charge(node_charge)?;
                Ok(record)
            }
            _ => Err(ExecError::Forbidden("node is not readable")),
        };
    }
    let charge = |bytes| ctx.budget.charge(bytes);
    if let Some(record) = bound_value(ctx, id, |value| {
        node_from_bytes_with_control::<ExecError>(id, value, charge)
    }) {
        return record;
    }
    count_read(ctx, id);
    Ok(get_node_with_control::<ExecError>(ctx.txn, id, charge)?
        .ok_or(GraphError::NodeNotFound(id))?)
}

/// The key of the ids this reader is shown, `None` when it is shown the stored ones. A stored id
/// is a sequence number: to a reader who does not see every node, the gaps would tell how many
/// it is not shown. Everything that leaves the engine with an id goes through [`shown_id`] or
/// [`shown_rel`], and what comes back through [`stored_id`].
pub(super) fn id_key(ctx: &Context<'_, '_>) -> Option<IdKey> {
    let restricted = ctx.visibility.is_some_and(|v| !v.sees_everything());
    restricted.then(|| ctx.txn.database().id_key())
}

pub(super) fn shown_id(ctx: &Context<'_, '_>, id: NodeId) -> NodeId {
    match id_key(ctx) {
        // The id of a virtual node counts the ones its query bound, which the reader saw.
        Some(key) if !super::hybrid::is_virtual(id) => NodeId(key.seal(id.0)),
        _ => id,
    }
}

/// The node behind an id the reader sent.
pub(super) fn stored_id(ctx: &Context<'_, '_>, id: NodeId) -> NodeId {
    match id_key(ctx) {
        Some(key) => NodeId(key.open(id.0)),
        None => id,
    }
}

/// The parts of a stored relationship's id as `key` shows them: source, type, target, id.
fn sealed_rel(ctx: &Context<'_, '_>, key: IdKey, rel: &Relationship) -> [u64; 4] {
    let (source, target) = (shown_id(ctx, rel.source).0, shown_id(ctx, rel.target).0);
    let (ty, id) = (key.seal(u64::from(rel.edge_type.0)), key.seal(rel.id.0));
    [source, ty, target, id]
}

/// `id()` of a relationship.
pub(super) fn shown_rel(ctx: &Context<'_, '_>, rel: &Relationship) -> i64 {
    id_key(ctx).map_or_else(
        || rel.legacy_id(),
        |key| {
            let [source, ty, target, id] = sealed_rel(ctx, key, rel);
            fnv(source, &ty.to_be_bytes(), target, id)
        },
    )
}

/// `elementId()` of a stored relationship.
pub(super) fn shown_rel_element(ctx: &Context<'_, '_>, rel: &Relationship) -> String {
    id_key(ctx).map_or_else(
        || rel.element_id(),
        |key| {
            let [source, ty, target, id] = sealed_rel(ctx, key, rel);
            format!("e:{source}:{ty}:{target}:{id}")
        },
    )
}

pub(super) fn node_out(ctx: &Context<'_, '_>, id: NodeId) -> Result<NodeOut, ExecError> {
    if super::hybrid::is_virtual(id) {
        return super::hybrid::node_out(ctx, id);
    }
    let mut record = node_record(ctx, id)?;
    let ty = node_type(ctx, id)?;
    let columns = ty
        .columns
        .iter()
        .filter(|column| record.row.columns.contains_key(&column.id));
    let (count, names) = columns.fold((1usize, "entity_id".len()), |(count, names), column| {
        (
            count.saturating_add(1),
            names.saturating_add(column.name.len()),
        )
    });
    ctx.budget.charge(
        count
            .saturating_add(record.row.extra.len())
            .saturating_mul(128)
            .saturating_add(names)
            .saturating_add(ty.label.len()),
    )?;
    let mut props = BTreeMap::new();
    for column in &ty.columns {
        if let Some(value) = record.row.columns.remove(&column.id) {
            props.insert(column.name.clone(), value);
        }
    }
    props.extend(record.row.extra);
    hide_properties(ctx, &mut props, || {
        node_tables(ctx.txn, id, &mut |bytes| ctx.budget.charge(bytes))
    })?;
    props.retain(|name, _| !acl_property(name));
    if let Some(shown) = shown_entity_id(record.entity_id) {
        props.insert("entity_id".into(), Value::Str(shown));
    }
    Ok(NodeOut {
        id: shown_id(ctx, id),
        label: ty.label.clone(),
        props,
        element_id: None,
    })
}

/// Take out of an element's property map what the reader's property scope hides.
fn hide_properties<T: std::borrow::Borrow<brainwire_core::acl::ElementTables>>(
    ctx: &Context<'_, '_>,
    props: &mut BTreeMap<String, Value>,
    tables: impl FnOnce() -> Result<T, ExecError>,
) -> Result<(), ExecError> {
    let Some(policy) = ctx.visibility.filter(|p| p.property_rules().is_some()) else {
        return Ok(());
    };
    let _scope = ctx.budget.scope();
    let tables = tables()?;
    let mut hidden = Vec::new();
    for name in props.keys() {
        let writer = |by: &str| Ok(props.get(by).cloned());
        if property_hidden(policy, name, || Ok::<_, ExecError>(tables.borrow()), writer)? {
            hidden.push(name.clone());
        }
    }
    for name in hidden {
        props.remove(&name);
    }
    Ok(())
}

/// Does the reader's property scope hide `name` of stored node `id`? Whoever reads a stored
/// value or an index entry of a property on another path than this module's asks first.
pub(super) fn node_property_hidden(
    ctx: &Context<'_, '_>,
    id: NodeId,
    name: &str,
) -> Result<bool, ExecError> {
    let Some(policy) = ctx.visibility.filter(|p| p.property_rules().is_some()) else {
        return Ok(false);
    };
    let _scope = ctx.budget.scope();
    property_hidden(
        policy,
        name,
        || node_tables(ctx.txn, id, &mut |bytes| ctx.budget.charge(bytes)),
        |writer| stored_node_property(ctx, id, writer).map(Some),
    )
}

/// One property, decoded on its own. Reserved `acl_*` names read as null.
pub(super) fn node_property(
    ctx: &Context<'_, '_>,
    id: NodeId,
    name: &str,
) -> Result<Value, ExecError> {
    if acl_property(name) {
        return Ok(Value::Null);
    }
    if super::hybrid::is_virtual(id) {
        return super::hybrid::node_property(ctx, id, name);
    }
    if ctx.visibility.is_some() && !visible(ctx, id)? {
        return Err(ExecError::Forbidden("node is not readable"));
    }
    node_property_value(ctx, id, name)
}

/// Only for an unbound pattern candidate checked visible in this same context.
pub(super) fn node_property_after_visibility(
    ctx: &Context<'_, '_>,
    id: NodeId,
    name: &str,
) -> Result<Value, ExecError> {
    if acl_property(name) {
        return Ok(Value::Null);
    }
    node_property_value(ctx, id, name)
}

/// A node created or merged without an `entity_id` keeps a synthetic key (`~` and a UUID or
/// its property map); reading `entity_id` gives null, as on other Cypher engines. The `~`
/// prefix is reserved for those keys.
fn shown_entity_id(key: String) -> Option<String> {
    (!key.starts_with('~')).then_some(key)
}

fn node_property_value(ctx: &Context<'_, '_>, id: NodeId, name: &str) -> Result<Value, ExecError> {
    if node_property_hidden(ctx, id, name)? {
        return Ok(Value::Null);
    }
    let value = stored_node_property(ctx, id, name)?;
    Ok(match value {
        Value::Str(key) if name == "entity_id" && !super::hybrid::is_virtual(id) => {
            shown_entity_id(key).map_or(Value::Null, Value::Str)
        }
        value => value,
    })
}

fn stored_node_property(ctx: &Context<'_, '_>, id: NodeId, name: &str) -> Result<Value, ExecError> {
    if super::hybrid::is_virtual(id) {
        return super::hybrid::node_property(ctx, id, name);
    }
    let column = node_type(ctx, id)?.column(name);
    if let Some(value) = bound_value(ctx, id, |bytes| {
        let _scope = ctx.budget.scope();
        decode_node_field_with_control::<ExecError>(bytes, column, name, |size| {
            ctx.budget.charge(size)
        })
    }) {
        let value = value?;
        ctx.budget
            .charge(budget::value_bytes(&value).saturating_mul(2))?;
        return Ok(value);
    }
    if let Some(cache) = ctx.cache {
        if let Some((cached, bytes)) = cache.0.borrow().as_ref() {
            if *cached == id {
                let value = {
                    let _scope = ctx.budget.scope();
                    decode_node_field_with_control::<ExecError>(bytes, column, name, |size| {
                        ctx.budget.charge(size)
                    })?
                };
                ctx.budget
                    .charge(budget::value_bytes(&value).saturating_mul(2))?;
                return Ok(value);
            }
        }
        if cache.6.get().0 == Some(id) {
            cache.6.set((Some(id), true));
        }
    }
    count_read(ctx, id);
    let value = {
        let _scope = ctx.budget.scope();
        node_field_with_control::<ExecError>(ctx.txn, id, column, name, |bytes| {
            ctx.budget.charge(bytes)
        })?
        .ok_or(GraphError::NodeNotFound(id))?
    };
    // Only the extracted value survives; cover retained container capacity as well as contents.
    ctx.budget
        .charge(budget::value_bytes(&value).saturating_mul(2))?;
    Ok(value)
}

/// The relationship row kept in a `NodeCache`.
#[derive(Default)]
pub(super) struct KeptEdge {
    pub edge: Option<Relationship>,
    row: Vec<u8>,
    /// Something read it since it was put here.
    pub asked: std::cell::Cell<bool>,
}

/// Whether the last relationship row read is that of `edge`.
pub(super) fn edge_row_asked(ctx: &Context<'_, '_>, edge: &Relationship) -> bool {
    ctx.cache.is_some_and(|cache| {
        let kept = cache.5.borrow();
        kept.edge == Some(*edge) && kept.asked.get()
    })
}

/// Keep the encoded row of `edge`, just read, for the next reads of the same relationship.
/// `asked`: something reads it now.
pub(super) fn keep_edge_row(ctx: &Context<'_, '_>, edge: &Relationship, bytes: &[u8], asked: bool) {
    if let Some(cache) = ctx.cache.filter(|_| bytes.len() <= KEPT_ROW_BYTES) {
        let kept = &mut *cache.5.borrow_mut();
        kept.edge = Some(*edge);
        kept.asked.set(asked);
        kept.row.clear();
        kept.row.extend_from_slice(bytes);
    }
}

/// `read` gets the encoded row of a stored relationship: the kept one, or by a point read.
fn with_edge_row<R>(
    ctx: &Context<'_, '_>,
    edge: &Relationship,
    read: impl FnOnce(Option<&[u8]>) -> Result<R, ExecError>,
) -> Result<R, ExecError> {
    if let Some(cache) = ctx.cache {
        let kept = cache.5.borrow();
        if kept.edge == Some(*edge) {
            kept.asked.set(true);
            return read(Some(&kept.row));
        }
    }
    let key = (edge.source, edge.edge_type, edge.target, edge.id);
    with_edge_bytes(ctx.txn, key, |bytes| {
        if let Some(bytes) = bytes {
            keep_edge_row(ctx, edge, bytes, true);
        }
        read(bytes)
    })
}

/// H2: a stored relationship the reader may see on the table axis (its endpoints are judged
/// by `visible`). A hybrid link was filtered on its own side.
pub(super) fn edge_visible(ctx: &Context<'_, '_>, edge: &Relationship) -> Result<bool, ExecError> {
    let Some(policy) = ctx.visibility.filter(|p| p.tables_engaged()) else {
        return Ok(true);
    };
    if super::hybrid::is_virtual_rel(edge) {
        return Ok(true);
    }
    let _scope = ctx.budget.scope();
    with_edge_row(ctx, edge, |bytes| {
        bytes.map_or(Ok(false), |bytes| {
            edge_bytes_readable(ctx.catalog, edge.edge_type, bytes, policy, |b| {
                ctx.budget.charge(b)
            })
        })
    })
}

/// What the same query deleted has nothing left to read.
pub(super) fn deleted(what: &str) -> ExecError {
    ExecError::statement(
        "Neo.ClientError.Statement.EntityNotFound",
        format!("this query deleted the {what}: read what you need in a WITH before the DELETE"),
    )
}

pub(super) fn edge_property(
    ctx: &Context<'_, '_>,
    edge: &Relationship,
    name: &str,
) -> Result<Value, ExecError> {
    if acl_property(name) {
        return Ok(Value::Null);
    }
    if super::hybrid::is_virtual_rel(edge) {
        return Ok(super::hybrid::rel_props(ctx, edge)?
            .remove(name)
            .unwrap_or(Value::Null));
    }
    let value = {
        let _scope = ctx.budget.scope();
        let ty = ctx
            .catalog
            .edge_types
            .iter()
            .find(|t| t.id == edge.edge_type);
        with_edge_row(ctx, edge, |bytes| {
            let bytes = bytes.ok_or_else(|| deleted("relationship"))?;
            let charge = |b| ctx.budget.charge(b);
            let read = |name: &str| {
                let column = ty
                    .and_then(|ty| ty.columns.iter().find(|column| column.name == name))
                    .map(|column| column.id);
                decode_edge_field_with_control(bytes, column, name, charge)
            };
            let hidden = match ctx.visibility {
                None => false,
                Some(policy) => property_hidden(
                    policy,
                    name,
                    || edge_bytes_tables(ctx.catalog, edge.edge_type, bytes, charge),
                    |writer| read(writer).map(Some),
                )?,
            };
            if hidden {
                return Ok(Value::Null);
            }
            read(name)
        })?
    };
    ctx.budget
        .charge(budget::value_bytes(&value).saturating_mul(2))?;
    Ok(value)
}

pub(super) fn edge_props(
    ctx: &Context<'_, '_>,
    edge: &Relationship,
) -> Result<BTreeMap<String, Value>, ExecError> {
    if super::hybrid::is_virtual_rel(edge) {
        return super::hybrid::rel_props(ctx, edge);
    }
    let key = (edge.source, edge.edge_type, edge.target, edge.id);
    let Some(mut row) =
        edge_row_with_control::<ExecError>(ctx.txn, key, |bytes| ctx.budget.charge(bytes))?
    else {
        return Ok(BTreeMap::new());
    };
    ctx.budget.charge(row.extra.len().saturating_mul(128))?;
    let tables = ctx
        .visibility
        .filter(|p| p.property_rules().is_some())
        .map(|_| edge_tables(Some(ctx.catalog), edge.edge_type, &row));
    let mut props = BTreeMap::new();
    if let Some(ty) = ctx
        .catalog
        .edge_types
        .iter()
        .find(|t| t.id == edge.edge_type)
    {
        let columns = ty
            .columns
            .iter()
            .filter(|column| row.columns.contains_key(&column.id));
        let (count, names) = columns.fold((0usize, 0usize), |(count, names), column| {
            (
                count.saturating_add(1),
                names.saturating_add(column.name.len()),
            )
        });
        ctx.budget
            .charge(count.saturating_mul(128).saturating_add(names))?;
        for column in &ty.columns {
            if let Some(value) = row.columns.remove(&column.id) {
                props.insert(column.name.clone(), value);
            }
        }
    }
    props.extend(row.extra);
    if let Some(tables) = tables {
        hide_properties(ctx, &mut props, || Ok(tables))?;
    }
    props.retain(|name, _| !acl_property(name));
    Ok(props)
}

pub(super) fn rel_out(
    ctx: &Context<'_, '_>,
    rel: &Relationship,
) -> Result<RelationshipOut, ExecError> {
    if super::hybrid::is_virtual_rel(rel) {
        return super::hybrid::rel_out(ctx, rel);
    }
    // Type and element identity are cloned; property payloads are moved below.
    ctx.budget
        .charge(type_of(ctx, rel)?.len().saturating_add(128))?;
    Ok(RelationshipOut {
        id: shown_rel(ctx, rel),
        element_id: shown_rel_element(ctx, rel),
        start: shown_id(ctx, rel.source),
        end: shown_id(ctx, rel.target),
        start_element_id: None,
        end_element_id: None,
        rel_type: type_of(ctx, rel)?.to_string(),
        props: edge_props(ctx, rel)?,
    })
}

/// Admit output-vector storage and decode temporaries before construction. The
/// caller charges the completed row or acquires its owned lease synchronously.
pub(super) fn output_row(ctx: &Context<'_, '_>, row: Vec<Val>) -> Result<Vec<Out>, ExecError> {
    let _scope = ctx.budget.scope();
    ctx.budget
        .charge(row.len().saturating_mul(std::mem::size_of::<Out>()))?;
    let mut output = Vec::with_capacity(row.len());
    for value in row {
        output.push(out(ctx, value)?);
    }
    Ok(output)
}

fn plain_container_bytes(value: &Val) -> usize {
    match value {
        Val::List(items) => items.iter().fold(
            items.len().saturating_mul(std::mem::size_of::<Value>()),
            |sum, item| sum.saturating_add(plain_container_bytes(item)),
        ),
        Val::Map(map) => map
            .values()
            .fold(map.len().saturating_mul(128), |sum, item| {
                sum.saturating_add(plain_container_bytes(item))
            }),
        _ => 0,
    }
}

fn plain_output_value(value: Val) -> Result<Value, ExecError> {
    Ok(match value {
        Val::List(items) => {
            let mut values = Vec::with_capacity(items.len());
            for item in items {
                values.push(plain_output_value(item)?);
            }
            Value::List(values)
        }
        Val::Map(map) => {
            let mut values = BTreeMap::new();
            for (key, item) in map {
                values.insert(key, plain_output_value(item)?);
            }
            Value::Map(values)
        }
        other => other.into_value()?,
    })
}

/// Convert a runtime value for output; plain values stay `Out::Value`.
pub(super) fn out(ctx: &Context<'_, '_>, value: Val) -> Result<Out, ExecError> {
    if !value.has_entity() {
        // Payload strings move, but list/map conversion constructs fresh containers.
        ctx.budget.charge(plain_container_bytes(&value))?;
        return Ok(Out::Value(plain_output_value(value)?));
    }
    Ok(match value {
        Val::Node(id) => Out::Node(node_out(ctx, id)?),
        Val::Rel(rel) => Out::Relationship(rel_out(ctx, &rel)?),
        Val::Path(path) => {
            ctx.budget.charge(
                path.nodes
                    .len()
                    .saturating_mul(std::mem::size_of::<NodeOut>())
                    .saturating_add(
                        path.rels
                            .len()
                            .saturating_mul(std::mem::size_of::<RelationshipOut>()),
                    ),
            )?;
            let mut nodes = Vec::with_capacity(path.nodes.len());
            for id in &path.nodes {
                nodes.push(node_out(ctx, *id)?);
            }
            let mut rels = Vec::with_capacity(path.rels.len());
            for rel in &path.rels {
                rels.push(rel_out(ctx, rel)?);
            }
            Out::Path(PathOut { nodes, rels })
        }
        Val::List(items) => {
            ctx.budget
                .charge(items.len().saturating_mul(std::mem::size_of::<Out>()))?;
            let mut output = Vec::with_capacity(items.len());
            for item in items {
                output.push(out(ctx, item)?);
            }
            Out::List(output)
        }
        Val::Map(map) => {
            ctx.budget.charge(
                map.len()
                    .saturating_mul(128usize.saturating_add(std::mem::size_of::<Out>())),
            )?;
            Out::Map(
                map.into_iter()
                    .map(|(k, v)| Ok((k, out(ctx, v)?)))
                    .collect::<Result<_, ExecError>>()?,
            )
        }
        _ => unreachable!("plain values returned above"),
    })
}
