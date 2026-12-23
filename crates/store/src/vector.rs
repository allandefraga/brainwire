//! Vector indexes: one quantized code per node, in its own column family.
//!
//! The key is `<index u32 BE><node u64 BE>`, the value `core::vector::encode`.
//! Node writes keep the code exact in the writing transaction; `vector-build/`
//! and `vector-drop/` jobs cover nodes older than the index and the keys of a
//! dropped one, like the full-text jobs. A writer that does not know an index
//! conflicts on its label's declaration key (`fulltext::store_decl`).
//! See docs/design/2026-12-23-vector-index.md.

use brainwire_core::codec::Row;
use brainwire_core::ids::{NodeId, TypeId};
use brainwire_core::schema::{Catalog, NodeType, VectorIndex};
use brainwire_core::value::Value;
use brainwire_core::vector::{coordinates, encode, MAX_DIMENSIONS, MAX_INDEXES};

use crate::catalog::{self, index_name_exists, store_next, take_keys};
use crate::db::{Database, StoreError};
use crate::fulltext::{build_percent, free_id, job_cursor, job_id, job_key, live_percent};
use crate::graph::{decode_node_field, node_id_value, property_value, GraphError};
use crate::txn::{Cf, Txn};

pub(crate) const BUILD_JOB: &[u8] = b"vector-build/";
pub(crate) const DROP_JOB: &[u8] = b"vector-drop/";

fn rejected(message: impl Into<String>) -> GraphError {
    GraphError::Catalog(message.into())
}

/// True for the job keys in `meta`.
pub(crate) fn is_vector_meta(cf: Cf, key: &[u8]) -> bool {
    cf == Cf::Meta && (key.starts_with(BUILD_JOB) || key.starts_with(DROP_JOB))
}

pub fn key(index: u32, node: NodeId) -> [u8; 12] {
    let mut key = [0; 12];
    key[..4].copy_from_slice(&index.to_be_bytes());
    key[4..].copy_from_slice(&node.0.to_be_bytes());
    key
}

/// The node of an index key.
pub fn key_node(key: &[u8]) -> Result<NodeId, StoreError> {
    let node = key.get(4..).unwrap_or_default();
    node_id_value(node).map_err(|_| StoreError::Corrupt("vector index key".into()))
}

/// The vector `index` holds for a property value; `None` when it is not indexed.
pub fn indexed_vector(index: &VectorIndex, value: &Value) -> Option<Vec<f32>> {
    coordinates(value, index.dimensions).filter(|v| index.similarity.accepts(v))
}

fn code(index: &VectorIndex, value: Option<&Value>) -> Option<Vec<u8>> {
    Some(encode(index.similarity, &indexed_vector(index, value?)?))
}

/// The index entries of a new node.
pub(crate) fn entries<'a>(
    ty: &'a NodeType,
    id: NodeId,
    row: &'a Row,
) -> impl Iterator<Item = ([u8; 12], Vec<u8>)> + 'a {
    ty.vector.iter().filter_map(move |index| {
        let code = code(index, property_value(row, ty, &index.property))?;
        Some((key(index.id, id), code))
    })
}

/// Keep every vector index of `ty` (populating ones too) exact for a node going
/// from `old` to `new`. Runs after `fulltext::maintain`, which checks the
/// label's declarations. The delete is blind: a build that has not reached the
/// node wrote nothing, and one that commits first conflicts on the node or on this key.
pub(crate) fn maintain(txn: &mut Txn, ty: &NodeType, id: NodeId, old: &Row, new: &Row) {
    for index in &ty.vector {
        let [old, new] = [old, new].map(|row| property_value(row, ty, &index.property));
        if old == new {
            continue;
        }
        match code(index, new) {
            Some(code) => txn.put(Cf::VectorIdx, key(index.id, id).to_vec(), code),
            None if old.is_some() => txn.delete(Cf::VectorIdx, key(index.id, id).to_vec()),
            None => {}
        }
    }
}

/// `CREATE VECTOR INDEX`: one catalog rewrite declaring the index populating.
/// `index.id` and `index.populating` are set here; an empty name gets
/// `vector_<Label>_<property>`.
pub fn create_vector_index(
    txn: &mut Txn,
    label: &str,
    mut index: VectorIndex,
    if_not_exists: bool,
) -> Result<(), GraphError> {
    if txn.replicated_ids {
        return Err(rejected("vector indexes require standalone storage"));
    }
    let property = index.property.clone();
    if property.to_ascii_lowercase().starts_with("acl_") {
        return Err(GraphError::ReservedProperty(property));
    }
    if property == "entity_id" {
        return Err(rejected("entity_id cannot be in a vector index"));
    }
    if !(1..=MAX_DIMENSIONS).contains(&index.dimensions) {
        return Err(rejected(format!(
            "a vector index has 1 to {MAX_DIMENSIONS} dimensions"
        )));
    }
    let mut catalog = catalog::load(txn)?;
    let ty = catalog
        .node_type(label)
        .ok_or_else(|| GraphError::UnknownLabel(label.into()))?;
    if index.name.is_empty() {
        index.name = format!("vector_{label}_{property}");
    }
    let taken = index_name_exists(&catalog, &index.name);
    if let Some(other) = ty.vector.iter().find(|other| other.property == property) {
        return match if_not_exists {
            true => Ok(()),
            false => Err(rejected(format!(
                "index {} already covers {label}.{property}",
                other.name
            ))),
        };
    }
    if taken {
        return match if_not_exists {
            true => Ok(()),
            false => Err(rejected(format!(
                "an index named {} already exists",
                index.name
            ))),
        };
    }
    let used = catalog
        .node_types
        .iter()
        .flat_map(|ty| ty.vector.iter().map(|index| index.id));
    let used: std::collections::BTreeSet<u32> = used.collect();
    if used.len() >= MAX_INDEXES {
        return Err(rejected(format!(
            "a graph has at most {MAX_INDEXES} vector indexes"
        )));
    }
    txn.database().check_vector_format()?;
    txn.vector_format = true;
    index.id = free_id(txn, used, DROP_JOB)?;
    index.populating = true;
    txn.put(Cf::Meta, job_key(BUILD_JOB, index.id), Vec::new());
    let ty = catalog
        .node_types
        .iter_mut()
        .find(|ty| ty.label == label)
        .expect("found above");
    ty.vector.push(index);
    crate::fulltext::store_decl(txn, ty);
    store_next(txn, &mut catalog)
}

/// Remove a vector index from the catalog and queue the removal of its keys.
pub(crate) fn drop_by_name(
    txn: &mut Txn,
    catalog: &mut Catalog,
    name: &str,
) -> Result<(), GraphError> {
    for ty in &mut catalog.node_types {
        if let Some(position) = ty.vector.iter().position(|index| index.name == name) {
            let id = ty.vector.remove(position).id;
            crate::fulltext::store_decl(txn, ty);
            txn.delete(Cf::Meta, job_key(BUILD_JOB, id));
            txn.put(Cf::Meta, job_key(DROP_JOB, id), Vec::new());
            return store_next(txn, catalog);
        }
    }
    Err(rejected(format!("no index named {name}")))
}

/// One batch of a `vector-build/<id>` job. Every node is read for update, so a
/// writer of the same node that commits first makes this batch conflict and
/// the driver retries it. The last batch opens the index to queries.
pub(crate) fn build_batch(txn: &mut Txn, job: &[u8], batch: usize) -> Result<(), GraphError> {
    let cursor = txn.get_for_update(Cf::Meta, job)?.unwrap_or_default();
    let id = job_id(job, BUILD_JOB)?;
    let mut catalog = catalog::load(txn)?;
    let found = catalog
        .node_types
        .iter_mut()
        .find_map(|ty| ty.vector.iter().position(|i| i.id == id).map(|at| (ty, at)));
    let Some((ty, at)) = found else {
        txn.delete(Cf::Meta, job.to_vec());
        return Ok(());
    };
    let index = &ty.vector[at];
    let (lo, hi) = NodeId::type_range(0, ty.id)?;
    let cursor = job_cursor(&cursor)?;
    let start = cursor.map_or(lo.0, |(last, _)| last.0 + 1);
    let keys = take_keys(batch, |visit| {
        txn.visit_range(
            Cf::Node,
            &start.to_be_bytes(),
            &(hi.0 + 1).to_be_bytes(),
            |key, _| visit(key),
        )
    })?;
    let column = ty.column(&index.property);
    // Each node is read once: leave the block cache to the queries.
    let cold = txn.set_cold_reads(true);
    for node in &keys {
        let Some(bytes) = txn.get_for_update(Cf::Node, node)? else {
            continue;
        };
        let value = decode_node_field(&bytes, column, &index.property)?;
        if let Some(code) = code(index, Some(&value)) {
            let key = key(id, node_id_value(node)?);
            txn.put(Cf::VectorIdx, key.to_vec(), code);
        }
    }
    txn.set_cold_reads(cold);
    match keys.last() {
        Some(last) if keys.len() == batch => {
            let seen = cursor.map_or(0, |(_, seen)| seen);
            let percent = live_percent(txn, ty.id, node_id_value(last)?)?.max(seen);
            txn.put(Cf::Meta, job.to_vec(), [&last[..], &[percent]].concat());
        }
        _ => {
            ty.vector[at].populating = false;
            // Same schema, so the version stays.
            catalog::store(txn, &catalog)?;
            txn.delete(Cf::Meta, job.to_vec());
        }
    }
    Ok(())
}

/// A `vector-drop/<id>` job: one range tombstone. Nothing writes under a
/// dropped id, for the reasons `fulltext::drop_job` gives.
pub(crate) fn drop_job(txn: &mut Txn, job: &[u8]) -> Result<(), GraphError> {
    txn.get_for_update(Cf::Meta, job)?;
    let id = job_id(job, DROP_JOB)?;
    let from = id.to_be_bytes().to_vec();
    // The largest id is never reached: at most `MAX_INDEXES` ids are in use at once.
    let to = id.saturating_add(1).to_be_bytes().to_vec();
    txn.delete_index_range(Cf::VectorIdx, from, to);
    txn.delete(Cf::Meta, job.to_vec());
    Ok(())
}

/// Build progress: 100 when queries may use the index.
pub fn population_percent(txn: &Txn, ty: TypeId, index: &VectorIndex) -> Result<u8, StoreError> {
    if !index.populating {
        return Ok(100);
    }
    build_percent(txn, ty, &job_key(BUILD_JOB, index.id))
}

/// Recompute every ready index from the rows and compare it with the stored
/// codes. Returns the indexes and the vectors checked.
pub fn audit(db: &Database) -> Result<(usize, u64), String> {
    let mut txn = db.begin();
    txn.set_cold_reads(true);
    let catalog = catalog::load(&mut txn).map_err(|e| e.to_string())?;
    let (mut indexes, mut vectors) = (0, 0);
    for ty in &catalog.node_types {
        let (lo, hi) = NodeId::type_range(0, ty.id).map_err(|e| e.to_string())?;
        for index in ty.vector.iter().filter(|index| !index.populating) {
            let mut expected = 0u64;
            let mut stored = 0u64;
            let mut wrong = None;
            txn.visit_range::<GraphError>(
                Cf::Node,
                &lo.0.to_be_bytes(),
                &(hi.0 + 1).to_be_bytes(),
                |node, bytes| {
                    let value =
                        decode_node_field(bytes, ty.column(&index.property), &index.property)?;
                    let code = code(index, Some(&value));
                    expected += u64::from(code.is_some());
                    let node = node_id_value(node)?;
                    if txn.get(Cf::VectorIdx, &key(index.id, node))? != code {
                        wrong.get_or_insert(node);
                    }
                    Ok(())
                },
            )
            .and_then(|()| {
                txn.visit_range_uncached::<GraphError>(
                    Cf::VectorIdx,
                    &index.id.to_be_bytes(),
                    &(index.id + 1).to_be_bytes(),
                    |_, _| {
                        stored += 1;
                        Ok(())
                    },
                )
            })
            .map_err(|e| e.to_string())?;
            if wrong.is_some() || stored != expected {
                return Err(format!(
                    "vector index {} disagrees with its nodes: {stored} entries, {expected} expected",
                    index.name
                ));
            }
            indexes += 1;
            vectors += stored;
        }
    }
    Ok((indexes, vectors))
}
