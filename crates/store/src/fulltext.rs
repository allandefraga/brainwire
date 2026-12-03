//! Full-text index declarations: DDL, ontology `fulltext_fields`, ids and jobs.
//!
//! A declaration starts `Populating` with a `fulltext-build/<id>` job; a drop
//! removes it from the catalog at once and leaves `fulltext-drop/<id>` to
//! delete its keys. See docs/design/2026-12-04-fulltext-bm25-design.md §1, §8.

use std::collections::BTreeSet;

use brainwire_core::fulltext::{Analyzer, MAX_FIELDS, MAX_INDEXES};
use brainwire_core::schema::{Catalog, FulltextIndex, FulltextState, GraphMapping};

use crate::catalog::{self, index_name_exists, store_next};
use crate::db::StoreError;
use crate::graph::GraphError;
use crate::txn::{Cf, Txn};

pub(crate) const BUILD_JOB: &[u8] = b"fulltext-build/";
pub(crate) const DROP_JOB: &[u8] = b"fulltext-drop/";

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
    let mut used: BTreeSet<u32> = catalog
        .node_types
        .iter()
        .flat_map(|ty| ty.fulltext.iter().map(|index| index.id))
        .collect();
    txn.visit_prefix::<StoreError>(Cf::Meta, DROP_JOB, |key, _| {
        if let Ok(id) = <[u8; 4]>::try_from(&key[DROP_JOB.len()..]) {
            used.insert(u32::from_be_bytes(id));
        }
        Ok(())
    })?;
    (0..=u32::MAX)
        .find(|id| !used.contains(id))
        .ok_or_else(|| StoreError::Catalog("no ids left for full-text indexes".into()))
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
    ty.fulltext.push(FulltextIndex { id, ..index });
    txn.put(Cf::Meta, job_key(BUILD_JOB, id), Vec::new());
    Ok(())
}

/// Remove a declaration and queue its key cleanup. The caller stores the catalog.
fn remove(txn: &mut Txn, catalog: &mut Catalog, name: &str) -> bool {
    for ty in &mut catalog.node_types {
        if let Some(position) = ty.fulltext.iter().position(|index| index.name == name) {
            let id = ty.fulltext.remove(position).id;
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
