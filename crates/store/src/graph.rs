//! Graph operations on a transaction (spec 1.2): nodes by primary key, edges
//! mirrored in `out` and `in`, detach delete, and the invariant check used by
//! the crash test.

use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use brainwire_core::acl::{AclError, ElementTables, NodeAcl, ReadVisibility, MAX_ACL_BYTES};
use brainwire_core::codec::{
    decode_row, decode_row_field, encode_row, estimate_row_allocation,
    estimate_row_field_allocation, locate_row_field, Row,
};
use brainwire_core::ids::{EdgeId, EdgeTypeId, IdError, NodeId, TypeId};
use brainwire_core::keys::{get_bytes, get_u16, get_u64, put_bytes, put_u16, put_u64};
use brainwire_core::schema::{
    Catalog, Column, EdgeType, GraphMapping, NodeType, RelationshipIndexState,
};
use brainwire_core::sparse::{
    Rows, SparseMatrix, SparseMatrixBuilder, SparseMatrixError, Weighted,
};
use brainwire_core::temporal::Temporal;
use brainwire_core::value::Value;

use crate::db::{Database, StoreError};
use crate::txn::{Cf, SortedReader, Txn, TxnError};

pub use crate::relationship_index::visit as visit_relationship_index;

pub(crate) const CATALOG_KEY: &[u8] = b"catalog";
pub(crate) const INDEX_READY_KEY: &[u8] = b"scalar-index-v2-ready";
pub(crate) const MAX_ATOMIC_BACKFILL_KEYS: usize = 100_000;

#[derive(Debug, thiserror::Error)]
pub enum GraphError {
    #[error("unknown label {0}")]
    UnknownLabel(String),
    #[error("unknown edge type {0}")]
    UnknownEdgeType(String),
    #[error("edge type {0} does not connect these labels")]
    BadSignature(String),
    #[error("property {0} is reserved")]
    ReservedProperty(String),
    #[error("property {0} {1}")]
    UnstorableProperty(String, &'static str),
    #[error("property {owner}.{field} requires {expected}")]
    PropertyType {
        owner: String,
        field: String,
        expected: &'static str,
    },
    #[error(transparent)]
    Acl(#[from] AclError),
    #[error("node {0:?} not found")]
    NodeNotFound(NodeId),
    #[error(
        "scalar index backfill exceeds {MAX_ATOMIC_BACKFILL_KEYS} keys; use a bounded migration"
    )]
    IndexBackfillTooLarge,
    #[error("{0}")]
    Catalog(String),
    #[error(transparent)]
    Id(#[from] IdError),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Txn(#[from] TxnError),
}

pub struct NodeRecord {
    pub id: NodeId,
    pub entity_id: String,
    pub row: Row,
}

/// Lightweight cardinality information for observability and the backoffice.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GraphStats {
    pub nodes: u64,
    pub edges: u64,
}

/// A rebuildable CSR view of one graph (or one relationship type).
#[derive(Debug, Clone, PartialEq)]
pub struct SparseGraphProjection {
    pub nodes: Vec<NodeId>,
    pub matrix: SparseMatrix,
    pub relationship_count: usize,
    pub scanned_relationship_count: usize,
    pub out_degrees: Vec<u64>,
    pub in_degrees: Vec<u64>,
}

impl SparseGraphProjection {
    /// Returns `(NodeId, score)` pairs in the same stable order as `nodes`.
    pub fn pagerank(
        &self,
        iterations: usize,
        damping: f32,
    ) -> Result<Vec<(NodeId, f32)>, SparseMatrixError> {
        if self.nodes.len() != self.matrix.shape().0 {
            return Err(SparseMatrixError::VectorLength {
                expected: self.matrix.shape().0,
                actual: self.nodes.len(),
            });
        }
        Ok(self
            .nodes
            .iter()
            .copied()
            .zip(self.matrix.pagerank(iterations, damping)?)
            .collect())
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ProjectionError {
    #[error("projection interrupted by caller control")]
    Interrupted,
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Graph(#[from] GraphError),
    #[error(transparent)]
    Matrix(#[from] SparseMatrixError),
    #[error("edge references a node missing from the node column family")]
    MissingNode,
    #[error("projection exceeds {resource} limit ({limit})")]
    Limit {
        resource: &'static str,
        limit: usize,
    },
    #[error(
        "projection allocation guard exceeded: attempted {attempted} bytes, limit {limit} bytes"
    )]
    MemoryLimit { limit: usize, attempted: usize },
    #[error("invalid projection: {0}")]
    Invalid(String),
}

/// Limits bound cardinality, not total process memory. Every node is included;
/// max_relationships bounds all outgoing records scanned, before type filtering.
#[derive(Debug, Clone)]
pub struct ProjectionOptions {
    pub relationship_type: Option<EdgeTypeId>,
    pub weight_property: Option<String>,
    pub max_nodes: usize,
    pub max_relationships: usize,
    /// Conservative construction allocation guard, not process RSS.
    pub max_bytes: usize,
}

impl Default for ProjectionOptions {
    fn default() -> Self {
        Self {
            relationship_type: None,
            weight_property: None,
            max_nodes: 100_000,
            max_relationships: 1_000_000,
            max_bytes: usize::MAX,
        }
    }
}

/// Build an ephemeral projection using the caller's snapshot and write overlay.
/// Missing weights default to one; explicit weights must be nonnegative finite
/// numbers representable as f32. Zero-weight edges count toward degrees, but
/// have no influence in the matrix. No registry or cached state is created.
pub fn sparse_projection(
    txn: &Txn<'_>,
    options: &ProjectionOptions,
) -> Result<SparseGraphProjection, ProjectionError> {
    sparse_projection_with_control(txn, options, |_| Ok(()))
}

/// Control receives conservative allocation deltas before allocation and zero
/// at scan/construction checkpoints. Caller errors stop the read-only projection.
pub fn sparse_projection_with_control(
    txn: &Txn<'_>,
    options: &ProjectionOptions,
    control: impl FnMut(usize) -> Result<(), ProjectionError>,
) -> Result<SparseGraphProjection, ProjectionError> {
    sparse_projection_with_visibility_and_control(txn, options, None, control)
}

/// What one projection may hold, and who is told before it grows.
struct Meter<'a> {
    control: &'a mut dyn FnMut(usize) -> Result<(), ProjectionError>,
    held: usize,
    limit: usize,
}
impl Meter<'_> {
    fn reserve(&mut self, bytes: usize) -> Result<(), ProjectionError> {
        (self.control)(bytes)?;
        self.held = self.held.saturating_add(bytes);
        if self.held > self.limit {
            return Err(ProjectionError::MemoryLimit {
                limit: self.limit,
                attempted: self.held,
            });
        }
        Ok(())
    }
}

/// The scan behind every projection: the visible nodes in id order, then each visible
/// relationship between two of them, in key order, as `(row, column, weight)`.
///
/// Private node ACLs are filtered before anything is built from them. A restricted reader's
/// limits, bytes included, count what it sees: a hidden node or relationship charged to
/// them would tell how many there are (M4). The deadline bounds the scan.
struct Scan<'a, 'db> {
    txn: &'a Txn<'db>,
    options: &'a ProjectionOptions,
    visibility: Option<&'a Arc<ReadVisibility>>,
    catalog: Option<Catalog>,
    nodes: Vec<NodeId>,
}

impl<'a, 'db> Scan<'a, 'db> {
    fn nodes(
        txn: &'a Txn<'db>,
        options: &'a ProjectionOptions,
        visibility: Option<&'a Arc<ReadVisibility>>,
        meter: &mut Meter<'_>,
    ) -> Result<Self, ProjectionError> {
        if let Some(policy) = visibility {
            policy
                .validate()
                .map_err(|e| ProjectionError::Invalid(e.to_string()))?;
        }
        meter.reserve(0)?;
        if options.max_nodes == 0 || options.max_relationships == 0 {
            return Err(ProjectionError::Invalid("limits must be positive".into()));
        }
        let catalog: Option<Catalog> = txn
            .get(Cf::Meta, CATALOG_KEY)?
            .map(|bytes| serde_json::from_slice(&bytes).map_err(catalog_error))
            .transpose()?;
        if options.relationship_type.is_some_and(|id| {
            catalog
                .as_ref()
                .is_none_or(|c| !c.edge_types.iter().any(|t| t.id == id))
        }) {
            return Err(ProjectionError::Invalid("unknown relationship type".into()));
        }
        let mut nodes = Vec::new();
        let mut judge = match (visibility, &catalog) {
            (Some(policy), Some(catalog)) => Some(NodeJudge::new(txn, catalog, policy)?),
            _ => None,
        };
        txn.visit_prefix::<ProjectionError>(Cf::Node, &[], |key, _| {
            meter.reserve(0)?;
            let id = node_id_value(key)?;
            if visibility.is_some() {
                let judged = judge.as_mut().map(|judge| judge.visible(id, |_| Ok(())));
                if !judged.unwrap_or(Ok::<_, ProjectionError>(false))? {
                    return Ok(());
                }
            }
            // The id, the degrees, the row, and what the algorithms hold per node.
            meter.reserve(128)?;
            if nodes.len() == options.max_nodes {
                return Err(ProjectionError::Limit {
                    resource: "maxNodes",
                    limit: options.max_nodes,
                });
            }
            nodes.push(id);
            Ok(())
        })?;
        drop(judge);
        Ok(Self {
            txn,
            options,
            visibility,
            catalog,
            nodes,
        })
    }

    /// Returns how many relationships were scanned, visible or not.
    fn relationships(
        &self,
        meter: &mut Meter<'_>,
        mut each: impl FnMut(usize, usize, f64, &mut Meter<'_>) -> Result<(), ProjectionError>,
    ) -> Result<usize, ProjectionError> {
        let Self {
            txn,
            options,
            visibility,
            catalog,
            nodes,
        } = self;
        let visibility = *visibility;
        let (mut scanned, mut selected, mut widest) = (0, 0, 0);
        let mut last: Option<(NodeId, Option<usize>)> = None;
        txn.visit_prefix::<ProjectionError>(Cf::Out, &[], |key, value| {
            meter.reserve(0)?;
            if visibility.is_none() && scanned == options.max_relationships {
                return Err(ProjectionError::Limit {
                    resource: "maxRelationships",
                    limit: options.max_relationships,
                });
            }
            scanned += 1;
            if key.len() != 26 {
                return Err(StoreError::Corrupt("edge key length".into()).into());
            }
            let (source, edge_type, target, _) = decode_edge_key(key)?;
            if options
                .relationship_type
                .is_some_and(|expected| expected != edge_type)
            {
                return Ok(());
            }
            let row = match last {
                Some((known, row)) if known == source => row,
                _ => nodes.binary_search(&source).ok(),
            };
            last = Some((source, row));
            let col = nodes.binary_search(&target).ok();
            let (Some(row), Some(col)) = (row, col) else {
                // An end a restricted reader does not have may only be hidden from it.
                return match visibility {
                    Some(_) => Ok(()),
                    None => Err(ProjectionError::MissingNode),
                };
            };
            if let Some(policy) = visibility.filter(|p| p.tables_engaged()) {
                let record = decode_row(value).map_err(StoreError::from)?;
                if !edge_row_readable(catalog.as_ref(), edge_type, &record, policy) {
                    return Ok(());
                }
            }
            let weight = if let Some(name) = &options.weight_property {
                let edge_schema = catalog
                    .as_ref()
                    .and_then(|c| c.edge_types.iter().find(|ty| ty.id == edge_type))
                    .ok_or_else(|| StoreError::Corrupt("edge type absent from catalog".into()))?;
                let estimate = estimate_row_allocation(value)
                    .map_err(StoreError::from)?
                    .checked_add(value.len())
                    .ok_or_else(|| StoreError::Corrupt("edge allocation estimate overflow".into()))?;
                // One is decoded at a time.
                if estimate > widest {
                    meter.reserve(estimate - widest)?;
                    widest = estimate;
                }
                let record = decode_row(value).map_err(StoreError::from)?;
                let stored = |name: &str| {
                    edge_schema
                        .columns
                        .iter()
                        .find(|c| c.name == name)
                        .and_then(|c| record.columns.get(&c.id))
                        .or_else(|| record.extra.get(name))
                };
                // A hidden weight is a missing one.
                let hidden = match visibility {
                    None => false,
                    Some(policy) => property_hidden::<_, ProjectionError>(
                        policy,
                        name,
                        || Ok(edge_tables(catalog.as_ref(), edge_type, &record)),
                        |writer| Ok(stored(writer).cloned()),
                    )?,
                };
                let property = stored(name).filter(|_| !hidden);
                let number = match property {
                    None => 1.0,
                    Some(Value::Int(v)) => *v as f64,
                    Some(Value::Float(v)) => *v,
                    _ => {
                        return Err(ProjectionError::Invalid(format!(
                            "weight property {name} must be numeric"
                        )))
                    }
                };
                let weight = number as f32;
                if !number.is_finite()
                    || number < 0.0
                    || !weight.is_finite()
                    || (number > 0.0 && weight == 0.0)
                {
                    return Err(ProjectionError::Invalid(format!(
                        "weight property {name} must be finite, non-negative and representable as f32"
                    )));
                }
                number
            } else {
                1.0
            };
            // A restricted reader's limit counts the relationships it sees.
            if visibility.is_some() && selected == options.max_relationships {
                return Err(ProjectionError::Limit {
                    resource: "maxRelationships",
                    limit: options.max_relationships,
                });
            }
            selected += 1;
            each(row, col, weight, meter)
        })?;
        meter.reserve(0)?;
        Ok(scanned)
    }
}

/// [`sparse_projection_with_control`] of what `visibility` lets its reader see.
pub fn sparse_projection_with_visibility_and_control(
    txn: &Txn<'_>,
    options: &ProjectionOptions,
    visibility: Option<&Arc<ReadVisibility>>,
    mut control: impl FnMut(usize) -> Result<(), ProjectionError>,
) -> Result<SparseGraphProjection, ProjectionError> {
    let mut meter = Meter {
        control: &mut control,
        held: 0,
        limit: options.max_bytes,
    };
    let scan = Scan::nodes(txn, options, visibility, &mut meter)?;
    let n = scan.nodes.len();
    let (mut out_degrees, mut in_degrees) = (vec![0; n], vec![0; n]);
    let mut selected = 0;
    // The rows are part of what was reserved per node.
    let mut matrix = SparseMatrixBuilder::new(n, n, &mut |_| Ok::<_, ProjectionError>(()))?;
    let scanned = scan.relationships(&mut meter, |row, col, weight, meter| {
        selected += 1;
        out_degrees[row] += 1;
        in_degrees[col] += 1;
        matrix.add(row, col, weight as f32, &mut |bytes| meter.reserve(bytes))
    })?;
    let matrix = matrix.finish(&mut |bytes| meter.reserve(bytes))?;
    meter.reserve(0)?;
    Ok(SparseGraphProjection {
        matrix,
        nodes: scan.nodes,
        relationship_count: selected,
        scanned_relationship_count: scanned,
        out_degrees,
        in_degrees,
    })
}

/// The nodes of a projection and every relationship of its own, parallel ones and those of
/// weight zero included, with its weight in full: what a weighted shortest path needs.
pub fn weighted_projection(
    txn: &Txn<'_>,
    options: &ProjectionOptions,
    visibility: Option<&Arc<ReadVisibility>>,
    mut control: impl FnMut(usize) -> Result<(), ProjectionError>,
) -> Result<(Vec<NodeId>, Rows<Weighted>), ProjectionError> {
    let mut meter = Meter {
        control: &mut control,
        held: 0,
        limit: options.max_bytes,
    };
    let scan = Scan::nodes(txn, options, visibility, &mut meter)?;
    let n = scan.nodes.len();
    let mut rows = Rows::with_rows(n, &mut |_| Ok::<_, ProjectionError>(()))?;
    let end = |rows: &mut Rows<Weighted>, below: usize| {
        while rows.len() < below {
            let keep = rows.open_row().len();
            rows.end_row(keep);
        }
    };
    scan.relationships(&mut meter, |row, col, weight, meter| {
        end(&mut rows, row);
        rows.push(Weighted::new(col as u32, weight), &mut |bytes| {
            meter.reserve(bytes)
        })
    })?;
    end(&mut rows, n);
    Ok((scan.nodes, rows))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EdgeRef {
    pub edge_type: EdgeTypeId,
    pub other: NodeId,
    pub id: EdgeId,
}

pub(crate) fn catalog_error(e: impl std::fmt::Display) -> StoreError {
    StoreError::Catalog(e.to_string())
}

impl Database {
    /// Builds an in-memory CSR adjacency projection from the durable graph.
    /// Node order is stable because RocksDB keys are scanned in NodeId order.
    /// The projection is disposable and can be rebuilt after a restart.
    pub fn sparse_projection(
        &self,
        relationship_type: Option<EdgeTypeId>,
    ) -> Result<SparseGraphProjection, ProjectionError> {
        sparse_projection(
            &self.begin(),
            &ProjectionOptions {
                relationship_type,
                ..ProjectionOptions::default()
            },
        )
    }

    /// Count persisted graph entities without decoding every node or edge.
    /// The count runs in a read-only snapshot and therefore does not create a
    /// commit or participate in conflict detection.
    pub fn stats(&self) -> Result<GraphStats, StoreError> {
        let txn = self.begin();
        if let Some(counts) = txn.counts()? {
            return Ok(GraphStats {
                nodes: counts.total_nodes(),
                edges: counts.total_edges(),
            });
        }
        let mut stats = GraphStats { nodes: 0, edges: 0 };
        txn.visit_prefix::<StoreError>(Cf::Node, &[], |_, _| {
            stats.nodes += 1;
            Ok(())
        })?;
        txn.visit_prefix::<StoreError>(Cf::Out, &[], |_, _| {
            stats.edges += 1;
            Ok(())
        })?;
        Ok(stats)
    }

    pub fn catalog(&self) -> Result<Option<Catalog>, StoreError> {
        match self.begin().get(Cf::Meta, CATALOG_KEY)? {
            Some(bytes) => serde_json::from_slice(&bytes)
                .map(Some)
                .map_err(catalog_error),
            None => Ok(None),
        }
    }

    pub fn scalar_indexes_ready(&self) -> Result<bool, StoreError> {
        scalar_indexes_ready(&self.begin())
    }

    pub fn apply_ontology(&self, mapping: &GraphMapping) -> Result<Catalog, GraphError> {
        self.apply_ontology_with(mapping, true)
    }

    /// The catalog [`Self::apply_ontology`] would leave, with the same checks and nothing written.
    pub fn plan_ontology(&self, mapping: &GraphMapping) -> Result<Catalog, GraphError> {
        self.stage_ontology(&mut self.begin(), mapping, true)
    }

    /// [`Self::apply_ontology`] for a replica: its indexes leave the infinities out, as those of
    /// every replica did before v0.46. The leader decides which index keys all of them get, so
    /// they must agree, also while a cluster is upgraded one server at a time.
    pub fn apply_replica_ontology(&self, mapping: &GraphMapping) -> Result<Catalog, GraphError> {
        self.apply_ontology_with(mapping, false)
    }

    fn apply_ontology_with(
        &self,
        mapping: &GraphMapping,
        extended: bool,
    ) -> Result<Catalog, GraphError> {
        let mut txn = self.begin();
        let next = self.stage_ontology(&mut txn, mapping, extended)?;
        txn.commit()?;
        Ok(next)
    }

    /// Stages the catalog that follows `mapping`, and its indexes. `extended`: of a standalone
    /// graph ([`Self::apply_replica_ontology`] says what differs).
    pub(crate) fn stage_ontology(
        &self,
        txn: &mut Txn<'_>,
        mapping: &GraphMapping,
        extended: bool,
    ) -> Result<Catalog, GraphError> {
        let previous: Option<Catalog> = match txn.get_for_update(Cf::Meta, CATALOG_KEY)? {
            Some(bytes) => Some(serde_json::from_slice(&bytes).map_err(catalog_error)?),
            None => None,
        };
        let mut next = Catalog::apply(mapping, previous.as_ref()).map_err(catalog_error)?;
        if next.has_property_types() != self.has_typed_property_format() {
            return Err(GraphError::Catalog(
                "typed properties require a fresh standalone graph".into(),
            ));
        }
        crate::fulltext::reconcile_ontology(txn, mapping, &mut next)?;
        // Scalar names from the ontology must not take a name a relationship
        // or a full-text or vector index already holds.
        let other_names: HashSet<_> = next
            .edge_types
            .iter()
            .flat_map(|ty| ty.property_indexes.iter().map(|index| index.name.as_str()))
            .chain(
                next.node_types
                    .iter()
                    .flat_map(|ty| ty.fulltext.iter().map(|index| index.name.as_str())),
            )
            .chain(
                next.node_types
                    .iter()
                    .flat_map(|ty| ty.vector.iter().map(|index| index.name.as_str())),
            )
            .collect();
        if !other_names.is_empty() {
            for ty in &next.node_types {
                for field in &ty.indexed {
                    let name = ty.index_name(field);
                    if other_names.contains(name.as_str()) {
                        return Err(GraphError::Catalog(format!(
                            "an index named {name} already exists"
                        )));
                    }
                }
            }
        }
        let mut rebuilt = Vec::new();
        let mut deferred = Vec::new();
        let was_ready = scalar_indexes_ready(txn)?;
        let mut backfilled = 0;
        // A new declaration is backfilled in the same atomic batch as the
        // catalog. Old databases have no marker, so their entire declaration
        // set is rebuilt before a query may trust the index.
        for ty in &next.node_types {
            for field in &ty.indexed {
                let already_indexed = was_ready
                    && previous
                        .as_ref()
                        .and_then(|old| old.node_type(&ty.label))
                        .is_some_and(|old| old.indexed.contains(field));
                if already_indexed {
                    continue;
                }
                let prefix = index_field_prefix(ty.id, field);
                rebuilt.push((ty.id, field.clone()));
                match stage_index(txn, ty, field, &prefix, extended, &mut backfilled) {
                    // Too many for one transaction: built online, as `CREATE INDEX` is.
                    Err(GraphError::IndexBackfillTooLarge) if extended => {
                        crate::catalog::queue_build(txn, &prefix)?;
                        deferred.push((ty.id, field.clone()));
                    }
                    staged => staged?,
                }
            }
        }
        // An index the new ontology no longer declares. A replica runs no jobs, and nothing writes
        // to it beside this.
        for old in previous.iter().flat_map(|old| &old.node_types) {
            let kept = |field| {
                let ty = next.node_types.iter().find(|ty| ty.id == old.id);
                ty.is_some_and(|ty| ty.indexed.contains(field))
            };
            for field in old.indexed.iter().filter(|field| !kept(field)) {
                let prefix = index_field_prefix(old.id, field);
                if extended {
                    crate::catalog::queue_drop(txn, &prefix);
                } else {
                    let end = crate::txn::prefix_end(&prefix).expect("ends with a length mark");
                    txn.delete_index_range(Cf::Idx, prefix, end);
                }
            }
        }
        for (id, field) in rebuilt {
            if let Some(ty) = next.node_types.iter_mut().find(|ty| ty.id == id) {
                ty.populating.retain(|f| *f != field);
                ty.extended_indexes.retain(|f| *f != field);
                if deferred.contains(&(id, field.clone())) {
                    ty.populating.push(field.clone());
                }
                if extended {
                    ty.extended_indexes.push(field);
                }
            }
        }
        txn.put(
            Cf::Meta,
            CATALOG_KEY.to_vec(),
            serde_json::to_vec(&next).map_err(catalog_error)?,
        );
        txn.put(Cf::Meta, INDEX_READY_KEY.to_vec(), vec![2]);
        txn.delete(Cf::Meta, b"scalar-index-v1-ready".to_vec());
        Ok(next)
    }
}

/// Write the whole index of `ty.field` in `txn`; nothing is staged when it takes more changes
/// than one transaction may hold.
fn stage_index(
    txn: &mut Txn,
    ty: &NodeType,
    field: &str,
    prefix: &[u8],
    extended: bool,
    backfilled: &mut usize,
) -> Result<(), GraphError> {
    let mut changes = *backfilled;
    let mut count = || {
        if changes == MAX_ATOMIC_BACKFILL_KEYS {
            return Err(GraphError::IndexBackfillTooLarge);
        }
        changes += 1;
        Ok(())
    };
    // A declaration may have been removed and later reintroduced.
    // Clear that field's old keys before rebuilding; otherwise a
    // deleted/changed node could reappear as a stale candidate.
    let mut obsolete = Vec::new();
    txn.visit_prefix_for_update::<GraphError>(Cf::Idx, prefix, |key, _| {
        count()?;
        obsolete.push(key.to_vec());
        Ok(())
    })?;
    let mut keys = Vec::new();
    txn.visit_prefix_for_update::<GraphError>(Cf::Node, &[], |key, bytes| {
        let id = node_id_value(key)?;
        if id.type_id() == ty.id {
            let (_, row) = decode_node(bytes)?;
            for index_key in index_keys(prefix, &row, ty, field, id, extended) {
                count()?;
                keys.push(index_key);
            }
        }
        Ok(())
    })?;
    *backfilled = changes;
    crate::catalog::clear_jobs(txn, prefix);
    for key in obsolete {
        txn.delete(Cf::Idx, key);
    }
    for key in keys {
        txn.put(Cf::Idx, key, Vec::new());
    }
    Ok(())
}

/// The catalog as `txn` sees it, if any.
pub(crate) fn read_catalog(txn: &Txn) -> Result<Option<Catalog>, StoreError> {
    txn.get(Cf::Meta, CATALOG_KEY)?
        .map(|bytes| serde_json::from_slice(&bytes).map_err(catalog_error))
        .transpose()
}

pub(crate) fn node_key(id: NodeId) -> Vec<u8> {
    id.0.to_be_bytes().to_vec()
}

pub(crate) fn index_field_prefix(ty: TypeId, field: &str) -> Vec<u8> {
    let mut key = Vec::new();
    put_u16(&mut key, ty.0);
    put_bytes(&mut key, field.as_bytes());
    key
}

pub(crate) fn index_value(value: &Value) -> Option<Vec<u8>> {
    match value {
        // Integral finite floats share the exact i64 key when representable.
        // This matches Cypher's precise int/float comparison, including -0.0.
        Value::Int(value) => {
            let mut key = vec![b'i'];
            key.extend(value.to_be_bytes());
            Some(key)
        }
        Value::Float(value) if value.is_finite() => {
            if value.fract() == 0.0
                && *value >= -9223372036854775808.0
                && *value < 9223372036854775808.0
            {
                index_value(&Value::Int(*value as i64))
            } else {
                let mut key = vec![b'f'];
                key.extend(value.to_bits().to_be_bytes());
                Some(key)
            }
        }
        Value::Bool(value) => Some(vec![b'b', u8::from(*value)]),
        Value::Str(value) => {
            let mut encoded = vec![b's'];
            put_bytes(&mut encoded, value.as_bytes());
            Some(encoded)
        }
        Value::Temporal(value) => Some(temporal_key(value).0),
        _ => None,
    }
}

/// The index key of a temporal value: a letter for its type, then bytes that sort as its
/// values do. Two values have one key exactly when `=` holds between them. Also how many of
/// the bytes are the instant: what follows only tells equal instants apart, in no order a
/// range may rely on. A named zone has no offset in its key: rules may change between releases.
fn temporal_key(value: &Temporal) -> (Vec<u8>, usize) {
    let small = |v: i32| (v as u32 ^ 1 << 31).to_be_bytes();
    let large = |v: i64| (v as u64 ^ 1 << 63).to_be_bytes();
    let mut key = vec![];
    let mut put = |bytes: &[u8]| key.extend_from_slice(bytes);
    let mut rest = vec![];
    match *value {
        Temporal::Date(days) => {
            put(b"D");
            put(&large(days));
        }
        Temporal::LocalTime(nanos) => {
            put(b"C");
            put(&large(nanos));
        }
        Temporal::Time { nanos, offset } => {
            put(b"T");
            put(&large(nanos - i64::from(offset) * 1_000_000_000));
            rest.extend(small(offset));
        }
        Temporal::LocalDateTime { seconds, nanos } => {
            put(b"L");
            put(&large(seconds));
            put(&nanos.to_be_bytes());
        }
        Temporal::DateTime {
            seconds,
            nanos,
            offset,
            zone,
        } => {
            put(b"Z");
            put(&large(seconds));
            put(&nanos.to_be_bytes());
            match zone {
                None => {
                    rest.push(0);
                    rest.extend(small(offset));
                }
                Some(zone) => {
                    rest.push(1);
                    put_bytes(&mut rest, zone.name().as_bytes());
                }
            }
        }
        // Equality only: a duration has no order.
        Temporal::Duration {
            months,
            days,
            seconds,
            nanos,
        } => {
            put(b"P");
            put(&large(months));
            put(&large(days));
            put(&large(seconds));
            put(&nanos.to_be_bytes());
        }
    }
    let instant = key.len();
    key.extend(rest);
    (key, instant)
}

/// The key a range over dates or times starts or ends at; `None` for a duration.
pub(crate) fn temporal_bound(value: &Temporal) -> Option<Vec<u8>> {
    value.kind()?;
    let (mut key, instant) = temporal_key(value);
    key.truncate(instant);
    Some(key)
}

/// Bytes of a text that an index keeps as they are.
const TEXT_HEAD: usize = 256;

/// What the entries of `text`, and of every text with the same first [`TEXT_HEAD`] bytes,
/// begin with: a bound that a range or prefix read of longer texts may start or end at.
fn text_head(text: &str) -> Vec<u8> {
    let mut key = vec![b's'];
    put_bytes(&mut key, &text.as_bytes()[..text.len().min(TEXT_HEAD)]);
    key.truncate(key.len() - 2);
    key
}

/// [`index_value`], and what only an index of v0.46 or later has
/// ([`NodeType::index_extended`]). The infinities: their bits sort after those of every
/// finite float of their sign. A long text as its first bytes and a digest of all of it, so
/// that the index stays small, equality stays exact, and a range still finds a superset.
fn scalar_index_value(value: &Value, extended: bool) -> Option<Vec<u8>> {
    match value {
        Value::Str(text) if extended && text.len() > TEXT_HEAD => {
            let mut key = text_head(text);
            // After the end mark of a text that is exactly the head: that one sorts first.
            key.extend([0x00, 0x02]);
            key.extend(&Sha256::digest(text)[..16]);
            Some(key)
        }
        Value::Float(value) if extended && value.is_infinite() => {
            Some([b"f".as_slice(), &value.to_bits().to_be_bytes()].concat())
        }
        value => index_value(value),
    }
}

/// Distinct elements of a list with an index entry each. A longer one (an embedding, say) has
/// a single entry instead, which makes its node a candidate for every element.
const MAX_LIST_ENTRIES: usize = 256;
/// What the entry of a list element, and that of a list too long for them, begins with. No
/// scalar begins with either, so a lookup or range over scalars never meets a list.
const ELEMENT: u8 = b'e';
const LONG_LIST: u8 = b'l';
/// The whole entry of a list with no element to index: every value that is not null has an
/// entry, so that an index can tell what [`visit_index_ordered`] cannot put in order.
const NO_ELEMENT: u8 = b'm';
/// The whole entry of a value that is no list and has no encoding (NaN, a map, bytes): only
/// [`visit_by_list_element`] asks whether there is one.
const OTHER: u8 = b'x';

/// The entries the index of `field` holds for node `id` with `row`, in order: none, one for a
/// value that is no list, or those of a list when the index has them ([`NodeType::index_extended`]).
pub(crate) fn index_keys(
    field_prefix: &[u8],
    row: &Row,
    ty: &NodeType,
    field: &str,
    id: NodeId,
    extended: bool,
) -> Vec<Vec<u8>> {
    let key = |parts: &[&[u8]]| {
        [&[field_prefix], parts, &[&id.0.to_be_bytes()]]
            .concat()
            .concat()
    };
    match property_value(row, ty, field) {
        Some(Value::List(items)) if extended => {
            // An element without an encoding (null, a list) equals no value a lookup takes.
            let mut elements: Vec<Vec<u8>> = Vec::new();
            for item in items {
                elements.extend(scalar_index_value(item, extended));
                if elements.len() > 2 * MAX_LIST_ENTRIES {
                    elements.sort_unstable();
                    elements.dedup();
                    if elements.len() > MAX_LIST_ENTRIES {
                        return vec![key(&[&[LONG_LIST]])];
                    }
                }
            }
            elements.sort_unstable();
            elements.dedup();
            if elements.is_empty() {
                return vec![key(&[&[NO_ELEMENT]])];
            }
            if elements.len() > MAX_LIST_ENTRIES {
                return vec![key(&[&[LONG_LIST]])];
            }
            elements.iter().map(|e| key(&[&[ELEMENT], e])).collect()
        }
        None | Some(Value::Null) => vec![],
        Some(value) => scalar_index_value(value, extended)
            .or(extended.then(|| vec![OTHER]))
            .map(|encoded| key(&[&encoded]))
            .into_iter()
            .collect(),
    }
}

pub(crate) fn property_value<'a>(row: &'a Row, ty: &NodeType, field: &str) -> Option<&'a Value> {
    ty.column(field)
        .and_then(|id| row.columns.get(&id))
        .or_else(|| row.extra.get(field))
}

/// Keep scalar, full-text and vector index entries exact for a node going from `old`
/// to `new` (`Row::default()` when absent). Every node-row writer calls this.
fn update_node_indexes(
    txn: &mut Txn<'_>,
    ty: &NodeType,
    id: NodeId,
    old: &Row,
    new: &Row,
) -> Result<(), GraphError> {
    for field in &ty.indexed {
        let prefix = index_field_prefix(ty.id, field);
        let open = ty.index_extended(field);
        if property_value(old, ty, field) == property_value(new, ty, field) {
            continue;
        }
        let old_keys = index_keys(&prefix, old, ty, field, id, open);
        let new_keys = index_keys(&prefix, new, ty, field, id, open);
        for key in &old_keys {
            if new_keys.binary_search(key).is_err() {
                txn.delete(Cf::Idx, key.clone());
            }
        }
        for key in new_keys {
            if old_keys.binary_search(&key).is_err() {
                txn.put(Cf::Idx, key, Vec::new());
            }
        }
    }
    crate::fulltext::maintain(txn, ty, id, old, new)?;
    crate::vector::maintain(txn, ty, id, old, new);
    Ok(())
}

fn pk_prefix(entity_id: &str) -> Vec<u8> {
    // The id, the terminator and the type id; one allocation for any key
    // without NUL bytes.
    let mut key = Vec::with_capacity(entity_id.len() + 4);
    put_bytes(&mut key, entity_id.as_bytes());
    key
}

pub(crate) fn pk_key(entity_id: &str, ty: TypeId) -> Vec<u8> {
    let mut key = pk_prefix(entity_id);
    put_u16(&mut key, ty.0);
    key
}

pub(crate) fn edge_key(a: NodeId, ty: EdgeTypeId, b: NodeId, id: EdgeId) -> Vec<u8> {
    let mut key = Vec::with_capacity(26);
    put_u64(&mut key, a.0);
    put_u16(&mut key, ty.0);
    put_u64(&mut key, b.0);
    put_u64(&mut key, id.0);
    key
}

pub(crate) fn decode_edge_key(
    key: &[u8],
) -> Result<(NodeId, EdgeTypeId, NodeId, EdgeId), StoreError> {
    let mut input = key;
    let a = get_u64(&mut input)?;
    let ty = get_u16(&mut input)?;
    let b = get_u64(&mut input)?;
    let id = get_u64(&mut input)?;
    Ok((NodeId(a), EdgeTypeId(ty), NodeId(b), EdgeId(id)))
}

pub(crate) fn node_id_value(bytes: &[u8]) -> Result<NodeId, StoreError> {
    let raw: [u8; 8] = bytes
        .try_into()
        .map_err(|_| StoreError::Corrupt("node id value".into()))?;
    Ok(NodeId(u64::from_be_bytes(raw)))
}

pub(crate) fn encode_node(entity_id: &str, row: &Row) -> Vec<u8> {
    let mut out = (entity_id.len() as u32).to_be_bytes().to_vec();
    out.extend_from_slice(entity_id.as_bytes());
    out.extend_from_slice(&encode_row(row));
    out
}

fn estimate_node_allocation(bytes: &[u8]) -> Result<usize, StoreError> {
    let corrupt = || StoreError::Corrupt("node value".into());
    let header: [u8; 4] = bytes
        .get(..4)
        .ok_or_else(corrupt)?
        .try_into()
        .map_err(|_| corrupt())?;
    let len = u32::from_be_bytes(header) as usize;
    let raw = bytes[4..].get(..len).ok_or_else(corrupt)?;
    std::str::from_utf8(raw).map_err(|_| corrupt())?;
    estimate_row_allocation(&bytes[4 + len..])?
        .checked_add(len)
        .and_then(|estimate| estimate.checked_add(std::mem::size_of::<NodeRecord>()))
        .and_then(|estimate| estimate.checked_add(bytes.len()))
        .ok_or_else(|| StoreError::Corrupt("node allocation estimate overflow".into()))
}

pub(crate) fn decode_node(bytes: &[u8]) -> Result<(String, Row), StoreError> {
    let corrupt = || StoreError::Corrupt("node value".into());
    let len: [u8; 4] = bytes
        .get(..4)
        .ok_or_else(corrupt)?
        .try_into()
        .map_err(|_| corrupt())?;
    let n = u32::from_be_bytes(len) as usize;
    let rest = &bytes[4..];
    let raw = rest.get(..n).ok_or_else(corrupt)?;
    let entity_id = String::from_utf8(raw.to_vec()).map_err(|_| corrupt())?;
    Ok((entity_id, decode_row(&rest[n..])?))
}

/// The row format reads back [`MAX_DEPTH`](brainwire_core::codec::MAX_DEPTH) levels and has no
/// tag for bytes.
fn check_storable(value: &Value, depth: usize) -> Result<(), &'static str> {
    match value {
        _ if depth > brainwire_core::codec::MAX_DEPTH => {
            Err("is nested too deep to be stored: the limit is 64 levels")
        }
        Value::Bytes(_) => {
            Err("holds bytes, which cannot be stored: store them as text, for example Base64")
        }
        Value::List(items) => items.iter().try_for_each(|v| check_storable(v, depth + 1)),
        Value::Map(map) => map.values().try_for_each(|v| check_storable(v, depth + 1)),
        _ => Ok(()),
    }
}

pub(crate) fn check_props(props: &BTreeMap<String, Value>) -> Result<(), GraphError> {
    match props.keys().find(|k| {
        k.as_bytes()
            .get(..4)
            .is_some_and(|p| p.eq_ignore_ascii_case(b"acl_"))
    }) {
        Some(k) => Err(GraphError::ReservedProperty(k.clone())),
        None => props.iter().try_for_each(|(k, value)| {
            check_storable(value, 0).map_err(|why| GraphError::UnstorableProperty(k.clone(), why))
        }),
    }
}

/// `check_props` for a relationship: its one writable reserved name is [`EDGE_SOURCES`], a
/// bounded list of table names (H2).
pub(crate) fn check_edge_props(props: &BTreeMap<String, Value>) -> Result<(), GraphError> {
    if !props.contains_key(EDGE_SOURCES) {
        return check_props(props);
    }
    let mut rest = props.clone();
    if let Some(sources) = rest.remove(EDGE_SOURCES) {
        let names = match &sources {
            Value::List(items) => items
                .iter()
                .map(|v| match v {
                    Value::Str(s) => Some(s.clone()),
                    _ => None,
                })
                .collect::<Option<Vec<String>>>(),
            _ => None,
        };
        let valid = names.is_some_and(|names| {
            NodeAcl {
                sources: names,
                ..NodeAcl::default()
            }
            .validate()
            .is_ok()
        });
        if !valid {
            return Err(GraphError::ReservedProperty(EDGE_SOURCES.into()));
        }
    }
    check_props(&rest)
}

/// Returns how many properties it set or removed.
pub(crate) fn apply_props(
    row: &mut Row,
    columns: &[Column],
    props: &BTreeMap<String, Value>,
) -> u64 {
    let mut set = 0;
    for (name, value) in props {
        set += match columns.iter().find(|c| &c.name == name).map(|c| c.id) {
            Some(id) if *value == Value::Null => {
                let old = row.columns.remove(&id);
                // A row written before this name was a column may still
                // carry the old value in `extra` (fix round 1, reviewer
                // Important 1): a property that gets promoted to a column
                // must not leave a stale value behind under its old home.
                let stale = row.extra.remove(name);
                u64::from(old.or(stale).is_some())
            }
            Some(id) => {
                row.columns.insert(id, value.clone());
                row.extra.remove(name);
                1
            }
            None if *value == Value::Null => u64::from(row.extra.remove(name).is_some()),
            None => {
                row.extra.insert(name.clone(), value.clone());
                1
            }
        };
    }
    set
}

pub(crate) fn check_property_types(
    row: &Row,
    columns: &[Column],
    owner: &str,
) -> Result<(), GraphError> {
    for column in columns {
        if let Some(kind) = column.property_type {
            let mut values = row
                .columns
                .get(&column.id)
                .into_iter()
                .chain(row.extra.get(&column.name));
            if values.any(|value| !kind.accepts(value)) {
                return Err(GraphError::PropertyType {
                    owner: owner.into(),
                    field: column.name.clone(),
                    expected: kind.name(),
                });
            }
        }
    }
    Ok(())
}

/// Plain read: no dependency is recorded, so a later write to this node by
/// another transaction cannot make the caller's commit conflict. Callers that
/// only need the node to still exist *right now* to check a name or format a
/// value, and are not relying on it staying that way until they commit,
/// should use this. Relationship writes must track endpoint dependencies.
fn read_node(txn: &Txn, id: NodeId) -> Result<Option<(String, Row)>, GraphError> {
    match txn.get(Cf::Node, &node_key(id))? {
        Some(bytes) => Ok(Some(decode_node(&bytes)?)),
        None => Ok(None),
    }
}

pub fn merge_node(
    txn: &mut Txn,
    catalog: &Catalog,
    label: &str,
    entity_id: &str,
    props: &BTreeMap<String, Value>,
) -> Result<NodeId, GraphError> {
    check_props(props)?;
    let ty = catalog
        .node_type(label)
        .ok_or_else(|| GraphError::UnknownLabel(label.to_string()))?;
    let pk = pk_key(entity_id, ty.id);
    let (id, old) = match txn.get_for_update(Cf::Pk, &pk)? {
        Some(bytes) => {
            let id = node_id_value(&bytes)?;
            let (_, row) = read_node(txn, id)?.ok_or(GraphError::NodeNotFound(id))?;
            (Some(id), row)
        }
        None => (None, Row::default()),
    };
    let row = patch_node_row(txn, catalog, ty, &old, props)?;
    let id = match id {
        Some(id) => id,
        None => {
            let id = txn.next_node_id(ty.id)?;
            txn.put(Cf::Pk, pk, id.0.to_be_bytes().to_vec());
            txn.changes.nodes_created += 1;
            txn.changes.labels_added += 1;
            // An id the server made up is not a property anyone set.
            txn.changes.properties_set += u64::from(!entity_id.starts_with('~'));
            id
        }
    };
    update_node_indexes(txn, ty, id, &old, &row)?;
    txn.put(Cf::Node, node_key(id), encode_node(entity_id, &row));
    Ok(id)
}

/// Patch the stored node `id` as `merge_node` patches a node it found by key,
/// without looking the key up again: for `SET` on a node a query already holds.
pub fn update_node(
    txn: &mut Txn,
    catalog: &Catalog,
    id: NodeId,
    props: &BTreeMap<String, Value>,
) -> Result<(), GraphError> {
    check_props(props)?;
    let ty = catalog
        .node_types
        .iter()
        .find(|ty| ty.id == id.type_id())
        .ok_or_else(|| GraphError::Catalog("node type absent from catalog".into()))?;
    let (entity_id, old) = read_node(txn, id)?.ok_or(GraphError::NodeNotFound(id))?;
    let row = patch_node_row(txn, catalog, ty, &old, props)?;
    update_node_indexes(txn, ty, id, &old, &row)?;
    txn.put(Cf::Node, node_key(id), encode_node(&entity_id, &row));
    Ok(())
}

fn patch_node_row(
    txn: &mut Txn,
    catalog: &Catalog,
    ty: &NodeType,
    old: &Row,
    props: &BTreeMap<String, Value>,
) -> Result<Row, GraphError> {
    let mut row = old.clone();
    row.schema_version = catalog.version;
    // Values of dropped properties are purged whenever their node is written.
    row.columns.retain(|id, _| !ty.retired_columns.contains(id));
    txn.changes.properties_set += apply_props(&mut row, &ty.columns, props);
    if txn.has_typed_property_format() {
        check_property_types(&row, &ty.columns, &ty.label)?;
    }
    Ok(row)
}

pub fn get_node(txn: &Txn, id: NodeId) -> Result<Option<NodeRecord>, GraphError> {
    get_node_with_control(txn, id, |_| Ok(()))
}

/// Preflight and reserve a node's owned decode storage before decoding borrowed
/// persisted bytes. Includes entity identity and one raw-storage byte allowance;
/// subsequent result/property clones and allocator overhead remain separate.
pub fn get_node_with_control<E: From<GraphError> + From<StoreError>>(
    txn: &Txn,
    id: NodeId,
    mut control: impl FnMut(usize) -> Result<(), E>,
) -> Result<Option<NodeRecord>, E> {
    control(0)?;
    let key = id.0.to_be_bytes();
    txn.with_get(Cf::Node, &key, |bytes| {
        let Some(bytes) = bytes else {
            return Ok(None);
        };
        control(estimate_node_allocation(bytes)?)?;
        let (entity_id, row) = decode_node(bytes)?;
        Ok(Some(NodeRecord { id, entity_id, row }))
    })
}

/// [`get_node_with_control`] for a stored node value the caller already holds
/// from this transaction's view: same charges and decoding, no point read.
pub fn node_from_bytes_with_control<E: From<GraphError> + From<StoreError>>(
    id: NodeId,
    bytes: &[u8],
    mut control: impl FnMut(usize) -> Result<(), E>,
) -> Result<NodeRecord, E> {
    control(0)?;
    control(estimate_node_allocation(bytes)?)?;
    let (entity_id, row) = decode_node(bytes)?;
    Ok(NodeRecord { id, entity_id, row })
}

/// Fetch a node and its private ACL through point reads, decode the row once,
/// and return whether it is visible under `policy` and the retained node
/// estimate. `Some((record, false, _))`
/// distinguishes a hidden existing node from a missing node for trusted
/// callers that need to preserve their existing error behavior.
pub fn get_node_with_visibility_and_control<E: From<GraphError> + From<StoreError>>(
    txn: &Txn,
    catalog: &Catalog,
    id: NodeId,
    policy: &Arc<ReadVisibility>,
    mut control: impl FnMut(usize) -> Result<(), E>,
) -> Result<Option<(NodeRecord, bool, usize)>, E> {
    hold_policy(policy)?;
    txn.with_get(Cf::Node, &id.0.to_be_bytes(), |node_bytes| {
        let Some(bytes) = node_bytes else {
            return control(0).map(|()| None);
        };
        node_with_visibility_from_bytes_and_control(txn, catalog, id, bytes, policy, control)
            .map(Some)
    })
}

/// [`get_node_with_visibility_and_control`] for a stored node value the
/// caller already holds from this transaction's view: the ACL is still read.
pub fn node_with_visibility_from_bytes_and_control<E: From<GraphError> + From<StoreError>>(
    txn: &Txn,
    catalog: &Catalog,
    id: NodeId,
    node_bytes: &[u8],
    policy: &Arc<ReadVisibility>,
    mut control: impl FnMut(usize) -> Result<(), E>,
) -> Result<(NodeRecord, bool, usize), E> {
    hold_policy(policy)?;
    control(0)?;
    let node_charge = estimate_node_allocation(node_bytes)?;
    txn.with_get(Cf::Acl, &id.0.to_be_bytes(), |acl_bytes| {
        let acl_charge = acl_bytes
            .map(estimate_acl_allocation)
            .transpose()?
            .unwrap_or(0);
        node_charge
            .checked_add(acl_charge)
            .ok_or_else(|| StoreError::Corrupt("visibility allocation estimate overflow".into()))?;
        control(node_charge)?;
        if acl_charge != 0 {
            control(acl_charge)?;
        }
        let (entity_id, row) = decode_node(node_bytes)?;
        let visible = acl_verdict(acl_bytes, policy, &mut control)?
            .settle(|| Ok::<_, E>(has_document_id(Some(catalog), id, &row)))?;
        let record = NodeRecord { id, entity_id, row };
        Ok((record, visible, node_charge))
    })
}

fn estimate_acl_allocation(bytes: &[u8]) -> Result<usize, StoreError> {
    if bytes.len() > MAX_ACL_BYTES || bytes.first() != Some(&1) {
        return Err(StoreError::Corrupt(
            "invalid private node ACL version or length".into(),
        ));
    }
    bytes
        .len()
        .checked_mul(32)
        .and_then(|size| size.checked_add(1024))
        .ok_or_else(|| StoreError::Corrupt("ACL allocation estimate overflow".into()))
}

pub(crate) fn decode_node_acl(bytes: &[u8]) -> Result<NodeAcl, StoreError> {
    if bytes.len() > MAX_ACL_BYTES || bytes.first() != Some(&1) {
        return Err(StoreError::Corrupt(
            "invalid private node ACL version or length".into(),
        ));
    }
    let acl: NodeAcl = serde_json::from_slice(&bytes[1..])
        .map_err(|_| StoreError::Corrupt("invalid private node ACL encoding".into()))?;
    acl.validate()
        .map_err(|e| StoreError::Corrupt(format!("invalid private node ACL: {e}")))?;
    Ok(acl)
}

/// Read private metadata; absence never implies a row grant.
pub fn get_node_acl(txn: &Txn, id: NodeId) -> Result<Option<NodeAcl>, GraphError> {
    txn.get(Cf::Acl, &node_key(id))?
        .as_deref()
        .map(decode_node_acl)
        .transpose()
        .map_err(GraphError::from)
}

/// Trusted metadata API. Authorization belongs to the service entry point,
/// never to a public node property or a caller-provided visibility parameter.
pub fn set_node_acl(txn: &mut Txn, id: NodeId, acl: &NodeAcl) -> Result<(), GraphError> {
    let encoded = encode_node_acl(acl)?;
    // Node and ACL keys are exactly the 8-byte id, so point dependencies
    // cover what a prefix scan of the id would, without an iterator each.
    let key = id.0.to_be_bytes();
    txn.depend(Cf::Node, &key);
    let found = txn.with_get(Cf::Node, &key, |bytes| {
        // Validate the borrowed encoded row; stamping must not decode its properties.
        bytes.map(estimate_node_allocation).transpose()
    })?;
    if found.is_none() {
        return Err(GraphError::NodeNotFound(id));
    }
    txn.depend(Cf::Acl, &key);
    txn.put(Cf::Acl, node_key(id), encoded);
    Ok(())
}

/// The stored form of a node's private ACL: version byte 1, then JSON.
pub(crate) fn encode_node_acl(acl: &NodeAcl) -> Result<Vec<u8>, GraphError> {
    acl.validate()?;
    let json = serde_json::to_vec(acl).map_err(catalog_error)?;
    let mut encoded = Vec::with_capacity(json.len() + 1);
    encoded.push(1);
    encoded.extend_from_slice(&json);
    Ok(encoded)
}

/// Remove a node's private ACL metadata, leaving it as a node that was never stamped.
pub fn clear_node_acl(txn: &mut Txn, id: NodeId) -> Result<(), GraphError> {
    txn.visit_prefix_for_update::<GraphError>(Cf::Acl, &id.0.to_be_bytes(), |_, _| Ok(()))?;
    txn.delete(Cf::Acl, node_key(id));
    Ok(())
}

/// [`has_document_id`] from the stored node value, without decoding the row.
fn bytes_have_document_id(
    catalog: &Catalog,
    id: NodeId,
    node_bytes: &[u8],
) -> Result<bool, StoreError> {
    let column = catalog
        .node_types
        .iter()
        .find(|ty| ty.id == id.type_id())
        .and_then(|ty| ty.columns.iter().find(|c| c.name == "document_id"))
        .map(|column| column.id);
    let (_, row) = split_node(node_bytes)?;
    Ok(locate_row_field(row, column, "document_id")?.has_value())
}

fn has_document_id(catalog: Option<&Catalog>, id: NodeId, row: &Row) -> bool {
    let declared = catalog
        .and_then(|catalog| catalog.node_types.iter().find(|ty| ty.id == id.type_id()))
        .and_then(|ty| {
            ty.columns
                .iter()
                .find(|column| column.name == "document_id")
        })
        .and_then(|column| row.columns.get(&column.id));
    row.extra
        .get("document_id")
        .is_some_and(|value| !matches!(value, Value::Null))
        || declared.is_some_and(|value| !matches!(value, Value::Null))
}

pub fn node_visible(
    txn: &Txn,
    catalog: &Catalog,
    id: NodeId,
    policy: &ReadVisibility,
) -> Result<bool, GraphError> {
    node_visible_with_control(txn, catalog, id, &Arc::new(policy.clone()), |_| Ok(()))
}

/// Check visibility without owning node properties. Stored node bytes are still validated;
/// the ACL is decoded for the moment (8 MiB at most) and not charged to the reader. Under document grants the stored value
/// also tells whether the node has a `document_id`, when its ACL row leaves that open.
/// Callback errors preserve their type.
pub fn node_visible_with_control<E: From<GraphError> + From<StoreError>>(
    txn: &Txn,
    catalog: &Catalog,
    id: NodeId,
    policy: &Arc<ReadVisibility>,
    mut control: impl FnMut(usize) -> Result<(), E>,
) -> Result<bool, E> {
    hold_policy(policy)?;
    control(0)?;
    let key = id.0.to_be_bytes();
    txn.with_get(Cf::Node, &key, |node_bytes| {
        let Some(node_bytes) = node_bytes else {
            return Ok(false);
        };
        // Preserve corrupt-row failures without allocating an unused NodeRecord.
        estimate_node_allocation(node_bytes)?;
        acl_visible(txn, id, policy, &mut control, || {
            bytes_have_document_id(catalog, id, node_bytes)
        })
    })
}

/// `node_visible_with_control` for a node whose stored value the caller
/// already holds from this transaction's view (a label scan streams it): the
/// same row validation and ACL read, without a second point read of the row.
pub fn node_bytes_visible_with_control<E: From<GraphError> + From<StoreError>>(
    txn: &Txn,
    catalog: &Catalog,
    id: NodeId,
    node_bytes: &[u8],
    policy: &Arc<ReadVisibility>,
    mut control: impl FnMut(usize) -> Result<(), E>,
) -> Result<bool, E> {
    hold_policy(policy)?;
    control(0)?;
    estimate_node_allocation(node_bytes)?;
    acl_visible(txn, id, policy, &mut control, || {
        bytes_have_document_id(catalog, id, node_bytes)
    })
}

/// `node_visible_with_control` for a node the caller knows exists in
/// `txn`'s view, such as one a full-text posting names (postings change in
/// the transaction that changes the node): only the ACL is read, so the
/// large node row stays out of the block cache, unless document grants need it.
pub fn existing_node_visible_with_control<E: From<GraphError> + From<StoreError>>(
    txn: &Txn,
    catalog: &Catalog,
    id: NodeId,
    policy: &Arc<ReadVisibility>,
    mut control: impl FnMut(usize) -> Result<(), E>,
) -> Result<bool, E> {
    hold_policy(policy)?;
    control(0)?;
    acl_visible(txn, id, policy, &mut control, || {
        txn.with_get(Cf::Node, &id.0.to_be_bytes(), |bytes| {
            stored_document(catalog, id, bytes)
        })
    })
}

/// [`bytes_have_document_id`] for a row the caller has just looked up. A missing row counts
/// as a document, the narrower of the two.
fn stored_document(
    catalog: &Catalog,
    id: NodeId,
    node_bytes: Option<&[u8]>,
) -> Result<bool, StoreError> {
    node_bytes.map_or(Ok(true), |bytes| bytes_have_document_id(catalog, id, bytes))
}

fn acl_visible<E: From<GraphError> + From<StoreError>>(
    txn: &Txn,
    id: NodeId,
    policy: &Arc<ReadVisibility>,
    control: &mut impl FnMut(usize) -> Result<(), E>,
    document: impl FnOnce() -> Result<bool, StoreError>,
) -> Result<bool, E> {
    let verdict = txn.with_get(Cf::Acl, &id.0.to_be_bytes(), |acl_bytes| {
        acl_verdict(acl_bytes, policy, control)
    })?;
    Ok(verdict.settle(document)?)
}

/// What an ACL row alone says about a node: the answer when the node is a plain row, and when
/// it has a `document_id`, which document grants judge apart. Without them both are the same.
#[derive(Clone, Copy)]
struct Verdict {
    row: bool,
    document: bool,
}

impl Verdict {
    /// The answer for one node; `document` is asked only when it matters.
    fn settle<E>(self, document: impl FnOnce() -> Result<bool, E>) -> Result<bool, E> {
        Ok(if self.row != self.document && document()? {
            self.document
        } else {
            self.row
        })
    }
}

/// Judging costs the reader's limit nothing: the size of a hidden node's ACL would tell of it.
/// What it allocates ends with the call, but for the decisions kept, and `MAX_ACL_BYTES` bounds it.
fn acl_verdict<E: From<GraphError> + From<StoreError>>(
    acl_bytes: Option<&[u8]>,
    policy: &Arc<ReadVisibility>,
    control: &mut impl FnMut(usize) -> Result<(), E>,
) -> Result<Verdict, E> {
    control(0)?;
    ACL_DECISIONS.with(|cell| {
        let mut decisions = cell.borrow_mut();
        decisions.hold(policy).map_err(GraphError::from)?;
        Ok(decisions.decide(policy, acl_bytes)?)
    })
}

/// Refuse an invalid policy. The one this thread judged with last was found valid then.
fn hold_policy(policy: &Arc<ReadVisibility>) -> Result<(), GraphError> {
    Ok(ACL_DECISIONS.with(|cell| cell.borrow_mut().hold(policy))?)
}

/// Visibility decided per distinct ACL row: nodes of one table set share their ACL bytes, so
/// a scan decodes and judges each distinct row once instead of once per node. The decisions
/// belong to one valid policy and are dropped when another one is held. The policy is shared,
/// not copied: while a thread holds it nothing can change it or be given its address, so the
/// same `Arc` is the same policy, and a node costs the same for 1 principal as for 5,000. A
/// thread keeps the last policy it judged with, and no other.
#[derive(Default)]
struct AclDecisions {
    policy: Option<Arc<ReadVisibility>>,
    /// The places of the principals in the order of their names, once [`SORT_AFTER`] rows are
    /// decided; empty until then.
    sorted: Vec<u32>,
    decided: std::collections::HashMap<Box<[u8]>, Verdict>,
}

/// Distinct ACL rows remembered per policy and thread.
const ACL_DECISIONS_MAX: usize = 1024;
/// Distinct ACL rows judged by going through the principals. Sorting them costs about as much.
const SORT_AFTER: usize = 32;

thread_local! {
    static ACL_DECISIONS: std::cell::RefCell<AclDecisions> =
        std::cell::RefCell::new(AclDecisions::default());
}

impl AclDecisions {
    /// Make `policy` the one the decisions belong to; an equal one keeps them.
    fn hold(&mut self, policy: &Arc<ReadVisibility>) -> Result<(), AclError> {
        let held = self.policy.as_ref();
        if held.is_none_or(|held| !Arc::ptr_eq(held, policy)) {
            if held != Some(policy) {
                policy.validate()?;
                self.decided.clear();
                self.sorted.clear();
            }
            self.policy = Some(Arc::clone(policy));
        }
        Ok(())
    }

    /// `policy` is the one held.
    fn decide(
        &mut self,
        policy: &ReadVisibility,
        acl_bytes: Option<&[u8]>,
    ) -> Result<Verdict, StoreError> {
        let key = acl_bytes.unwrap_or_default();
        if let Some(&verdict) = self.decided.get(key) {
            return Ok(verdict);
        }
        let acl = acl_bytes.map(decode_node_acl).transpose()?;
        let names = &policy.principals;
        if self.sorted.is_empty() && self.decided.len() >= SORT_AFTER {
            self.sorted.extend(0..names.len() as u32);
            self.sorted.sort_unstable_by_key(|&at| &names[at as usize]);
        }
        let judge = |document| match self.sorted.as_slice() {
            [] => policy.is_visible(acl.as_ref(), document),
            sorted => policy.is_visible_by(acl.as_ref(), document, |list| {
                let place = |name| sorted.binary_search_by_key(&name, |&at| &names[at as usize]);
                list.iter().any(|name| place(name).is_ok())
            }),
        };
        let row = judge(false);
        let verdict = Verdict {
            row,
            document: match policy.knowledge_grants {
                None => row,
                Some(_) => judge(true),
            },
        };
        if self.decided.len() < ACL_DECISIONS_MAX {
            self.decided.insert(key.into(), verdict);
        }
        Ok(verdict)
    }
}

/// Does `policy` hide property `name` of an element? `tables` are the ones that wrote it, and
/// `writer` reads its property that names the table a value came from.
pub fn property_hidden<T: std::borrow::Borrow<ElementTables>, E>(
    policy: &ReadVisibility,
    name: &str,
    tables: impl FnOnce() -> Result<T, E>,
    writer: impl FnOnce(&str) -> Result<Option<Value>, E>,
) -> Result<bool, E> {
    let Some(rule) = policy.property_rules().and_then(|rules| rules.rule(name)) else {
        return Ok(false);
    };
    if rule.hidden_by(tables()?.borrow()) {
        return Ok(true);
    }
    let Some(by) = &rule.writer else {
        return Ok(false);
    };
    Ok(!policy.reads_writer(match &writer(by)? {
        Some(Value::Str(table)) => Some(table),
        _ => None,
    }))
}

/// The tables that wrote node `id`, from its ACL row, for its property rules. Kept per distinct
/// row and thread, as the verdicts are.
pub fn node_tables<E: From<StoreError>>(
    txn: &Txn,
    id: NodeId,
    control: &mut impl FnMut(usize) -> Result<(), E>,
) -> Result<std::rc::Rc<ElementTables>, E> {
    txn.with_get(Cf::Acl, &id.0.to_be_bytes(), |acl_bytes| {
        let key = acl_bytes.unwrap_or_default();
        if let Some(tables) = NODE_TABLES.with(|kept| kept.borrow().get(key).cloned()) {
            return Ok(tables);
        }
        control(0)?;
        let acl = acl_bytes.map(decode_node_acl).transpose()?;
        let sources = acl.map(|acl| acl.sources).unwrap_or_default();
        let tables = std::rc::Rc::new(ElementTables::new(&sources));
        NODE_TABLES.with(|kept| {
            let mut kept = kept.borrow_mut();
            if kept.len() >= ACL_DECISIONS_MAX {
                kept.clear();
            }
            kept.insert(key.into(), tables.clone());
        });
        Ok(tables)
    })
}

type KeptTables = std::collections::HashMap<Box<[u8]>, std::rc::Rc<ElementTables>>;

thread_local! {
    static NODE_TABLES: std::cell::RefCell<KeptTables> = Default::default();
}

/// Node ids one [`visible_page`] judges.
pub const VISIBLE_PAGE: u64 = crate::records::ACL_PAGE;
/// Bytes of node rows a page may read to learn which ids exist: past about 1 KiB a row (long
/// texts, embeddings) a point read of the few nodes a query asks about costs less.
const VISIBLE_PAGE_ROWS: usize = 1 << 20;

/// Judges the [`VISIBLE_PAGE`] ids from `lo` with one pass over their node and ACL rows,
/// instead of point reads for each: bit `i` is the verdict [`node_visible_with_control`] gives
/// `lo + i`, `false` for an id without a node row. `None` when the rows are too wide for a
/// pass to be worth it. `control` sees each row's decoding cost.
pub fn visible_page<E: From<GraphError> + From<StoreError>>(
    txn: &Txn,
    catalog: &Catalog,
    lo: NodeId,
    policy: &Arc<ReadVisibility>,
    mut control: impl FnMut(usize) -> Result<(), E>,
) -> Result<Option<[u64; VISIBLE_PAGE as usize / 64]>, E> {
    hold_policy(policy)?;
    let documents = policy.knowledge_grants.is_some();
    let kept = txn.acl_page(lo.0, documents);
    let page = match &kept {
        Some(page) => {
            #[cfg(debug_assertions)]
            assert_eq!(
                Some(&page[..]),
                read_acl_page::<E>(txn, documents.then_some(catalog), lo, &mut |_| Ok(()))?
                    .as_deref(),
                "a stale ACL page in memory"
            );
            std::borrow::Cow::Borrowed(&page[..])
        }
        None => {
            let catalog = documents.then_some(catalog);
            let Some(page) = read_acl_page(txn, catalog, lo, &mut control)? else {
                return Ok(None);
            };
            txn.keep_acl_page(lo.0, documents, &page);
            std::borrow::Cow::Owned(page)
        }
    };
    let (kinds, mut rows) = page.split_at(2 * VISIBLE_PAGE as usize);
    // What this reader may see of each distinct row; the first is an id without a node.
    let mut verdicts = vec![Verdict {
        row: false,
        document: false,
    }];
    while let Some((len, rest)) = rows.split_first_chunk() {
        let (acl, rest) = rest.split_at(u32::from_be_bytes(*len) as usize);
        control(0)?;
        let acl = (!acl.is_empty()).then_some(acl);
        verdicts.push(acl_verdict(acl, policy, &mut control)?);
        rows = rest;
    }
    let mut page = [0u64; VISIBLE_PAGE as usize / 64];
    for (at, kind) in kinds.as_chunks::<2>().0.iter().enumerate() {
        let kind = u16::from_be_bytes(*kind);
        let verdict = verdicts[usize::from(kind & !DOCUMENT)];
        let visible = verdict.settle(|| Ok::<_, E>(kind & DOCUMENT != 0))?;
        page[at / 64] |= u64::from(visible) << (at % 64);
    }
    Ok(Some(page))
}

/// In the number an ACL page gives a node: the node has a `document_id`.
const DOCUMENT: u16 = 1 << 15;

/// The ACL rows of the [`VISIBLE_PAGE`] ids from `lo`: a number per id (0 without a node row),
/// two bytes each, then the rows those numbers name, from 1, each after its length. Row 1 is
/// empty: a node without an ACL. A page holds few distinct rows, so it stays small. With a
/// catalog the numbers also say which nodes are documents ([`DOCUMENT`]). `None` when the node
/// or the ACL rows are too wide.
pub(crate) fn read_acl_page<E: From<GraphError> + From<StoreError>>(
    txn: &Txn,
    documents: Option<&Catalog>,
    lo: NodeId,
    control: &mut impl FnMut(usize) -> Result<(), E>,
) -> Result<Option<Vec<u8>>, E> {
    let (from, to) = (lo.0.to_be_bytes(), (lo.0 + VISIBLE_PAGE).to_be_bytes());
    let place = |key: &[u8]| -> Result<usize, E> {
        Ok((node_id_value(key).map_err(GraphError::from)?.0 - lo.0) as usize)
    };
    // A relationship can outlive its node (damage the orphan scan repairs), and so can an ACL
    // row: neither makes the node visible.
    let mut kinds = [0u16; VISIBLE_PAGE as usize];
    let mut bytes = 0;
    let rows = txn.visit_range::<E>(Cf::Node, &from, &to, |key, node| {
        control(0)?;
        bytes += node.len();
        if bytes > VISIBLE_PAGE_ROWS {
            return Err(StoreError::Corrupt("stops this pass only".into()).into());
        }
        estimate_node_allocation(node)?;
        let at = place(key)?;
        kinds[at] = 1;
        if let Some(catalog) = documents {
            if bytes_have_document_id(catalog, NodeId(lo.0 + at as u64), node)? {
                kinds[at] |= DOCUMENT;
            }
        }
        Ok(())
    });
    if bytes > VISIBLE_PAGE_ROWS {
        return Ok(None);
    }
    rows?;
    let mut distinct = std::collections::HashMap::<Box<[u8]>, u16>::new();
    let mut listed = 0u32.to_be_bytes().to_vec();
    let mut wide = false;
    let rows = txn.visit_range::<E>(Cf::Acl, &from, &to, |key, acl| {
        control(0)?;
        estimate_acl_allocation(acl)?;
        let kind = &mut kinds[place(key)?];
        if *kind == 0 {
            return Ok(());
        }
        let number = match distinct.get(acl) {
            Some(number) => *number,
            None => {
                wide = listed.len() + acl.len() > VISIBLE_PAGE_ROWS;
                if wide {
                    return Err(StoreError::Corrupt("stops this pass only".into()).into());
                }
                listed.extend((acl.len() as u32).to_be_bytes());
                listed.extend(acl);
                let number = distinct.len() as u16 + 2;
                distinct.insert(acl.into(), number);
                number
            }
        };
        *kind = number | (*kind & DOCUMENT);
        Ok(())
    });
    if wide {
        return Ok(None);
    }
    rows?;
    let mut page: Vec<u8> = kinds.iter().flat_map(|kind| kind.to_be_bytes()).collect();
    page.append(&mut listed);
    Ok(Some(page))
}

/// Lists nodes of one type in partition zero by their encoded id order.
pub fn nodes_of_type(txn: &Txn, ty: TypeId) -> Result<Vec<NodeId>, GraphError> {
    let mut nodes = Vec::new();
    visit_nodes_of_type::<GraphError>(txn, ty, |id| {
        nodes.push(id);
        Ok(())
    })?;
    Ok(nodes)
}

/// Stream matching IDs without copying every node's stored properties.
pub fn visit_nodes_of_type<E: From<GraphError> + From<StoreError>>(
    txn: &Txn,
    ty: TypeId,
    mut visit: impl FnMut(NodeId) -> Result<(), E>,
) -> Result<(), E> {
    let (lo, inclusive_hi) = NodeId::type_range(0, ty).map_err(GraphError::from)?;
    let hi = inclusive_hi.0 + 1;
    // Callback errors must propagate in the caller's error type.
    txn.visit_range::<E>(
        Cf::Node,
        &lo.0.to_be_bytes(),
        &hi.to_be_bytes(),
        |key, _| visit(node_id_value(key).map_err(GraphError::from)?),
    )
}

/// Look up an entity ID within one label in the transaction's current view.
pub fn find_typed_entity_id(
    txn: &Txn,
    entity_id: &str,
    ty: TypeId,
) -> Result<Option<NodeId>, GraphError> {
    txn.with_get(Cf::Pk, &pk_key(entity_id, ty), |value| {
        value
            .map(node_id_value)
            .transpose()
            .map_err(GraphError::from)
    })
}

/// Resolve many entity IDs of one label with one batched read, in the
/// transaction's current view. Reports each ID that exists, in no particular
/// order; missing IDs are skipped.
pub fn find_typed_entity_ids<E: From<GraphError> + From<StoreError>>(
    txn: &Txn,
    entity_ids: &[impl AsRef<str>],
    ty: TypeId,
    mut found: impl FnMut(NodeId) -> Result<(), E>,
) -> Result<(), E> {
    let mut keys: Vec<Vec<u8>> = entity_ids
        .iter()
        .map(|id| pk_key(id.as_ref(), ty))
        .collect();
    keys.sort_unstable();
    txn.with_multi_get(Cf::Pk, &keys, true, |_, value| match value {
        Some(value) => found(node_id_value(value).map_err(GraphError::from)?),
        None => Ok(()),
    })
}

/// Like `find_typed_entity_ids`, but reports every input position with the
/// node it resolves to (`None` for a missing entity), so a caller can keep
/// the answer per key. Positions come back in encoded-key order.
pub fn find_typed_entity_ids_keyed<E: From<GraphError> + From<StoreError>>(
    txn: &Txn,
    entity_ids: &[impl AsRef<str>],
    ty: TypeId,
    mut found: impl FnMut(usize, Option<NodeId>) -> Result<(), E>,
) -> Result<(), E> {
    let mut keys: Vec<(Vec<u8>, usize)> = entity_ids
        .iter()
        .enumerate()
        .map(|(i, id)| (pk_key(id.as_ref(), ty), i))
        .collect();
    keys.sort_unstable();
    let sorted: Vec<&[u8]> = keys.iter().map(|(k, _)| k.as_slice()).collect();
    txn.with_multi_get(Cf::Pk, &sorted, true, |i, value| {
        let id = value
            .map(node_id_value)
            .transpose()
            .map_err(GraphError::from)?;
        found(keys[i].1, id)
    })
}

/// Read many node rows with one batched read. `ids` must ascend. `visit`
/// gets `None` for an ID with no row in the transaction's view.
pub fn visit_nodes_by_id<E: From<StoreError>>(
    txn: &Txn,
    ids: &[NodeId],
    mut visit: impl FnMut(NodeId, Option<&[u8]>) -> Result<(), E>,
) -> Result<(), E> {
    let keys: Vec<[u8; 8]> = ids.iter().map(|id| id.0.to_be_bytes()).collect();
    txn.with_multi_get(Cf::Node, &keys, true, |i, row| visit(ids[i], row))
}

/// Compare node fields against the current transaction view and register exact
/// primary-key and row dependencies for conflict checks at commit.
pub fn guard_node_state<E: From<GraphError> + From<StoreError>>(
    txn: &mut Txn<'_>,
    ty: &NodeType,
    entity_id: &str,
    expected: &BTreeMap<String, Value>,
    mut control: impl FnMut(usize) -> Result<(), E>,
) -> Result<bool, E> {
    control(0)?;
    let pk = pk_key(entity_id, ty.id);
    txn.depend(Cf::Pk, &pk);
    let id = txn.with_get(Cf::Pk, &pk, |bytes| bytes.map(node_id_value).transpose())?;
    let Some(id) = id else { return Ok(false) };
    let key = node_key(id);
    txn.depend(Cf::Node, &key);
    txn.with_get(Cf::Node, &key, |bytes| {
        let Some(bytes) = bytes else { return Ok(false) };
        if id.type_id() != ty.id || split_node(bytes)?.0 != entity_id {
            return Err(StoreError::Corrupt("node primary key identity mismatch".into()).into());
        }
        for (name, value) in expected {
            control(0)?;
            let actual =
                decode_node_field_with_control(bytes, ty.column(name), name, &mut control)?;
            if actual != *value {
                return Ok(false);
            }
        }
        Ok(true)
    })
}

pub fn find_by_entity_id(
    txn: &Txn,
    entity_id: &str,
    label: Option<TypeId>,
) -> Result<Vec<NodeId>, GraphError> {
    if let Some(ty) = label {
        return Ok(find_typed_entity_id(txn, entity_id, ty)?
            .into_iter()
            .collect());
    }
    let mut found = Vec::new();
    for (key, value) in txn.scan_prefix(Cf::Pk, &pk_prefix(entity_id))? {
        let mut input = &key[key.len() - 2..];
        let ty = TypeId(get_u16(&mut input).map_err(StoreError::from)?);
        if label.is_none_or(|l| l == ty) {
            found.push(node_id_value(&value)?);
        }
    }
    Ok(found)
}

/// Read index readiness from the caller's snapshot, including its write overlay.
pub fn scalar_indexes_ready(txn: &Txn<'_>) -> Result<bool, StoreError> {
    Ok(txn.get(Cf::Meta, INDEX_READY_KEY)?.as_deref() == Some(&[2][..]))
}

/// Returns None when this property cannot safely use the ready scalar index.
/// The caller must then retain the normal label-scan plan.
pub fn find_by_indexed_property(
    txn: &Txn<'_>,
    ty: &NodeType,
    field: &str,
    value: &Value,
) -> Result<Option<Vec<NodeId>>, GraphError> {
    let mut found = Vec::new();
    let ready = visit_by_indexed_property::<GraphError>(txn, ty, field, value, |id| {
        found.push(id);
        Ok(())
    })?;
    Ok(ready.then_some(found))
}

/// Returns false when no ready index supports the value; otherwise streams IDs.
pub fn visit_by_indexed_property<E: From<GraphError> + From<StoreError>>(
    txn: &Txn<'_>,
    ty: &NodeType,
    field: &str,
    value: &Value,
    mut visit: impl FnMut(NodeId) -> Result<(), E>,
) -> Result<bool, E> {
    if !ty.index_online(field) || !scalar_indexes_ready(txn)? {
        return Ok(false);
    }
    let Some(encoded) = scalar_index_value(value, ty.index_extended(field)) else {
        return Ok(false);
    };
    let mut prefix = index_field_prefix(ty.id, field);
    prefix.extend(encoded);
    txn.visit_prefix::<E>(Cf::Idx, &prefix, |key, _| {
        if key.len() != prefix.len() + 8 {
            return Err(StoreError::Corrupt("scalar index key length".into()).into());
        }
        visit(node_id_value(&key[prefix.len()..]).map_err(GraphError::from)?)
    })?;
    Ok(true)
}

/// Streams the nodes whose list `field` may hold `value`; the query's predicate decides. Returns
/// `false`, visiting nothing, when no ready index holds the elements of lists.
pub fn visit_by_list_element<E: From<GraphError> + From<StoreError>>(
    txn: &Txn<'_>,
    ty: &NodeType,
    field: &str,
    value: &Value,
    mut visit: impl FnMut(NodeId) -> Result<(), E>,
) -> Result<bool, E> {
    if !ty.index_extended(field) || !ty.index_online(field) || !scalar_indexes_ready(txn)? {
        return Ok(false);
    }
    let Some(encoded) = scalar_index_value(value, true) else {
        return Ok(false);
    };
    let field_prefix = index_field_prefix(ty.id, field);
    // `x IN 5` is an error. Whether a query raises it must not depend on the index, so the
    // label is scanned while any node has a scalar here.
    let key = |tag: u8| [&field_prefix[..], &[tag]].concat();
    for (from, to) in [
        (0, ELEMENT),
        (ELEMENT + 1, LONG_LIST),
        (NO_ELEMENT + 1, 0xFF),
    ] {
        let any = txn.visit_range::<Halt<E>>(Cf::Idx, &key(from), &key(to), |_, _| Err(Halt::Done));
        match any {
            Ok(()) => {}
            Err(Halt::Done) => return Ok(false),
            Err(Halt::Error(error)) => return Err(error),
        }
    }
    for entry in [[&[ELEMENT][..], &encoded].concat(), vec![LONG_LIST]] {
        let prefix = [&field_prefix[..], &entry].concat();
        txn.visit_prefix::<E>(Cf::Idx, &prefix, |key, _| {
            visit(node_id_value(&key[prefix.len()..]).map_err(GraphError::from)?)
        })?;
    }
    Ok(true)
}

/// Split a stored node value into its entity id and encoded row.
pub(crate) fn split_node(bytes: &[u8]) -> Result<(&str, &[u8]), StoreError> {
    let (raw, row) = split_node_bytes(bytes)?;
    let entity_id = std::str::from_utf8(raw);
    let entity_id = entity_id.map_err(|_| StoreError::Corrupt("node value".into()))?;
    Ok((entity_id, row))
}

fn split_node_bytes(bytes: &[u8]) -> Result<(&[u8], &[u8]), StoreError> {
    let corrupt = || StoreError::Corrupt("node value".into());
    let header: [u8; 4] = bytes
        .get(..4)
        .ok_or_else(corrupt)?
        .try_into()
        .map_err(|_| corrupt())?;
    let len = u32::from_be_bytes(header) as usize;
    let raw = bytes[4..].get(..len).ok_or_else(corrupt)?;
    Ok((raw, &bytes[4 + len..]))
}

/// Read one node property without decoding the rest of the row: `None` when
/// the node does not exist, `Some(Value::Null)` when it lacks the property.
/// `column` is the catalog column id of `name`, if it has one.
pub fn node_field_with_control<E: From<GraphError> + From<StoreError>>(
    txn: &Txn,
    id: NodeId,
    column: Option<u16>,
    name: &str,
    mut control: impl FnMut(usize) -> Result<(), E>,
) -> Result<Option<Value>, E> {
    txn.with_get(Cf::Node, &id.0.to_be_bytes(), |bytes| {
        let Some(bytes) = bytes else {
            return Ok(None);
        };
        decode_node_field_with_control(bytes, column, name, &mut control).map(Some)
    })
}

/// Decode one property from a stored node value (as streamed by
/// [`visit_nodes_in_range_with_values`]); `Value::Null` when absent.
pub fn decode_node_field(
    bytes: &[u8],
    column: Option<u16>,
    name: &str,
) -> Result<Value, StoreError> {
    decode_node_field_with_control(bytes, column, name, |_| Ok::<_, StoreError>(()))
}

/// Admit the selected property's owned decoding before allocating its containers.
pub fn decode_node_field_with_control<E: From<StoreError>>(
    bytes: &[u8],
    column: Option<u16>,
    name: &str,
    mut control: impl FnMut(usize) -> Result<(), E>,
) -> Result<Value, E> {
    if name == "entity_id" {
        let (entity_id, _) = split_node(bytes)?;
        control(entity_id.len())?;
        return Ok(Value::Str(entity_id.to_string()));
    }
    let (_, row) = split_node_bytes(bytes)?;
    let located = locate_row_field(row, column, name).map_err(StoreError::from)?;
    if let Some(estimate) = located.estimate {
        control(estimate)?;
    }
    Ok(located
        .decode()
        .map_err(StoreError::from)?
        .unwrap_or(Value::Null))
}

/// Exclusive upper bound of the node sequences allocated for a type.
pub fn node_seq_bound(txn: &Txn, ty: TypeId) -> Result<u64, StoreError> {
    Ok(
        match txn.get(Cf::Meta, &crate::alloc::node_counter_key(ty))? {
            Some(bytes) => u64::from_be_bytes(
                bytes
                    .as_slice()
                    .try_into()
                    .map_err(|_| StoreError::Corrupt("id counter".into()))?,
            ),
            None => 0,
        },
    )
}

/// Stream the nodes with ids in `[lo, hi)` together with their stored values.
pub fn visit_nodes_in_range_with_values<E: From<GraphError> + From<StoreError>>(
    txn: &Txn,
    lo: NodeId,
    hi: NodeId,
    mut visit: impl FnMut(NodeId, &[u8]) -> Result<(), E>,
) -> Result<(), E> {
    txn.visit_range::<E>(
        Cf::Node,
        &lo.0.to_be_bytes(),
        &hi.0.to_be_bytes(),
        |key, value| visit(node_id_value(key).map_err(GraphError::from)?, value),
    )
}

/// [`visit_nodes_in_range_with_values`] that also hands each node its ACL row, read in id
/// order beside the scan instead of by a point read per node (a restricted reader's scan).
pub fn visit_nodes_in_range_with_acl<E: From<GraphError> + From<StoreError>>(
    txn: &Txn,
    lo: NodeId,
    hi: NodeId,
    mut visit: impl FnMut(NodeId, &[u8], Option<&[u8]>) -> Result<(), E>,
) -> Result<(), E> {
    let mut acl = txn.sorted_reader(Cf::Acl)?;
    txn.visit_range::<E>(
        Cf::Node,
        &lo.0.to_be_bytes(),
        &hi.0.to_be_bytes(),
        |key, value| {
            let id = node_id_value(key).map_err(GraphError::from)?;
            acl.with_get(key, |acl_bytes| visit(id, value, acl_bytes))
        },
    )
}

/// [`node_bytes_visible_with_control`] given the node's ACL row as well (from
/// [`visit_nodes_in_range_with_acl`]).
pub fn node_acl_bytes_visible<E: From<GraphError> + From<StoreError>>(
    catalog: &Catalog,
    id: NodeId,
    node_bytes: &[u8],
    acl_bytes: Option<&[u8]>,
    policy: &Arc<ReadVisibility>,
    mut control: impl FnMut(usize) -> Result<(), E>,
) -> Result<bool, E> {
    hold_policy(policy)?;
    control(0)?;
    estimate_node_allocation(node_bytes)?;
    Ok(acl_verdict(acl_bytes, policy, &mut control)?
        .settle(|| bytes_have_document_id(catalog, id, node_bytes))?)
}

/// [`existing_node_visible_with_control`] for many nodes asked in id order: their rows are
/// read by forward iterators instead of a point read each. The policy must be valid.
pub struct NodeJudge<'a, 'db> {
    catalog: &'a Catalog,
    policy: &'a Arc<ReadVisibility>,
    acls: SortedReader<'a, 'db>,
    nodes: SortedReader<'a, 'db>,
}

impl<'a, 'db> NodeJudge<'a, 'db> {
    pub fn new(
        txn: &'a Txn<'db>,
        catalog: &'a Catalog,
        policy: &'a Arc<ReadVisibility>,
    ) -> Result<Self, GraphError> {
        hold_policy(policy)?;
        Ok(Self {
            catalog,
            policy,
            acls: txn.sparse_reader(Cf::Acl)?,
            nodes: txn.sparse_reader(Cf::Node)?,
        })
    }

    pub fn visible<E: From<GraphError> + From<StoreError>>(
        &mut self,
        id: NodeId,
        mut control: impl FnMut(usize) -> Result<(), E>,
    ) -> Result<bool, E> {
        control(0)?;
        let key = id.0.to_be_bytes();
        let verdict = self
            .acls
            .with_get(&key, |acl| acl_verdict(acl, self.policy, &mut control))?;
        verdict.settle(|| {
            self.nodes
                .with_get(&key, |node| Ok(stored_document(self.catalog, id, node)?))
        })
    }
}

/// [`visit_edges_of_label`] restricted to owner ids in `[lo, hi)`. `visit` also gets the
/// stored value: the relationship's property row in `out`, empty in `in`.
pub fn visit_edges_in_range<E: From<GraphError> + From<StoreError>>(
    txn: &Txn,
    cf: Cf,
    lo: NodeId,
    hi: NodeId,
    edge_types: &[EdgeTypeId],
    mut visit: impl FnMut(NodeId, EdgeRef, &[u8]) -> Result<(), E>,
) -> Result<(), E> {
    if !matches!(cf, Cf::Out | Cf::In) {
        return Err(
            StoreError::Corrupt("adjacency requires out or in column family".into()).into(),
        );
    }
    txn.visit_range::<E>(
        cf,
        &lo.0.to_be_bytes(),
        &hi.0.to_be_bytes(),
        |key, value| {
            let (owner, edge_type, other, id) = decode_edge_key(key).map_err(GraphError::from)?;
            if edge_types.is_empty() || edge_types.contains(&edge_type) {
                visit(
                    owner,
                    EdgeRef {
                        edge_type,
                        other,
                        id,
                    },
                    value,
                )?;
            }
            Ok(())
        },
    )
}

pub fn node_exists(txn: &Txn, id: NodeId) -> Result<bool, StoreError> {
    txn.with_get(Cf::Node, &id.0.to_be_bytes(), |bytes| Ok(bytes.is_some()))
}

pub(crate) enum Halt<E> {
    Done,
    Error(E),
}
impl<E: From<StoreError>> From<StoreError> for Halt<E> {
    fn from(error: StoreError) -> Self {
        Halt::Error(error.into())
    }
}

/// Visit primary keys in entity id order from `from` (inclusive), across all
/// labels. `visit` returns `false` to stop.
pub fn visit_entities_from<E: From<StoreError>>(
    txn: &Txn,
    from: &str,
    mut visit: impl FnMut(&str, TypeId, NodeId) -> Result<bool, E>,
) -> Result<(), E> {
    let lo = pk_prefix(from);
    let result = txn.visit_range::<Halt<E>>(Cf::Pk, &lo, &[0xFF], |key, value| {
        let mut input = key;
        let raw = get_bytes(&mut input).map_err(StoreError::from)?;
        let ty = TypeId(get_u16(&mut input).map_err(StoreError::from)?);
        let entity_id =
            std::str::from_utf8(&raw).map_err(|_| StoreError::Corrupt("pk entity id".into()))?;
        let id = node_id_value(value)?;
        match visit(entity_id, ty, id) {
            Ok(true) => Ok(()),
            Ok(false) => Err(Halt::Done),
            Err(error) => Err(Halt::Error(error)),
        }
    });
    match result {
        Ok(()) | Err(Halt::Done) => Ok(()),
        Err(Halt::Error(error)) => Err(error),
    }
}

/// A bound of a number range: the exact integer when it is one, and its nearest float.
type NumberBound = (Option<i64>, f64);

/// A number as a bound; an infinity only when the index holds them.
fn number_bound(value: &Value, extended: bool) -> Option<NumberBound> {
    match value {
        Value::Int(value) => Some((Some(*value), *value as f64)),
        Value::Float(value) if value.is_finite() || extended && value.is_infinite() => {
            Some((None, *value))
        }
        _ => None,
    }
}

/// Both ends of a number range, a missing one as the infinity on its side; `None` when the
/// index does not hold every number of the range, or it is not one of numbers.
fn number_bounds(
    extended: bool,
    lower: Option<&Value>,
    upper: Option<&Value>,
) -> Option<(NumberBound, NumberBound)> {
    let bound = |value: Option<&Value>, open: f64| match value {
        Some(value) => number_bound(value, extended),
        None => extended.then_some((None, open)),
    };
    if lower.is_none() && upper.is_none() {
        return None;
    }
    Some((
        bound(lower, f64::NEG_INFINITY)?,
        bound(upper, f64::INFINITY)?,
    ))
}

/// The index ranges (tag, first and last value, both inclusive) that hold every number
/// between two bounds. Integers are keyed by their two's complement and other floats by
/// their bits, so each sign is a range of its own. A rounded bound is safe: from 2^53 up
/// every float is an integer, and rounding keeps the order.
fn number_ranges(
    (lower_int, lower): NumberBound,
    (upper_int, upper): NumberBound,
) -> Vec<(u8, [u8; 8], [u8; 8])> {
    let mut ranges = Vec::new();
    // `as` saturates at the ends of i64.
    let from = lower_int.unwrap_or(lower.ceil() as i64);
    let to = upper_int.unwrap_or(upper.floor() as i64);
    for (from, to) in [(from, to.min(-1)), (from.max(0), to)] {
        if from <= to {
            ranges.push((b'i', from.to_be_bytes(), to.to_be_bytes()));
        }
    }
    // The bits of a negative float grow as it falls.
    if lower < 0.0 && lower <= upper {
        let to = upper.min(-0.0);
        ranges.push((
            b'f',
            to.to_bits().to_be_bytes(),
            lower.to_bits().to_be_bytes(),
        ));
    }
    if upper > 0.0 && lower <= upper {
        let from = if lower > 0.0 { lower } else { 0.0 };
        ranges.push((
            b'f',
            from.to_bits().to_be_bytes(),
            upper.to_bits().to_be_bytes(),
        ));
    }
    ranges
}

/// The key ranges of the index of `field` that hold every value between two bounds, or every
/// text with a prefix; `None` when the index cannot say.
fn index_ranges(
    ty: &NodeType,
    field: &str,
    lower: Option<&Value>,
    upper: Option<&Value>,
    prefix: Option<&str>,
) -> Option<Vec<(Vec<u8>, Vec<u8>)>> {
    let field_prefix = index_field_prefix(ty.id, field);
    let key = |tag: u8, tail: &[u8]| {
        let mut key = field_prefix.clone();
        key.push(tag);
        key.extend_from_slice(tail);
        key
    };
    let upper_end = |mut key: Vec<u8>| {
        key.extend_from_slice(&[0xFF; 9]);
        key
    };
    if let Some(prefix) = prefix {
        let lo = key(b's', &text_head(prefix)[1..]);
        let mut hi = lo.clone();
        hi.push(0xFF);
        hi.extend_from_slice(&[0xFF; 9]);
        return Some(vec![(lo, hi)]);
    }
    if let Some((lower, upper)) = number_bounds(ty.index_extended(field), lower, upper) {
        // Every number between the two is indexed. The query's predicate performs the exact
        // comparisons.
        return Some(
            number_ranges(lower, upper)
                .into_iter()
                .map(|(tag, from, to)| (key(tag, &from), upper_end(key(tag, &to))))
                .collect(),
        );
    }
    // String, date and time ranges are complete in the v2 index. Other comparable values
    // (e.g. lists) have no range encoding.
    let bound = |value: &Value| match value {
        Value::Str(text) if text.len() > TEXT_HEAD => Some(text_head(text)),
        Value::Str(_) => index_value(value),
        Value::Temporal(value) => temporal_bound(value),
        _ => None,
    };
    let (lo, hi) = (lower.map(bound), upper.map(bound));
    let tag = match (&lo, &hi) {
        (Some(None), _) | (_, Some(None)) | (None, None) => return None,
        (Some(Some(lo)), Some(Some(hi))) if lo[0] != hi[0] => return None,
        (Some(Some(bound)), _) | (_, Some(Some(bound))) => bound[0],
    };
    let lo = lo.flatten().map_or(key(tag, &[]), |lo| key(tag, &lo[1..]));
    let hi = hi
        .flatten()
        .map_or(key(tag + 1, &[]), |hi| upper_end(key(tag, &hi[1..])));
    Some(vec![(lo, hi)])
}

/// The node at the end of an index key.
fn index_entry_node(key: &[u8]) -> Result<NodeId, StoreError> {
    let tail = key.get(key.len().saturating_sub(8)..);
    node_id_value(tail.ok_or_else(|| StoreError::Corrupt("scalar index key length".into()))?)
}

/// Scan a ready scalar index between two bounds (inclusive; callers re-check
/// strict bounds) or by string prefix. Returns `false`, visiting nothing,
/// when no ready index can answer: strings, dates and times, and numbers. An index that
/// leaves out the infinities ([`NodeType::index_extended`]) needs two finite bounds
/// for numbers, because an infinity matches a range open at one end.
pub fn visit_index_range<E: From<GraphError> + From<StoreError>>(
    txn: &Txn<'_>,
    ty: &NodeType,
    field: &str,
    lower: Option<&Value>,
    upper: Option<&Value>,
    prefix: Option<&str>,
    mut visit: impl FnMut(NodeId) -> Result<(), E>,
) -> Result<bool, E> {
    if !ty.index_online(field) || !scalar_indexes_ready(txn)? {
        return Ok(false);
    }
    let Some(ranges) = index_ranges(ty, field, lower, upper, prefix) else {
        return Ok(false);
    };
    for (lo, hi) in ranges {
        txn.visit_range::<E>(Cf::Idx, &lo, &hi, |key, _| visit(index_entry_node(key)?))?;
    }
    Ok(true)
}

/// Where [`visit_index_ordered`] finds the value of a node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Placed {
    /// After every value visited before it.
    Next,
    /// Beside the value visited last: equal to it, or in an order the index does not know (long
    /// texts that begin alike, one instant in two zones).
    Beside,
    /// Not in order: a list, a map, NaN or a duration. These come before all others.
    Unordered,
}

/// The nodes [`visit_index_range`] visits, in the order `ORDER BY` gives their values. Without
/// bounds and prefix, every node whose `field` is not null, in an index that has them all
/// ([`NodeType::index_extended`]). Returns `false`, visiting nothing, when no ready index can.
#[allow(clippy::too_many_arguments)]
pub fn visit_index_ordered<E: From<GraphError> + From<StoreError>>(
    txn: &Txn<'_>,
    ty: &NodeType,
    field: &str,
    lower: Option<&Value>,
    upper: Option<&Value>,
    prefix: Option<&str>,
    descending: bool,
    mut visit: impl FnMut(NodeId, Placed) -> Result<(), E>,
) -> Result<bool, E> {
    if !ty.index_online(field) || !scalar_indexes_ready(txn)? {
        return Ok(false);
    }
    let field_prefix = index_field_prefix(ty.id, field);
    let at = field_prefix.len();
    let every = |tag: u8| {
        let key = |tag: u8| [&field_prefix[..], &[tag]].concat();
        (key(tag), key(tag + 1))
    };
    let (mut ranges, unordered) = if lower.or(upper).is_none() && prefix.is_none() {
        if !ty.index_extended(field) {
            return Ok(false);
        }
        let (least, most) = (f64::NEG_INFINITY, f64::INFINITY);
        let (least, most) = (Value::Float(least), Value::Float(most));
        // The order across types: see `sort_key` of a temporal value and `rank` in the executor.
        let mut ranges = b"ZLDTCsb".map(every).to_vec();
        ranges.extend(index_ranges(ty, field, Some(&least), Some(&most), None).unwrap_or_default());
        let unordered = [b'P', ELEMENT, LONG_LIST, NO_ELEMENT, OTHER].map(every);
        (ranges, unordered.to_vec())
    } else {
        match index_ranges(ty, field, lower, upper, prefix) {
            Some(ranges) => (ranges, vec![]),
            None => return Ok(false),
        }
    };
    for (lo, hi) in unordered {
        txn.visit_range::<E>(Cf::Idx, &lo, &hi, |key, _| {
            visit(index_entry_node(key)?, Placed::Unordered)
        })?;
    }
    // Numbers are up to four ranges: integers and other floats, each by sign, whose first bit is
    // set for the negative ones. Those of one sign are read side by side.
    let is_number = |key: &[u8]| matches!(key[at], b'i' | b'f');
    let is_negative = |key: &[u8]| key[at + 1] & 0x80 != 0;
    let first_number = ranges
        .iter()
        .position(|(lo, _)| is_number(lo))
        .unwrap_or(ranges.len());
    let numbers = ranges.split_off(first_number);
    let (negative, positive) = numbers.into_iter().partition(|(lo, _)| is_negative(lo));
    let mut stages: Vec<Vec<_>> = ranges.into_iter().map(|range| vec![range]).collect();
    stages.extend([negative, positive]);
    if descending {
        stages.reverse();
    }
    let mut last: Option<Vec<u8>> = None;
    for stage in stages {
        let mut walks = Vec::with_capacity(stage.len());
        for (lo, hi) in stage {
            // The bits of a negative float grow as it falls.
            let falls = lo[at] == b'f' && is_negative(&lo);
            let mut walk = txn.walk_keys(Cf::Idx, &lo, &hi, descending != falls)?;
            let head = walk.next_key()?;
            walks.push((walk, head));
        }
        loop {
            let next = match &walks[..] {
                [(_, Some(int)), (_, Some(float))] => {
                    usize::from(int_below_float(&int[at + 1..], &float[at + 1..])? == descending)
                }
                walks => match walks.iter().position(|(_, head)| head.is_some()) {
                    Some(next) => next,
                    None => break,
                },
            };
            let (walk, head) = &mut walks[next];
            let key = std::mem::replace(head, walk.next_key()?).expect("a head was found");
            let id = index_entry_node(&key)?;
            let value = ordered_part(key.get(at..key.len() - 8).unwrap_or_default());
            let placed = match &last {
                Some(last) if last == value => Placed::Beside,
                _ => {
                    last = Some(value.to_vec());
                    Placed::Next
                }
            };
            visit(id, placed)?;
        }
    }
    Ok(true)
}

/// Whether the integer of an entry is below its float, which is never equal to one: it has a
/// fraction, or is outside the range of integers.
fn int_below_float(int: &[u8], float: &[u8]) -> Result<bool, StoreError> {
    let bits = |bytes: &[u8]| -> Result<[u8; 8], StoreError> {
        let bytes = bytes.get(..8).and_then(|bytes| bytes.try_into().ok());
        bytes.ok_or_else(|| StoreError::Corrupt("scalar index key length".into()))
    };
    let (int, float) = (
        i64::from_be_bytes(bits(int)?),
        f64::from_be_bytes(bits(float)?),
    );
    // `as` saturates at the ends of i64, which is right above it and wrong below.
    Ok(float >= i64::MIN as f64 && int <= float.floor() as i64)
}

/// The bytes of an encoded value whose order is that of `ORDER BY`: without the zone of a
/// moment, whose key is not in the order of its name, and without the digest of a long text.
fn ordered_part(value: &[u8]) -> &[u8] {
    let ordered = match value.first() {
        Some(b'Z') => 13,
        // Within a text a zero byte is followed by 0xFF or, at its end, by 0x01.
        Some(b's') => match value.len().checked_sub(18) {
            Some(digest) if value[digest..].starts_with(&[0x00, 0x02]) => digest,
            _ => value.len(),
        },
        _ => value.len(),
    };
    &value[..ordered.min(value.len())]
}

/// Stream every relationship whose owner node (source in `out`, target in
/// `in`) has type `ty`, in key order, optionally keeping only `edge_types`.
pub fn visit_edges_of_label<E: From<GraphError> + From<StoreError>>(
    txn: &Txn,
    cf: Cf,
    ty: TypeId,
    edge_types: &[EdgeTypeId],
    mut visit: impl FnMut(NodeId, EdgeRef, &[u8]) -> Result<(), E>,
) -> Result<(), E> {
    if !matches!(cf, Cf::Out | Cf::In) {
        return Err(
            StoreError::Corrupt("adjacency requires out or in column family".into()).into(),
        );
    }
    let (lo, inclusive_hi) = NodeId::type_range(0, ty).map_err(GraphError::from)?;
    let hi = (inclusive_hi.0 + 1).to_be_bytes();
    txn.visit_range::<E>(cf, &lo.0.to_be_bytes(), &hi, |key, value| {
        let (owner, edge_type, other, id) = decode_edge_key(key).map_err(GraphError::from)?;
        if edge_types.is_empty() || edge_types.contains(&edge_type) {
            visit(
                owner,
                EdgeRef {
                    edge_type,
                    other,
                    id,
                },
                value,
            )?;
        }
        Ok(())
    })
}

/// Whether one directed relationship exists.
pub fn edge_exists(
    txn: &Txn,
    (source, edge_type, target, id): (NodeId, EdgeTypeId, NodeId, EdgeId),
) -> Result<bool, StoreError> {
    txn.with_get(Cf::Out, &edge_key(source, edge_type, target, id), |bytes| {
        Ok(bytes.is_some())
    })
}

pub fn merge_edge(
    txn: &mut Txn,
    catalog: &Catalog,
    src: NodeId,
    edge_type: &str,
    dst: NodeId,
    props: &BTreeMap<String, Value>,
) -> Result<(), GraphError> {
    merge_edge_with_control(txn, catalog, src, edge_type, dst, props, None)
}

type EdgeWriteControl<'a, E> = Option<&'a mut dyn FnMut(usize) -> Result<(), E>>;

/// Merge an unkeyed relationship, allowing admission before decoding its old row.
pub fn merge_edge_with_control<E: From<GraphError> + From<StoreError>>(
    txn: &mut Txn,
    catalog: &Catalog,
    src: NodeId,
    edge_type: &str,
    dst: NodeId,
    props: &BTreeMap<String, Value>,
    control: EdgeWriteControl<'_, E>,
) -> Result<(), E> {
    merge_edge_with_outcome(txn, catalog, src, edge_type, dst, props, control).map(|_| ())
}

/// Merge an unkeyed relationship and return whether it was created.
pub fn merge_edge_with_outcome<E: From<GraphError> + From<StoreError>>(
    txn: &mut Txn,
    catalog: &Catalog,
    src: NodeId,
    edge_type: &str,
    dst: NodeId,
    props: &BTreeMap<String, Value>,
    control: EdgeWriteControl<'_, E>,
) -> Result<bool, E> {
    let et = catalog
        .edge_type(edge_type)
        .ok_or_else(|| GraphError::UnknownEdgeType(edge_type.to_string()))?;
    if !et.merge_key_fields.is_empty() {
        return Err(
            GraphError::Catalog("keyed relationships require merge_keyed_edge".into()).into(),
        );
    }
    write_edge(
        txn,
        catalog.version,
        et,
        (src, dst, EdgeId::MERGED),
        props,
        false,
        control,
    )
}

pub(crate) fn row_property<'a>(row: &'a Row, ty: &EdgeType, name: &str) -> Option<&'a Value> {
    row.extra.get(name).or_else(|| {
        ty.columns
            .iter()
            .find(|column| column.name == name)
            .and_then(|column| row.columns.get(&column.id))
    })
}

pub(crate) fn key_error(name: &str) -> GraphError {
    GraphError::Catalog(format!(
        "relationship merge key {name} requires a nonempty immutable string"
    ))
}

/// Merge one opted-in keyed relationship; admit only key fields while scanning
/// and the matching row before mutation. Pair dependencies reject duplicate keys.
#[allow(clippy::too_many_arguments)]
pub fn merge_keyed_edge<E: From<GraphError> + From<StoreError>>(
    txn: &mut Txn,
    catalog: &Catalog,
    src: NodeId,
    edge_type: &str,
    dst: NodeId,
    either_direction: bool,
    props: &BTreeMap<String, Value>,
    mut control: impl FnMut(usize) -> Result<(), E>,
) -> Result<(NodeId, NodeId, EdgeId, bool), E> {
    check_edge_props(props)?;
    let ty = catalog
        .edge_type(edge_type)
        .ok_or_else(|| GraphError::UnknownEdgeType(edge_type.to_string()))?;
    if ty.merge_key_fields.is_empty() {
        return Err(GraphError::Catalog("relationship type has no merge key".into()).into());
    }
    for field in &ty.merge_key_fields {
        if !matches!(props.get(field), Some(Value::Str(value)) if !value.is_empty()) {
            return Err(key_error(field).into());
        }
    }
    let index_field = if txn.has_relationship_index_format()
        && ty.property_indexes.iter().any(|index| {
            index.state == RelationshipIndexState::Ready
                && ty.merge_key_fields.contains(&index.property)
        }) {
        txn.with_get(Cf::Meta, CATALOG_KEY, |bytes| {
            control(bytes.map_or(0, |bytes| {
                bytes.len().saturating_mul(16).saturating_add(4096)
            }))
        })?;
        let current = crate::catalog::load(txn)?;
        if current.version != catalog.version {
            return Err(GraphError::Catalog("catalog changed; reload catalog".into()).into());
        }
        current.edge_type(edge_type).and_then(|current| {
            current
                .property_indexes
                .iter()
                .find(|index| {
                    index.state == RelationshipIndexState::Ready
                        && ty.merge_key_fields.contains(&index.property)
                })
                .map(|index| index.property.clone())
        })
    } else {
        None
    };
    let lookup_bytes = index_field.as_ref().map_or(0, |field| {
        let value_bytes = match props.get(field) {
            Some(Value::Str(value)) => value.len().min(64 * 1024),
            _ => 0,
        };
        // Escaping and iterator bounds can retain several copies of the search prefix.
        4096 + field.len().saturating_mul(8) + value_bytes.saturating_mul(24)
    });
    if index_field.is_some() {
        control(lookup_bytes)?;
    }
    let mut found = None;
    let orientations = [(src, dst), (dst, src)];
    let count = if either_direction && src != dst { 2 } else { 1 };
    for (source, target) in orientations.into_iter().take(count) {
        let prefix = edge_key(source, ty.id, target, EdgeId::MERGED);
        let mut visit = |key: &[u8], bytes: &[u8]| {
            let mut matches = true;
            for field in &ty.merge_key_fields {
                let column = ty
                    .columns
                    .iter()
                    .find(|column| column.name == *field)
                    .map(|column| column.id);
                control(
                    lookup_bytes.saturating_add(
                        estimate_row_field_allocation(bytes, column, field)
                            .map_err(StoreError::from)?
                            .unwrap_or(0),
                    ),
                )?;
                let actual = decode_row_field(bytes, column, field).map_err(StoreError::from)?;
                let Some(Value::Str(value)) = actual.as_ref() else {
                    return Err(key_error(field).into());
                };
                if value.is_empty() {
                    return Err(key_error(field).into());
                }
                matches &= actual.as_ref() == props.get(field);
            }
            if matches {
                if found.is_some() {
                    return Err(GraphError::Catalog(
                        "relationship merge key matches multiple stored relationships".into(),
                    )
                    .into());
                }
                let (_, _, _, id) = decode_edge_key(key).map_err(GraphError::from)?;
                found = Some((source, target, id));
            }
            Ok(())
        };
        let indexed = if let Some(field) = &index_field {
            crate::relationship_index::visit_equality_pair_for_update(
                txn,
                ty,
                field,
                &props[field],
                source,
                target,
                &mut visit,
            )?
        } else {
            false
        };
        if !indexed {
            txn.visit_prefix_for_update::<E>(Cf::Out, &prefix[..18], visit)?;
        }
    }
    let created = found.is_none();
    let (source, target, id) = match found {
        Some(found) => found,
        None => (src, dst, txn.next_edge_id()?),
    };
    write_edge(
        txn,
        catalog.version,
        ty,
        (source, target, id),
        props,
        !created,
        Some(&mut control),
    )?;
    Ok((source, target, id, created))
}

/// Update an existing physical relationship, preserving its immutable merge key.
pub fn update_edge_with_id(
    txn: &mut Txn,
    catalog: &Catalog,
    src: NodeId,
    edge_type: &str,
    dst: NodeId,
    id: EdgeId,
    props: &BTreeMap<String, Value>,
) -> Result<(), GraphError> {
    update_edge_with_control(txn, catalog, edge_type, (src, dst, id), props, None)
}

/// Update one physical relationship, allowing admission before decoding its old row.
pub fn update_edge_with_control<E: From<GraphError> + From<StoreError>>(
    txn: &mut Txn,
    catalog: &Catalog,
    edge_type: &str,
    edge: (NodeId, NodeId, EdgeId),
    props: &BTreeMap<String, Value>,
    control: EdgeWriteControl<'_, E>,
) -> Result<(), E> {
    let et = catalog
        .edge_type(edge_type)
        .ok_or_else(|| GraphError::UnknownEdgeType(edge_type.to_string()))?;
    write_edge(txn, catalog.version, et, edge, props, true, control).map(|_| ())
}

fn write_edge<E: From<GraphError> + From<StoreError>>(
    txn: &mut Txn,
    schema_version: u32,
    et: &EdgeType,
    (src, dst, id): (NodeId, NodeId, EdgeId),
    props: &BTreeMap<String, Value>,
    must_exist: bool,
    control: EdgeWriteControl<'_, E>,
) -> Result<bool, E> {
    check_edge_props(props)?;
    if !et.signatures.contains(&(src.type_id(), dst.type_id())) {
        return Err(GraphError::BadSignature(et.name.clone()).into());
    }
    let out = edge_key(src, et.id, dst, id);
    txn.depend(Cf::Out, &out);
    let previous = txn.with_get(Cf::Out, &out, |bytes| {
        let Some(bytes) = bytes else {
            return if must_exist {
                Err(GraphError::Catalog("relationship no longer exists".into()).into())
            } else {
                Ok(None)
            };
        };
        if let Some(control) = control {
            // Admit the stored bytes, owned decode and encoding buffer overlap.
            // The caller separately budgets the incoming property values.
            let decoded = estimate_row_allocation(bytes).map_err(StoreError::from)?;
            let estimate = bytes
                .len()
                .checked_mul(4)
                .and_then(|raw| raw.checked_add(decoded))
                .ok_or_else(|| {
                    StoreError::Corrupt("edge write allocation estimate overflow".into())
                })?;
            control(estimate)?;
        }
        Ok::<_, E>(Some(decode_row(bytes).map_err(StoreError::from)?))
    })?;
    let existed = previous.is_some();
    // Track both endpoint dependencies to conflict with concurrent deletion.
    // A stored relationship implies both endpoints exist in this view (a node
    // keeps its relationships until they are deleted), so only a new one
    // reads them. Validate the pinned bytes without decoding unused properties.
    for endpoint in [src, dst].into_iter().take(if src == dst { 1 } else { 2 }) {
        let key = endpoint.0.to_be_bytes();
        txn.depend(Cf::Node, &key);
        if !existed {
            txn.with_get(Cf::Node, &key, |bytes| {
                let bytes = bytes.ok_or(GraphError::NodeNotFound(endpoint))?;
                estimate_node_allocation(bytes)?;
                Ok::<_, E>(())
            })?;
        }
    }
    let mut row = previous.unwrap_or_default();
    for field in &et.merge_key_fields {
        let current = row_property(&row, et, field);
        let supplied = props.get(field);
        let key = supplied.or(current);
        if !matches!(key, Some(Value::Str(value)) if !value.is_empty())
            || (existed && supplied.is_some() && supplied != current)
        {
            return Err(key_error(field).into());
        }
    }
    row.schema_version = schema_version;
    let set = apply_props(&mut row, &et.columns, props);
    // The merge key of a relationship that existed is what found it: it was not set again.
    let keys = et
        .merge_key_fields
        .iter()
        .filter(|key| props.contains_key(*key));
    let keys = if existed { keys.count() as u64 } else { 0 };
    txn.changes.properties_set += set - keys;
    txn.changes.relationships_created += u64::from(!existed);
    if txn.has_typed_property_format() {
        check_property_types(&row, &et.columns, &et.name)?;
    }
    if txn.has_relationship_index_format() {
        crate::relationship_index::track_definition(txn, et)?;
        crate::relationship_index::update(txn, et, &out, &row)?;
    }
    txn.put(Cf::Out, out, encode_row(&row));
    txn.put(Cf::In, edge_key(dst, et.id, src, id), Vec::new());
    Ok(!existed)
}

/// Read one directed relationship's stored property row, if it exists.
/// `control` receives the decode allocation estimate before decoding.
pub fn edge_row_with_control<E: From<GraphError> + From<StoreError>>(
    txn: &Txn,
    (source, edge_type, target, id): (NodeId, EdgeTypeId, NodeId, EdgeId),
    control: impl FnMut(usize) -> Result<(), E>,
) -> Result<Option<Row>, E> {
    with_edge_bytes(txn, (source, edge_type, target, id), |bytes| {
        bytes
            .map(|bytes| decode_edge_row_with_control(bytes, control))
            .transpose()
    })
}

/// Visit one directed relationship's stored property row, encoded.
pub fn with_edge_bytes<E: From<StoreError>, R>(
    txn: &Txn,
    (source, edge_type, target, id): (NodeId, EdgeTypeId, NodeId, EdgeId),
    visit: impl FnOnce(Option<&[u8]>) -> Result<R, E>,
) -> Result<R, E> {
    txn.with_get(Cf::Out, &edge_key(source, edge_type, target, id), visit)
}

/// [`with_edge_bytes`] for each of `edges` in order, read in one call.
pub fn with_edges_bytes<E: From<StoreError>>(
    txn: &Txn,
    edges: &[(NodeId, EdgeTypeId, NodeId, EdgeId)],
    visit: impl FnMut(usize, Option<&[u8]>) -> Result<(), E>,
) -> Result<(), E> {
    let key = |&(source, ty, target, id): &(NodeId, EdgeTypeId, NodeId, EdgeId)| {
        edge_key(source, ty, target, id)
    };
    let keys: Vec<_> = edges.iter().map(key).collect();
    txn.with_multi_get(Cf::Out, &keys, keys.is_sorted(), visit)
}

/// Decode a whole stored relationship row; `control` admits its allocation first.
pub fn decode_edge_row_with_control<E: From<StoreError>>(
    bytes: &[u8],
    mut control: impl FnMut(usize) -> Result<(), E>,
) -> Result<Row, E> {
    control(estimate_row_allocation(bytes).map_err(StoreError::from)?)?;
    Ok(decode_row(bytes).map_err(StoreError::from)?)
}

/// Decode one property of a stored relationship row; `Value::Null` when absent.
pub fn decode_edge_field_with_control<E: From<StoreError>>(
    bytes: &[u8],
    column: Option<u16>,
    name: &str,
    mut control: impl FnMut(usize) -> Result<(), E>,
) -> Result<Value, E> {
    let located = locate_row_field(bytes, column, name).map_err(StoreError::from)?;
    if let Some(estimate) = located.estimate {
        control(estimate)?;
    }
    Ok(located
        .decode()
        .map_err(StoreError::from)?
        .unwrap_or(Value::Null))
}

/// The reserved relationship property naming the source tables a relationship was loaded
/// from. Like every `acl_*` name it reads as null; the table axis judges it.
pub const EDGE_SOURCES: &str = "acl_sources";

/// H2: may a reader see relationship `row` of `edge_type` on the table axis? A relationship
/// that declares `acl_sources` is judged like a node on its `sources` (any table readable, none
/// denied); one that declares none follows its endpoints alone, unless a table is denied.
pub fn edge_row_readable(
    catalog: Option<&Catalog>,
    edge_type: EdgeTypeId,
    row: &Row,
    policy: &ReadVisibility,
) -> bool {
    if !policy.tables_engaged() {
        return true;
    }
    match edge_sources(catalog, edge_type, row) {
        // Nothing says that no denied table wrote it.
        None => policy.denied_tables.is_empty(),
        Some(tables) => policy.reads_tables(&tables),
    }
}

/// The tables relationship `row` declares in [`EDGE_SOURCES`], or `None` when it declares
/// none. Anything but a string or a list of them names no table, which no reader may read.
fn edge_sources(
    catalog: Option<&Catalog>,
    edge_type: EdgeTypeId,
    row: &Row,
) -> Option<Vec<String>> {
    let declared = catalog
        .and_then(|c| c.edge_types.iter().find(|t| t.id == edge_type))
        .and_then(|t| t.columns.iter().find(|c| c.name == EDGE_SOURCES))
        .and_then(|c| row.columns.get(&c.id))
        .or_else(|| row.extra.get(EDGE_SOURCES));
    declared_sources(declared)
}

fn declared_sources(declared: Option<&Value>) -> Option<Vec<String>> {
    let name = |v: &Value| match v {
        Value::Str(s) => Some(s.clone()),
        _ => None,
    };
    match declared {
        None | Some(Value::Null) => None,
        Some(Value::List(items)) => Some(
            items
                .iter()
                .map(name)
                .collect::<Option<_>>()
                .unwrap_or_default(),
        ),
        Some(v) => Some(name(v).into_iter().collect()),
    }
}

/// [`edge_row_readable`] for an encoded row: most rows declare no tables, which takes no
/// decoding to see. `control` admits decoding one that does.
pub fn edge_bytes_readable<E: From<StoreError>>(
    catalog: &Catalog,
    edge_type: EdgeTypeId,
    bytes: &[u8],
    policy: &ReadVisibility,
    control: impl FnMut(usize) -> Result<(), E>,
) -> Result<bool, E> {
    let column = catalog
        .edge_types
        .iter()
        .find(|t| t.id == edge_type)
        .and_then(|t| t.columns.iter().find(|c| c.name == EDGE_SOURCES))
        .map(|c| c.id);
    let located = locate_row_field(bytes, column, EDGE_SOURCES).map_err(StoreError::from)?;
    if located.estimate.is_none() {
        return Ok(policy.denied_tables.is_empty());
    }
    let row = decode_edge_row_with_control(bytes, control)?;
    Ok(edge_row_readable(Some(catalog), edge_type, &row, policy))
}

/// The tables that wrote relationship `row`, for its property rules.
pub fn edge_tables(catalog: Option<&Catalog>, edge_type: EdgeTypeId, row: &Row) -> ElementTables {
    ElementTables::new(&edge_sources(catalog, edge_type, row).unwrap_or_default())
}

/// [`edge_tables`] of an encoded row.
pub fn edge_bytes_tables<E: From<StoreError>>(
    catalog: &Catalog,
    edge_type: EdgeTypeId,
    bytes: &[u8],
    control: impl FnMut(usize) -> Result<(), E>,
) -> Result<ElementTables, E> {
    let column = catalog
        .edge_types
        .iter()
        .find(|t| t.id == edge_type)
        .and_then(|t| t.columns.iter().find(|c| c.name == EDGE_SOURCES))
        .map(|c| c.id);
    let declared = decode_edge_field_with_control(bytes, column, EDGE_SOURCES, control)?;
    Ok(ElementTables::new(
        &declared_sources(Some(&declared)).unwrap_or_default(),
    ))
}

/// Stream directional adjacency without copying stored edge property values.
pub fn visit_edges<E: From<GraphError> + From<StoreError>>(
    txn: &Txn,
    cf: Cf,
    node: NodeId,
    visit: impl FnMut(EdgeRef) -> Result<(), E>,
) -> Result<(), E> {
    visit_edge_prefix(txn, cf, &node.0.to_be_bytes(), visit)
}

/// [`visit_edges`] from relationship type `first` on: a caller that has had enough of one type
/// goes on with the next without reading the rest.
pub fn visit_edges_from<E: From<GraphError> + From<StoreError>>(
    txn: &Txn,
    cf: Cf,
    node: NodeId,
    first: EdgeTypeId,
    mut visit: impl FnMut(EdgeRef) -> Result<(), E>,
) -> Result<(), E> {
    if first.0 == 0 {
        return visit_edges(txn, cf, node, visit);
    }
    let (mut from, mut to) = (Vec::with_capacity(10), Vec::with_capacity(8));
    put_u64(&mut from, node.0);
    put_u16(&mut from, first.0);
    put_u64(&mut to, node.0 + 1);
    txn.visit_range::<E>(cf, &from, &to, |key, _| {
        let (_, edge_type, other, id) = decode_edge_key(key).map_err(GraphError::from)?;
        visit(EdgeRef {
            edge_type,
            other,
            id,
        })
    })
}

/// Stream one relationship type using the exact node/type key prefix.
/// Snapshot visibility, pending writes and callback errors follow `visit_edges`.
pub fn visit_edges_of_type<E: From<GraphError> + From<StoreError>>(
    txn: &Txn,
    cf: Cf,
    node: NodeId,
    edge_type: EdgeTypeId,
    visit: impl FnMut(EdgeRef) -> Result<(), E>,
) -> Result<(), E> {
    let mut prefix = [0; 10];
    prefix[..8].copy_from_slice(&node.0.to_be_bytes());
    prefix[8..].copy_from_slice(&edge_type.0.to_be_bytes());
    visit_edge_prefix(txn, cf, &prefix, visit)
}

fn visit_edge_prefix<E: From<GraphError> + From<StoreError>>(
    txn: &Txn,
    cf: Cf,
    prefix: &[u8],
    mut visit: impl FnMut(EdgeRef) -> Result<(), E>,
) -> Result<(), E> {
    if !matches!(cf, Cf::Out | Cf::In) {
        return Err(
            StoreError::Corrupt("adjacency requires out or in column family".into()).into(),
        );
    }
    txn.visit_adjacency::<E>(cf, prefix, |key| {
        let (_, edge_type, other, id) = decode_edge_key(key).map_err(GraphError::from)?;
        visit(EdgeRef {
            edge_type,
            other,
            id,
        })
    })
}

/// Reads the relationships of `nodes` that visits are about to ask for into the memory they are
/// answered from, and adds the nodes at their other end to `ends`. It changes no answer: what
/// is not read here, for being long or for an error, is read by its visit. `false` when the
/// lists were in memory, but for one at most.
pub fn read_edges_ahead(
    txn: &Txn,
    cf: Cf,
    nodes: &[NodeId],
    types: &[EdgeTypeId],
    ends: &mut Vec<NodeId>,
) -> bool {
    let mut read = |ty: Option<&EdgeTypeId>| {
        let prefix = |node: &NodeId| {
            let mut prefix = node.0.to_be_bytes().to_vec();
            prefix.extend(ty.iter().flat_map(|ty| ty.0.to_be_bytes()));
            prefix
        };
        let prefixes: Vec<Vec<u8>> = nodes.iter().map(prefix).collect();
        let key = if ty.is_some() { 16 } else { 18 };
        let mut seen = |list: &[u8]| {
            // A visit may have kept a longer one: `ends` stays short.
            if list.len() > SHORT_LIST * key || ends.len() > 128 * SHORT_LIST {
                return;
            }
            for rest in list.chunks_exact(key) {
                let other = rest[key - 16..key - 8].try_into().expect("eight bytes");
                ends.push(NodeId(u64::from_be_bytes(other)));
            }
        };
        // The visit meets the error, if it comes to that node.
        txn.adjacency_ahead(cf, &prefixes, SHORT_LIST, &mut seen)
            .unwrap_or(false)
    };
    match types {
        [] => read(None),
        // Each of them, whatever the first says.
        types => types.iter().filter(|ty| read(Some(ty))).count() > 0,
    }
}

/// The longest list read whole, and kept in memory, to find the relationships that end on a
/// given node: in a longer one they are looked for.
const SHORT_LIST: usize = 64;

/// Stream the relationships of `node` whose other end is `other`, in the order of
/// [`visit_edges`], without reading the rest of a long list: a relationship's key goes on
/// with its other end. `types` limits the relationship types; empty, every type of `catalog`.
pub fn visit_edges_to<E: From<GraphError> + From<StoreError>>(
    txn: &Txn,
    catalog: &Catalog,
    cf: Cf,
    (node, other): (NodeId, NodeId),
    types: &[EdgeTypeId],
    mut visit: impl FnMut(EdgeRef) -> Result<(), E>,
) -> Result<(), E> {
    let mut each = |key: &[u8]| {
        let (_, edge_type, other, id) = decode_edge_key(key).map_err(GraphError::from)?;
        visit(EdgeRef {
            edge_type,
            other,
            id,
        })
    };
    let end = other.0.to_be_bytes();
    let mut key = [0; 26];
    key[..8].copy_from_slice(&node.0.to_be_bytes());
    let every: Vec<EdgeTypeId>;
    let mut types = types;
    if types.is_empty() {
        if let Some(list) = txn.short_adjacency(cf, &key[..8], SHORT_LIST)? {
            for rest in list.as_chunks::<18>().0.iter().filter(|r| r[2..10] == end) {
                key[8..].copy_from_slice(rest);
                each(&key)?;
            }
            return Ok(());
        }
        let ids: std::collections::BTreeSet<_> =
            catalog.edge_types.iter().map(|ty| ty.id.0).collect();
        every = ids.into_iter().map(EdgeTypeId).collect();
        types = &every;
    }
    for ty in types {
        key[8..10].copy_from_slice(&ty.0.to_be_bytes());
        if let Some(list) = txn.short_adjacency(cf, &key[..10], SHORT_LIST)? {
            // Sorted by the other end.
            let (mut lo, mut hi) = (0, list.len() / 16);
            while lo < hi {
                let mid = (lo + hi) / 2;
                if list[mid * 16..mid * 16 + 8] < end[..] {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            for rest in list[lo * 16..].as_chunks::<16>().0 {
                if rest[..8] != end {
                    break;
                }
                key[10..].copy_from_slice(rest);
                each(&key)?;
            }
            continue;
        }
        key[10..18].copy_from_slice(&end);
        txn.visit_prefix::<E>(cf, &key[..18], |key, _| each(key))?;
    }
    Ok(())
}

fn edges(txn: &Txn, cf: Cf, node: NodeId) -> Result<Vec<EdgeRef>, GraphError> {
    let mut found = Vec::new();
    visit_edges::<GraphError>(txn, cf, node, |edge| {
        found.push(edge);
        Ok(())
    })?;
    Ok(found)
}
pub fn out_edges(txn: &Txn, src: NodeId) -> Result<Vec<EdgeRef>, GraphError> {
    edges(txn, Cf::Out, src)
}
pub fn in_edges(txn: &Txn, dst: NodeId) -> Result<Vec<EdgeRef>, GraphError> {
    edges(txn, Cf::In, dst)
}

/// Same listing as `edges`, but through `visit_prefix_for_update`: the whole
/// (cf, node-prefix) range becomes a tracked dependency, so a concurrent
/// `merge_edge` that adds a *new* edge under this node — one this scan could
/// not have seen — makes whichever of the two transactions commits second
/// conflict, instead of the edge surviving with a since-deleted endpoint
/// `merge_edge`'s endpoint dependency protects the opposite commit order.
fn edges_for_update(txn: &mut Txn, cf: Cf, node: NodeId) -> Result<Vec<EdgeRef>, GraphError> {
    let mut found = Vec::new();
    txn.visit_prefix_for_update::<GraphError>(cf, &node.0.to_be_bytes(), |key, _| {
        let (_, edge_type, other, id) = decode_edge_key(key)?;
        found.push(EdgeRef {
            edge_type,
            other,
            id,
        });
        Ok(())
    })?;
    Ok(found)
}

/// Delete one physical directed relationship and its incoming mirror.
/// Track both keys so a concurrent MERGE cannot silently overwrite deletion.
pub fn delete_edge(
    txn: &mut Txn,
    source: NodeId,
    edge_type: EdgeTypeId,
    target: NodeId,
    id: EdgeId,
) -> Result<bool, GraphError> {
    let out = edge_key(source, edge_type, target, id);
    let incoming = edge_key(target, edge_type, source, id);
    let mut exists = false;
    txn.visit_prefix_for_update::<StoreError>(Cf::Out, &out, |key, _| {
        exists |= key == out;
        Ok(())
    })?;
    txn.visit_prefix_for_update::<StoreError>(Cf::In, &incoming, |_, _| Ok(()))?;
    if exists {
        txn.changes.relationships_deleted += 1;
        let mut removals = Vec::new();
        if txn.has_relationship_index_format() {
            let catalog = crate::catalog::load(txn)?;
            collect_relationship_index_removals(
                &catalog,
                txn,
                edge_type,
                &out,
                |_| Ok::<_, GraphError>(()),
                &mut removals,
            )?;
        }
        for key in removals {
            txn.delete(Cf::RelationshipIdx, key);
        }
        txn.delete(Cf::Out, out);
        txn.delete(Cf::In, incoming);
    }
    Ok(exists)
}

pub fn detach_delete(txn: &mut Txn, id: NodeId) -> Result<(), GraphError> {
    let (entity_id, row) = read_node(txn, id)?.ok_or(GraphError::NodeNotFound(id))?;
    let catalog: Option<Catalog> = txn
        .get_for_update(Cf::Meta, CATALOG_KEY)?
        .map(|bytes| serde_json::from_slice(&bytes))
        .transpose()
        .map_err(catalog_error)?;
    let outgoing = edges_for_update(txn, Cf::Out, id)?;
    let incoming = edges_for_update(txn, Cf::In, id)?;
    let mut removals = Vec::new();
    if let Some(catalog) = &catalog {
        if txn.has_relationship_index_format() {
            for edge in &outgoing {
                let key = edge_key(id, edge.edge_type, edge.other, edge.id);
                collect_relationship_index_removals(
                    catalog,
                    txn,
                    edge.edge_type,
                    &key,
                    |_| Ok::<_, GraphError>(()),
                    &mut removals,
                )?;
            }
            for edge in &incoming {
                if edge.other != id {
                    let key = edge_key(edge.other, edge.edge_type, id, edge.id);
                    collect_relationship_index_removals(
                        catalog,
                        txn,
                        edge.edge_type,
                        &key,
                        |_| Ok::<_, GraphError>(()),
                        &mut removals,
                    )?;
                }
            }
        }
        if let Some(ty) = catalog.node_types.iter().find(|ty| ty.id == id.type_id()) {
            update_node_indexes(txn, ty, id, &row, &Row::default())?;
        }
    }
    for key in removals {
        txn.delete(Cf::RelationshipIdx, key);
    }
    for e in outgoing {
        txn.delete(Cf::Out, edge_key(id, e.edge_type, e.other, e.id));
        txn.delete(Cf::In, edge_key(e.other, e.edge_type, id, e.id));
    }
    for e in incoming {
        txn.delete(Cf::In, edge_key(id, e.edge_type, e.other, e.id));
        txn.delete(Cf::Out, edge_key(e.other, e.edge_type, id, e.id));
    }
    txn.delete(Cf::Pk, pk_key(&entity_id, id.type_id()));
    txn.delete(Cf::Node, node_key(id));
    txn.delete(Cf::Acl, node_key(id));
    Ok(())
}

pub(crate) fn collect_relationship_index_removals<E: From<StoreError>>(
    catalog: &Catalog,
    txn: &mut Txn,
    ty_id: EdgeTypeId,
    edge: &[u8],
    control: impl FnMut(usize) -> Result<(), E>,
    removals: &mut Vec<Vec<u8>>,
) -> Result<(), E> {
    if let Some(ty) = catalog.edge_types.iter().find(|ty| ty.id == ty_id) {
        crate::relationship_index::track_definition(txn, ty)?;
        crate::relationship_index::removal_keys(txn, ty, edge, control, removals)?;
    }
    Ok(())
}

/// Admit temporary adjacency/decode storage and staged removals before deleting.
/// The caller supplies this transaction's catalog snapshot. Control failures
/// precede all removals; range dependencies can still be recorded on refusal.
pub fn detach_delete_with_control<E: From<GraphError> + From<StoreError>>(
    txn: &mut Txn,
    catalog: &Catalog,
    id: NodeId,
    mut control: impl FnMut(usize) -> Result<(), E>,
) -> Result<(), E> {
    control(0)?;
    let mut row_bytes = 0;
    let record = get_node_with_control(txn, id, |bytes| {
        // Keep allowance for constructing the old scalar index keys as well
        // as the decoded row. The temporary row lives until removal completes.
        row_bytes = bytes;
        control(bytes.saturating_mul(2))
    })?
    .ok_or_else(|| E::from(GraphError::NodeNotFound(id)))?;
    let ty = catalog.node_types.iter().find(|ty| ty.id == id.type_id());
    let index_bytes = ty.map_or(0, |ty| {
        ty.indexed.iter().fold(0usize, |total, field| {
            total
                .saturating_add(256)
                .saturating_add(field.len().saturating_mul(2))
        })
    });
    control(
        index_bytes
            .saturating_add(record.entity_id.len())
            .saturating_add(1024),
    )?;
    let outgoing = edges_for_delete_with_control(txn, Cf::Out, id, &[], &mut control)?;
    let incoming = edges_for_delete_with_control(txn, Cf::In, id, &outgoing, &mut control)?;
    let mut removals = Vec::new();
    if txn.has_relationship_index_format() {
        for edge in &outgoing {
            let key = edge_key(id, edge.edge_type, edge.other, edge.id);
            collect_relationship_index_removals(
                catalog,
                txn,
                edge.edge_type,
                &key,
                &mut control,
                &mut removals,
            )?;
        }
        for edge in &incoming {
            let key = edge_key(edge.other, edge.edge_type, id, edge.id);
            collect_relationship_index_removals(
                catalog,
                txn,
                edge.edge_type,
                &key,
                &mut control,
                &mut removals,
            )?;
        }
    }

    for key in removals {
        txn.delete(Cf::RelationshipIdx, key);
    }
    if let Some(ty) = ty {
        // Each full-text index re-analyzes the old row into its posting keys.
        control(row_bytes.saturating_mul(ty.fulltext.len()))?;
        update_node_indexes(txn, ty, id, &record.row, &Row::default())?;
    }
    txn.changes.nodes_deleted += 1;
    txn.changes.relationships_deleted += (outgoing.len() + incoming.len()) as u64;
    for edge in outgoing {
        txn.delete(Cf::Out, edge_key(id, edge.edge_type, edge.other, edge.id));
        txn.delete(Cf::In, edge_key(edge.other, edge.edge_type, id, edge.id));
    }
    for edge in incoming {
        txn.delete(Cf::In, edge_key(id, edge.edge_type, edge.other, edge.id));
        txn.delete(Cf::Out, edge_key(edge.other, edge.edge_type, id, edge.id));
    }
    txn.delete(Cf::Pk, pk_key(&record.entity_id, id.type_id()));
    txn.delete(Cf::Node, node_key(id));
    txn.delete(Cf::Acl, node_key(id));
    Ok(())
}

fn edges_for_delete_with_control<E: From<GraphError> + From<StoreError>>(
    txn: &mut Txn,
    cf: Cf,
    node: NodeId,
    outgoing: &[EdgeRef],
    control: &mut impl FnMut(usize) -> Result<(), E>,
) -> Result<Vec<EdgeRef>, E> {
    // Reserve the range-dependency key before visit_prefix_for_update retains it.
    control(136)?;
    let mut found: Vec<EdgeRef> = Vec::new();
    txn.visit_prefix_for_update::<E>(cf, &node.0.to_be_bytes(), |key, _| {
        let (_, edge_type, other, id) = decode_edge_key(key)?;
        if cf == Cf::In
            && other == node
            && outgoing
                .binary_search_by_key(&(edge_type, other, id), |edge| {
                    (edge.edge_type, edge.other, edge.id)
                })
                .is_ok()
        {
            return Ok(());
        }
        // Both physical tombstones, including BTreeMap/key retention overhead.
        control(2 * (192 + 26))?;
        if found.len() == found.capacity() {
            let next = found.capacity().saturating_mul(2).max(4);
            // Charge the new allocation before reserve; prior capacity remains
            // accounted while the allocator moves the backing storage.
            control(next.saturating_mul(std::mem::size_of::<EdgeRef>()))?;
            found.reserve_exact(next - found.len());
        }
        found.push(EdgeRef {
            edge_type,
            other,
            id,
        });
        Ok(())
    })?;
    Ok(found)
}

/// Checks the invariants the crash test relies on: pk and node agree both
/// ways, node ids are unique, `out` and `in` mirror each other with both
/// endpoints still existing as nodes, and every id counter is above the
/// largest id in use.
pub fn check_invariants(db: &Database) -> Result<(), String> {
    let txn = db.begin();
    let err = |e: &dyn std::fmt::Display| e.to_string();
    let catalog: Option<Catalog> = txn
        .get(Cf::Meta, CATALOG_KEY)
        .map_err(|e| err(&e))?
        .map(|bytes| serde_json::from_slice(&bytes))
        .transpose()
        .map_err(|e| err(&e))?;
    let typed = db.has_typed_property_format();
    if typed != catalog.as_ref().is_some_and(Catalog::has_property_types) {
        return Err("typed properties catalog and storage format disagree".into());
    }
    if let Some(catalog) = &catalog {
        crate::relationship_index::check(&txn, catalog).map_err(|e| err(&e))?;
    }
    let ready = scalar_indexes_ready(&txn).map_err(|e| err(&e))?;
    // One thread per family, each reading it in storage order. A record and its mirror in another
    // family are compared by sum, because a lookup for each takes hours on a large graph. Sums
    // that differ send the check through again, with the lookups, to name the record.
    let catalog = catalog.as_ref();
    let keys = |txn: &Txn, find: bool| {
        let mut sum = Sum::default();
        check_each(txn, Cf::Pk, |key, value| {
            if !find {
                sum.add(&[key, value]);
                return Ok(());
            }
            let mut input = key;
            let entity_id = String::from_utf8(get_bytes(&mut input).map_err(|e| err(&e))?)
                .map_err(|e| err(&e))?;
            let ty = TypeId(get_u16(&mut input).map_err(|e| err(&e))?);
            let id = node_id_value(value).map_err(|e| err(&e))?;
            // Two keys of one node fail here too: a node holds one entity id.
            let (stored, _) = read_node(txn, id)
                .map_err(|e| err(&e))?
                .ok_or(format!("pk {entity_id} points to missing node"))?;
            if stored != entity_id || id.type_id() != ty {
                return Err(format!("pk {entity_id} and node {id:?} disagree"));
            }
            Ok(())
        })
        .map(|()| sum)
    };
    let nodes = |txn: &Txn, find: bool| {
        let (mut sum, mut indexed) = (Sum::default(), Sum::default());
        let mut counter = None;
        check_each(txn, Cf::Node, |key, value| {
            let id = node_id_value(key).map_err(|e| err(&e))?;
            let (entity_id, row) = decode_node(value).map_err(|e| err(&e))?;
            let ty = catalog.and_then(|c| c.node_types.iter().find(|ty| ty.id == id.type_id()));
            if typed && ty.is_none() {
                return Err(format!(
                    "node {id:?} has no catalog type {:?}",
                    id.type_id()
                ));
            }
            if let Some(ty) = ty {
                if typed {
                    check_property_types(&row, &ty.columns, &ty.label).map_err(|e| err(&e))?;
                }
                if ready {
                    for field in ty.indexed.iter().filter(|f| ty.index_online(f)) {
                        let prefix = index_field_prefix(ty.id, field);
                        let extended = ty.index_extended(field);
                        for key in index_keys(&prefix, &row, ty, field, id, extended) {
                            if !find {
                                indexed.add(&[&key]);
                            } else if txn.get(Cf::Idx, &key).map_err(|e| err(&e))?.is_none() {
                                return Err(format!(
                                    "missing index entry for {}.{field} node {id:?}",
                                    ty.label
                                ));
                            }
                        }
                    }
                }
            }
            let pk = pk_key(&entity_id, id.type_id());
            if !find {
                sum.add(&[&pk, &id.0.to_be_bytes()]);
            } else if txn.get(Cf::Pk, &pk).map_err(|e| err(&e))?.as_deref()
                != Some(&id.0.to_be_bytes()[..])
            {
                return Err(format!("node {id:?} has no matching pk"));
            }
            if let Some((ty, end)) = counter {
                if ty == id.type_id() && id.seq() < end {
                    return Ok(());
                }
            }
            let bytes = txn
                .get(Cf::Meta, &crate::alloc::node_counter_key(id.type_id()))
                .map_err(|e| err(&e))?
                .ok_or(format!("no id counter for type {:?}", id.type_id()))?;
            let end = u64::from_be_bytes(
                bytes
                    .as_slice()
                    .try_into()
                    .map_err(|_| "bad counter".to_string())?,
            );
            if id.seq() >= end {
                return Err(format!("node {id:?} is above its counter {end}"));
            }
            counter = Some((id.type_id(), end));
            Ok(())
        })
        .map(|()| (sum, indexed))
    };
    let entries = |txn: &Txn, find: bool| {
        let mut sum = Sum::default();
        if ready {
            if let Some(catalog) = catalog {
                for ty in &catalog.node_types {
                    for field in ty.indexed.iter().filter(|f| ty.index_online(f)) {
                        let prefix = index_field_prefix(ty.id, field);
                        txn.visit_prefix::<StoreError>(Cf::Idx, &prefix, |key, _| {
                            if !find {
                                sum.add(&[key]);
                                return Ok(());
                            }
                            let bad = || {
                                StoreError::Corrupt(format!(
                                    "stale index entry for {}.{field}",
                                    ty.label
                                ))
                            };
                            let tail = key.get(key.len().saturating_sub(8)..).ok_or_else(bad)?;
                            let id = node_id_value(tail)?;
                            let bytes = txn.get(Cf::Node, &node_key(id))?.ok_or_else(bad)?;
                            let (_, row) = decode_node(&bytes)?;
                            let extended = ty.index_extended(field);
                            let expected = index_keys(&prefix, &row, ty, field, id, extended);
                            if id.type_id() != ty.id || !expected.iter().any(|entry| entry == key) {
                                return Err(bad());
                            }
                            Ok(())
                        })
                        .map_err(|e| err(&e))?;
                    }
                }
            }
        }
        txn.visit_prefix::<StoreError>(Cf::Acl, &[], |key, value| {
            let id = node_id_value(key)?;
            if txn.get(Cf::Node, &node_key(id))?.is_none() {
                return Err(StoreError::Corrupt(
                    "private ACL references a missing node".into(),
                ));
            }
            decode_node_acl(value)?;
            Ok(())
        })
        .map_err(|e| err(&e))
        .map(|()| sum)
    };
    let edges = |txn: &Txn, cf: Cf, mirror: Cf, find: bool| {
        let mut sum = Sum::default();
        let mut checked = None;
        check_each(txn, cf, |key, value| {
            let (a, ty, b, id) = decode_edge_key(key).map_err(|e| err(&e))?;
            if cf == Cf::Out && typed {
                let definition = catalog
                    .and_then(|c| c.edge_types.iter().find(|edge| edge.id == ty))
                    .ok_or_else(|| format!("edge {id:?} has no catalog type {ty:?}"))?;
                let row = decode_row(value).map_err(|e| err(&e))?;
                check_property_types(&row, &definition.columns, &definition.name)
                    .map_err(|e| err(&e))?;
            }
            // `a` is this key's own side (source in Out, target in In): across
            // both directions of this outer loop, every logical edge's two
            // endpoints each get checked here once (fix round 1, reviewer
            // Important 2b — previously a dangling edge, endpoint deleted
            // out from under it, passed this check silently).
            // Rows of one node follow each other.
            if checked != Some(a)
                && txn
                    .get(Cf::Node, &node_key(a))
                    .map_err(|e| err(&e))?
                    .is_none()
            {
                return Err(format!(
                    "edge {a:?} {ty:?} {b:?} has a missing endpoint {a:?}"
                ));
            }
            checked = Some(a);
            if !find {
                match cf {
                    Cf::Out => sum.add(&[key]),
                    _ => sum.add(&[&edge_key(b, ty, a, id)]),
                }
            } else if txn
                .get(mirror, &edge_key(b, ty, a, id))
                .map_err(|e| err(&e))?
                .is_none()
            {
                return Err(format!(
                    "edge {a:?} {ty:?} {b:?} has no mirror in {}",
                    mirror.name()
                ));
            }
            Ok(())
        })
        .map(|()| sum)
    };
    let agree = |find: bool| -> Result<bool, String> {
        std::thread::scope(|scope| {
            let keys = scope.spawn(move || keys(&db.begin(), find));
            let nodes = scope.spawn(move || nodes(&db.begin(), find));
            let entries = scope.spawn(move || entries(&db.begin(), find));
            let out = scope.spawn(move || edges(&db.begin(), Cf::Out, Cf::In, find));
            let into = scope.spawn(move || edges(&db.begin(), Cf::In, Cf::Out, find));
            let crashed = |_| "a check pass crashed".to_owned();
            let keys = keys.join().map_err(crashed)??;
            let (nodes, indexed) = nodes.join().map_err(crashed)??;
            let entries = entries.join().map_err(crashed)??;
            let (out, into) = (out.join(), into.join());
            let (out, into) = (out.map_err(crashed)??, into.map_err(crashed)??);
            Ok(keys == nodes && indexed == entries && out == into)
        })
    };
    if !agree(false)? {
        agree(true)?;
    }
    Ok(())
}

/// The same for the same records in any order.
#[derive(Default, PartialEq)]
struct Sum(u128);
impl Sum {
    fn add(&mut self, record: &[&[u8]]) {
        use std::hash::{DefaultHasher, Hash, Hasher};
        let half = |seed: u8| {
            let mut hasher = DefaultHasher::new();
            seed.hash(&mut hasher);
            record.hash(&mut hasher);
            u128::from(hasher.finish())
        };
        self.0 = self.0.wrapping_add(half(0) << 64 | half(1));
    }
}

/// Streams a family, so a check needs no memory for the graph it reads.
fn check_each(
    txn: &Txn,
    cf: Cf,
    mut check: impl FnMut(&[u8], &[u8]) -> Result<(), String>,
) -> Result<(), String> {
    struct Message(String);
    impl From<StoreError> for Message {
        fn from(error: StoreError) -> Message {
            Message(error.to_string())
        }
    }
    txn.visit_prefix(cf, &[], |key, value| check(key, value).map_err(Message))
        .map_err(|Message(error)| error)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::{Resources, StoreConfig};
    use brainwire_core::schema::NodeSpec;

    fn setup() -> (tempfile::TempDir, Resources, Database, Catalog) {
        let dir = tempfile::tempdir().unwrap();
        let res = Resources::new(StoreConfig::for_tests());
        let db = Database::open(dir.path(), &res).unwrap();
        let mapping: GraphMapping =
            serde_json::from_str(include_str!("../../core/tests/fixtures/graph_mapping.json"))
                .unwrap();
        let cat = db.apply_ontology(&mapping).unwrap();
        (dir, res, db, cat)
    }

    fn visibility_fixture() -> (tempfile::TempDir, Resources, Database, Catalog, NodeId) {
        let (dir, resources, db, catalog) = setup();
        let mut seed = db.begin();
        let id = merge_node(
            &mut seed,
            &catalog,
            "Customer",
            "visibility-large",
            &BTreeMap::from([
                ("payload".into(), Value::Str("x".repeat(1_048_576))),
                ("document_id".into(), Value::Str("doc-1".into())),
            ]),
        )
        .unwrap();
        set_node_acl(
            &mut seed,
            id,
            &NodeAcl {
                allow: vec!["alice".into()],
                ..Default::default()
            },
        )
        .unwrap();
        seed.commit().unwrap();
        (dir, resources, db, catalog, id)
    }

    #[test]
    fn judging_a_node_costs_the_reader_nothing() {
        let (_dir, _resources, db, catalog, id) = visibility_fixture();
        let txn = db.begin();
        for (principal, expected) in [("alice", true), ("bob", false)] {
            let policy = Arc::new(ReadVisibility {
                principals: vec![principal.into()],
                ..Default::default()
            });
            let visible =
                node_visible_with_control::<GraphError>(&txn, &catalog, id, &policy, |bytes| {
                    assert_eq!(bytes, 0);
                    Ok(())
                })
                .unwrap();
            assert_eq!(visible, expected);
        }
        // The deadline is still asked.
        let error =
            node_visible_with_control::<GraphError>(&txn, &catalog, id, &Arc::default(), |_| {
                Err(GraphError::Catalog("synthetic deadline".into()))
            })
            .unwrap_err();
        assert!(matches!(error, GraphError::Catalog(ref text) if text == "synthetic deadline"));
    }

    #[test]
    fn visibility_fast_path_preserves_corruption_missing_nodes_and_grants() {
        let (_dir, _resources, db, catalog, id) = visibility_fixture();
        let policy = ReadVisibility {
            principals: vec!["alice".into()],
            ..Default::default()
        };
        let mut txn = db.begin();
        let mut with_grants = policy.clone();
        with_grants.allow_all = true;
        with_grants.knowledge_grants = Some(vec![]);
        assert!(!node_visible(&txn, &catalog, id, &with_grants).unwrap());
        // Document grants learn that the node is a document without paying for its payload.
        let with_grants = Arc::new(with_grants);
        let hidden =
            node_visible_with_control::<GraphError>(&txn, &catalog, id, &with_grants, |bytes| {
                assert!(bytes < 16_384);
                Ok(())
            });
        assert!(!hidden.unwrap());
        for deny_all in [false, true] {
            let mut check = policy.clone();
            check.deny_all = deny_all;
            txn.put(Cf::Node, node_key(id), vec![0]);
            assert!(node_visible(&txn, &catalog, id, &check).is_err());
        }
        drop(txn);
        let mut txn = db.begin();
        txn.put(Cf::Acl, node_key(id), vec![1, b'{']);
        for deny_all in [false, true] {
            let mut check = policy.clone();
            check.deny_all = deny_all;
            assert!(node_visible(&txn, &catalog, id, &check).is_err());
        }
        txn.delete(Cf::Node, node_key(id));
        assert!(!node_visible(&txn, &catalog, id, &policy).unwrap());
        let invalid = ReadVisibility {
            principals: vec![String::new()],
            ..Default::default()
        };
        assert!(node_visible(&txn, &catalog, id, &invalid).is_err());
    }

    #[test]
    fn a_schema_change_reaches_the_pages_kept_in_memory() {
        let dir = tempfile::tempdir().unwrap();
        let resources = Resources::new(StoreConfig::for_tests());
        let mapping = serde_json::from_str(
            r#"{"version":"1","nodes":[{"label":"Doc","properties":["document_id"]}]}"#,
        );
        let db = Database::open(dir.path(), &resources).unwrap();
        let catalog = db.apply_ontology(&mapping.unwrap()).unwrap();
        let mut txn = db.begin();
        let row = BTreeMap::from([("document_id".into(), Value::Str("d".into()))]);
        let id = merge_node(&mut txn, &catalog, "Doc", "a", &row).unwrap();
        txn.commit().unwrap();
        let policy = ReadVisibility {
            allow_all: true,
            knowledge_grants: Some(vec![]),
            ..Default::default()
        };
        every_visibility_check_agrees(&db.begin(), &catalog, id, &policy);
        assert!(!node_visible(&db.begin(), &catalog, id, &policy).unwrap());
        let mut txn = db.begin();
        crate::catalog::drop_property(&mut txn, "Doc", "document_id").unwrap();
        txn.commit().unwrap();
        let catalog = db.catalog().unwrap().unwrap();
        every_visibility_check_agrees(&db.begin(), &catalog, id, &policy);
        assert!(node_visible(&db.begin(), &catalog, id, &policy).unwrap());
    }

    #[test]
    fn a_page_of_long_access_lists_is_left_to_single_reads() {
        let (_dir, _resources, db, catalog, _) = visibility_fixture();
        let list = |i: usize| {
            let mut allow = vec!["alice".to_string()];
            allow.extend((0..3_000).map(|n| format!("group:{i}:{n:040}")));
            allow
        };
        let mut txn = db.begin();
        let label = &catalog.node_types.last().unwrap().label;
        let ids: Vec<_> = (0..12)
            .map(|i| {
                let id = merge_node(&mut txn, &catalog, label, &format!("{i}"), &BTreeMap::new());
                let allow = list(i);
                let acl = NodeAcl {
                    allow,
                    ..Default::default()
                };
                set_node_acl(&mut txn, *id.as_ref().unwrap(), &acl).unwrap();
                id.unwrap()
            })
            .collect();
        txn.commit().unwrap();
        let policy = Arc::new(ReadVisibility {
            principals: vec!["alice".into()],
            ..Default::default()
        });
        let txn = db.begin();
        let first = NodeId(ids[0].0 - ids[0].0 % VISIBLE_PAGE);
        let page = visible_page::<GraphError>(&txn, &catalog, first, &policy, |_| Ok(()));
        assert!(page.unwrap().is_none());
        assert!(node_visible(&txn, &catalog, ids[11], &policy).unwrap());
    }

    /// Each way to judge a node, against the policy on its fully decoded record.
    fn every_visibility_check_agrees(
        txn: &Txn,
        catalog: &Catalog,
        id: NodeId,
        policy: &ReadVisibility,
    ) {
        let free = |_| Ok::<_, GraphError>(());
        let record = get_node(txn, id).unwrap().unwrap();
        let expected = policy.is_visible(
            get_node_acl(txn, id).unwrap().as_ref(),
            has_document_id(Some(catalog), id, &record.row),
        );
        let policy = &Arc::new(policy.clone());
        let node = txn.get(Cf::Node, &node_key(id)).unwrap().unwrap();
        let acl = txn.get(Cf::Acl, &node_key(id)).unwrap();
        let acl = acl.as_deref();
        // The second time from memory, when the transaction changed nothing.
        let first = NodeId(id.0 - id.0 % VISIBLE_PAGE);
        let at = (id.0 - first.0) as usize;
        let page = || visible_page(txn, catalog, first, policy, free).unwrap();
        let page = || page().expect("short rows")[at / 64] >> (at % 64) & 1 == 1;
        let checks = [
            node_visible(txn, catalog, id, policy).unwrap(),
            node_bytes_visible_with_control(txn, catalog, id, &node, policy, free).unwrap(),
            existing_node_visible_with_control(txn, catalog, id, policy, free).unwrap(),
            node_acl_bytes_visible(catalog, id, &node, acl, policy, free).unwrap(),
            NodeJudge::new(txn, catalog, policy)
                .unwrap()
                .visible(id, free)
                .unwrap(),
            get_node_with_visibility_and_control(txn, catalog, id, policy, free)
                .unwrap()
                .unwrap()
                .1,
            page(),
            page(),
        ];
        assert_eq!(checks, [expected; 8], "{policy:?} {acl:?}");
    }

    /// Past [`SORT_AFTER`] rows the principals are looked up in order, with the same verdicts.
    #[test]
    fn many_distinct_rows_are_judged_as_the_first_ones() {
        let name = |i: usize| format!("p{}", i * 7919 % 400);
        let policies: Vec<_> = [0, 1, 9, 300]
            .into_iter()
            .map(|n| {
                Arc::new(ReadVisibility {
                    principals: (0..n).map(name).collect(),
                    ..Default::default()
                })
            })
            .collect();
        let rows: Vec<NodeAcl> = (0..2 * ACL_DECISIONS_MAX)
            .map(|i| NodeAcl {
                allow: vec![name(i * 31), name(i * 17 + 5), format!("x{i}")],
                deny: (i % 3 == 0).then(|| name(i * 13)).into_iter().collect(),
                ..Default::default()
            })
            .collect();
        let mut decisions = AclDecisions::default();
        for policy in policies.iter().chain(&policies) {
            decisions.hold(policy).unwrap();
            let mut seen = 0;
            for row in &rows {
                let bytes = encode_node_acl(row).unwrap();
                let verdict = decisions.decide(policy, Some(&bytes)).unwrap();
                assert_eq!(verdict.row, policy.is_visible(Some(row), false));
                seen += usize::from(verdict.row);
            }
            assert_eq!(seen > 0, !policy.principals.is_empty());
        }
    }

    /// What a thread remembers of one policy never answers for another: in turns, equal ones
    /// apart, and one made where another was freed.
    #[test]
    fn the_decisions_of_a_policy_are_never_used_for_another() {
        let (_dir, _resources, db, catalog, id) = visibility_fixture();
        let txn = db.begin();
        let policy = |name: &str| {
            Arc::new(ReadVisibility {
                principals: vec![name.into()],
                ..Default::default()
            })
        };
        let missing = NodeId(id.0 + 1);
        let ask = |id, policy: &Arc<ReadVisibility>| {
            node_visible_with_control::<GraphError>(&txn, &catalog, id, policy, |_| Ok(()))
        };
        let (alice, bob, again) = (policy("alice"), policy("bob"), policy("alice"));
        for _ in 0..3 {
            for (reader, sees) in [
                (&alice, true),
                (&bob, false),
                (&again, true),
                (&alice, true),
            ] {
                assert_eq!(ask(id, reader).unwrap(), sees);
            }
        }
        for i in 0..1000 {
            let mut reader = policy(if i % 2 == 0 { "alice" } else { "bob" });
            assert_eq!(ask(id, &reader).unwrap(), i % 2 == 0);
            // Held by the thread, so nobody can change it in place.
            assert!(Arc::get_mut(&mut reader).is_none());
        }
        // Refused each time and for any node, and what was held before still stands.
        let invalid = policy("");
        for _ in 0..2 {
            assert!(ask(id, &invalid).is_err());
            assert!(ask(missing, &invalid).is_err());
            assert!(NodeJudge::new(&txn, &catalog, &invalid).is_err());
            assert!(ask(id, &alice).unwrap());
            assert!(!ask(missing, &alice).unwrap());
        }
        // Another thread has decisions of its own, and lets go of the policy when it ends.
        std::thread::scope(|s| {
            let bob = s.spawn(|| ask(id, &bob).unwrap());
            assert!(!bob.join().unwrap());
        });
        assert!(ask(id, &alice).unwrap());
    }

    #[test]
    fn visibility_only_matches_full_record_evaluation_for_policy_and_acl_variants() {
        let (_dir, _resources, db, catalog, id) = visibility_fixture();
        let grant = format!("knowledge-doc:{}", "a".repeat(64));
        let policies = [
            ReadVisibility::default(),
            ReadVisibility {
                allow_all: true,
                ..Default::default()
            },
            ReadVisibility {
                allow_all: true,
                deny_all: true,
                ..Default::default()
            },
            ReadVisibility {
                principals: vec!["alice".into()],
                ..Default::default()
            },
            ReadVisibility {
                principals: vec!["alice".into()],
                allowed_connectors: Some(vec!["c1".into()]),
                entry_strict: true,
                ..Default::default()
            },
            ReadVisibility {
                principals: vec!["bob".into()],
                allowed_connectors: Some(vec!["c1".into()]),
                open_connectors: vec!["c1".into()],
                ..Default::default()
            },
            ReadVisibility {
                allow_all: true,
                knowledge_grants: Some(vec![]),
                ..Default::default()
            },
            ReadVisibility {
                principals: vec!["alice".into()],
                knowledge_grants: Some(vec![grant.clone()]),
                ..Default::default()
            },
        ];
        let acls = [
            NodeAcl::default(),
            NodeAcl {
                allow: vec!["alice".into()],
                ..Default::default()
            },
            NodeAcl {
                allow: vec!["alice".into()],
                deny: vec!["alice".into()],
                ..Default::default()
            },
            NodeAcl {
                allow: vec!["alice".into()],
                connector_ids: vec!["c1".into()],
                ..Default::default()
            },
            NodeAcl {
                allow: vec![grant],
                source_table: Some("doc_props__synthetic".into()),
                ..Default::default()
            },
        ];
        for document in [Value::Str("doc-1".into()), Value::Null] {
            let mut txn = db.begin();
            update_node(
                &mut txn,
                &catalog,
                id,
                &BTreeMap::from([
                    ("document_id".into(), document),
                    // Short enough for a page of rows to be judged at once.
                    ("payload".into(), Value::Str("x".into())),
                ]),
            )
            .unwrap();
            txn.commit().unwrap();
            for acl in acls.iter().map(Some).chain([None]) {
                let mut txn = db.begin();
                match acl {
                    Some(acl) => set_node_acl(&mut txn, id, acl).unwrap(),
                    None => txn.delete(Cf::Acl, node_key(id)),
                }
                for policy in &policies {
                    every_visibility_check_agrees(&txn, &catalog, id, policy);
                }
                txn.commit().unwrap();
                let txn = db.begin();
                for policy in &policies {
                    every_visibility_check_agrees(&txn, &catalog, id, policy);
                }
            }
        }
        let mut txn = db.begin();
        txn.delete(Cf::Acl, node_key(id));
        for policy in &policies {
            let expected = policy.is_visible(None, false);
            assert_eq!(node_visible(&txn, &catalog, id, policy).unwrap(), expected);
        }
    }

    #[test]
    fn visibility_fast_path_uses_transaction_snapshot_and_overlay() {
        let (_dir, _resources, db, catalog, id) = visibility_fixture();
        let alice = ReadVisibility {
            principals: vec!["alice".into()],
            ..Default::default()
        };
        let bob = ReadVisibility {
            principals: vec!["bob".into()],
            ..Default::default()
        };
        let snapshot = db.begin();
        let mut writer = db.begin();
        set_node_acl(
            &mut writer,
            id,
            &NodeAcl {
                allow: vec!["bob".into()],
                ..Default::default()
            },
        )
        .unwrap();
        assert!(!node_visible(&writer, &catalog, id, &alice).unwrap());
        assert!(node_visible(&writer, &catalog, id, &bob).unwrap());
        assert!(node_visible(&snapshot, &catalog, id, &alice).unwrap());
        writer.commit().unwrap();
        assert!(node_visible(&snapshot, &catalog, id, &alice).unwrap());
        assert!(!node_visible(&snapshot, &catalog, id, &bob).unwrap());
        let mut deleted = db.begin();
        assert!(node_visible(&deleted, &catalog, id, &bob).unwrap());
        detach_delete(&mut deleted, id).unwrap();
        assert!(!node_visible(&deleted, &catalog, id, &bob).unwrap());
        drop(deleted);
        assert!(node_visible(&db.begin(), &catalog, id, &bob).unwrap());
    }

    #[test]
    fn node_field_admission_rejects_large_decode_and_ignores_unrelated_payloads() {
        let (_dir, _resources, db, _catalog) = setup();
        let row = Row {
            extra: BTreeMap::from([
                ("large".into(), Value::Str("x".repeat(1_000_000))),
                ("small".into(), Value::Str("ok".into())),
            ]),
            ..Row::default()
        };
        let mut bytes = 2u32.to_be_bytes().to_vec();
        bytes.extend_from_slice(b"id");
        bytes.extend_from_slice(&encode_row(&row));
        let id = NodeId(123);
        let mut seed = db.begin();
        seed.put(Cf::Node, node_key(id), bytes.clone());
        seed.commit().unwrap();
        let txn = db.begin();
        let denied = node_field_with_control::<GraphError>(&txn, id, None, "large", |size| {
            assert!(size >= 1_000_000);
            Err(GraphError::Catalog("synthetic admission denial".into()))
        })
        .unwrap_err();
        assert!(
            matches!(denied, GraphError::Catalog(ref text) if text == "synthetic admission denial")
        );
        let cached_denied =
            decode_node_field_with_control::<StoreError>(&bytes, None, "large", |size| {
                assert!(size >= 1_000_000);
                Err(StoreError::Corrupt("synthetic admission denial".into()))
            })
            .unwrap_err();
        assert!(cached_denied
            .to_string()
            .contains("synthetic admission denial"));
        let small = node_field_with_control::<GraphError>(&txn, id, None, "small", |size| {
            assert!(size < 1024);
            Ok(())
        })
        .unwrap();
        assert_eq!(small, Some(Value::Str("ok".into())));
    }

    #[test]
    fn delete_edge_removes_both_mirrors_and_conflicts_with_concurrent_merge() {
        for merge_first in [false, true] {
            let (_dir, _resources, db, catalog) = setup();
            let (source, target) = seed_customer_and_company(&db, &catalog);
            let edge_type = catalog.edge_type("WORKS_AT").unwrap().id;
            let mut seed = db.begin();
            merge_edge(
                &mut seed,
                &catalog,
                source,
                "WORKS_AT",
                target,
                &BTreeMap::new(),
            )
            .unwrap();
            seed.commit().unwrap();
            let mut deletion = db.begin();
            let mut merge = db.begin();
            assert!(delete_edge(&mut deletion, source, edge_type, target, EdgeId::MERGED).unwrap());
            assert!(
                !delete_edge(&mut deletion, source, edge_type, target, EdgeId::MERGED).unwrap()
            );
            assert!(out_edges(&deletion, source).unwrap().is_empty());
            assert!(in_edges(&deletion, target).unwrap().is_empty());
            merge_edge(
                &mut merge,
                &catalog,
                source,
                "WORKS_AT",
                target,
                &BTreeMap::new(),
            )
            .unwrap();
            if merge_first {
                merge.commit().unwrap();
                assert!(matches!(deletion.commit(), Err(TxnError::Conflict)));
            } else {
                deletion.commit().unwrap();
                assert!(matches!(merge.commit(), Err(TxnError::Conflict)));
            }
            check_invariants(&db).unwrap();
        }
    }

    #[test]
    fn typed_adjacency_preserves_snapshot_overlay_direction_and_edge_ids() {
        let (_dir, _res, db, _cat) = setup();
        let node = NodeId(0x0102_0304_0506_0708);
        let neighbor = NodeId(node.0 + 1);
        let selected = EdgeTypeId(0x00ff);
        let adjacent = EdgeTypeId(0x0100);
        let refs = |txn: &Txn<'_>, cf, ty| {
            let mut found = Vec::new();
            visit_edges_of_type::<GraphError>(txn, cf, node, ty, |edge| {
                found.push((edge.edge_type, edge.other, edge.id));
                Ok(())
            })
            .unwrap();
            found
        };
        let mut seed = db.begin();
        for cf in [Cf::Out, Cf::In] {
            for (ty, id) in [(selected, EdgeId(7)), (adjacent, EdgeId(9))] {
                seed.put(cf, edge_key(node, ty, neighbor, id), Vec::new());
            }
            // Neither a neighboring node nor a neighboring type belongs to the prefix.
            seed.put(
                cf,
                edge_key(neighbor, selected, node, EdgeId(11)),
                Vec::new(),
            );
        }
        seed.commit().unwrap();
        let mut snapshot = db.begin();
        let mut writer = db.begin();
        for cf in [Cf::Out, Cf::In] {
            writer.put(
                cf,
                edge_key(node, selected, neighbor, EdgeId(8)),
                Vec::new(),
            );
        }
        writer.commit().unwrap();
        for cf in [Cf::Out, Cf::In] {
            assert_eq!(
                refs(&snapshot, cf, selected),
                [(selected, neighbor, EdgeId(7))]
            );
            assert_eq!(
                refs(&db.begin(), cf, selected),
                [
                    (selected, neighbor, EdgeId(7)),
                    (selected, neighbor, EdgeId(8))
                ]
            );
            assert_eq!(
                refs(&snapshot, cf, adjacent),
                [(adjacent, neighbor, EdgeId(9))]
            );
            assert!(refs(&snapshot, cf, EdgeTypeId(0x00fe)).is_empty());
            snapshot.delete(cf, edge_key(node, selected, neighbor, EdgeId(7)));
            snapshot.put(cf, edge_key(node, selected, node, EdgeId(42)), Vec::new());
            assert_eq!(
                refs(&snapshot, cf, selected),
                [(selected, node, EdgeId(42))]
            );
            let mut all = Vec::new();
            visit_edges::<GraphError>(&snapshot, cf, node, |edge| {
                all.push(edge.edge_type);
                Ok(())
            })
            .unwrap();
            assert_eq!(all, [selected, adjacent]);
        }
    }

    #[test]
    fn a_named_end_is_found_in_short_long_and_just_emptied_lists() {
        let (_dir, _res, db, cat) = setup();
        let (node, ty) = (NodeId(5), cat.edge_types[0].id);
        let to = |txn: &Txn<'_>, other, types: &[EdgeTypeId]| {
            let mut found = Vec::new();
            visit_edges_to::<GraphError>(txn, &cat, Cf::Out, (node, other), types, |edge| {
                assert_eq!((edge.edge_type, edge.other), (ty, other));
                found.push(edge.id.0);
                Ok(())
            })
            .unwrap();
            found
        };
        // Every size around the limit, then deleted from the front down to nothing: each
        // commit has to be seen by the next read, whatever the one before kept.
        for size in [1, SHORT_LIST as u64, SHORT_LIST as u64 + 1, 2000] {
            let mut seed = db.begin();
            for other in 0..size {
                for id in [3, 4] {
                    let key = edge_key(node, ty, NodeId(other * 2), EdgeId(id));
                    seed.put(Cf::Out, key, Vec::new());
                }
            }
            seed.commit().unwrap();
            let mut left = 0;
            while left < size {
                let txn = db.begin();
                for types in [&[ty][..], &[]] {
                    assert_eq!(to(&txn, NodeId(left * 2), types), [3, 4]);
                    assert_eq!(to(&txn, NodeId(size * 2 - 2), types), [3, 4]);
                    assert!(to(&txn, NodeId(left * 2 + 1), types).is_empty());
                    assert!(to(&txn, NodeId(size * 2), types).is_empty());
                }
                let next = (left + size.div_ceil(3)).min(size);
                let mut gone = db.begin();
                for other in left..next {
                    for id in [3, 4] {
                        gone.delete(Cf::Out, edge_key(node, ty, NodeId(other * 2), EdgeId(id)));
                    }
                }
                assert!(to(&gone, NodeId(left * 2), &[ty]).is_empty());
                gone.commit().unwrap();
                assert!(to(&db.begin(), NodeId(left * 2), &[ty]).is_empty());
                assert_eq!(to(&txn, NodeId(left * 2), &[ty]), [3, 4]);
                left = next;
            }
        }
    }

    #[test]
    fn lists_read_ahead_are_those_the_visits_find() {
        let (_dir, _res, db, cat) = setup();
        let ty = cat.edge_types[0].id;
        let sizes = [0, 1, 3, SHORT_LIST as u64, SHORT_LIST as u64 + 1, 500, 2, 0];
        let mut seed = db.begin();
        for (node, size) in sizes.iter().enumerate() {
            for other in 0..*size {
                let key = edge_key(NodeId(node as u64), ty, NodeId(other + 100), EdgeId(1));
                seed.put(Cf::Out, key, Vec::new());
            }
        }
        seed.commit().unwrap();
        let nodes: Vec<NodeId> = (0..sizes.len() as u64).rev().map(NodeId).collect();
        let visited = |txn: &Txn<'_>, node, types: &[EdgeTypeId]| {
            let mut found = Vec::new();
            let mut visit = |edge: EdgeRef| {
                found.push(edge.other);
                Ok(())
            };
            match types {
                [] => visit_edges::<GraphError>(txn, Cf::Out, node, &mut visit).unwrap(),
                [ty, ..] => {
                    visit_edges_of_type::<GraphError>(txn, Cf::Out, node, *ty, visit).unwrap()
                }
            }
            found
        };
        for types in [&[ty][..], &[]] {
            let txn = db.begin();
            let mut ends = vec![];
            read_edges_ahead(&txn, Cf::Out, &nodes, types, &mut ends);
            // The long ones are left to their visits.
            assert_eq!(ends.len(), 1 + 3 + SHORT_LIST + 2);
            // Read again, from memory.
            let mut again = vec![];
            read_edges_ahead(&txn, Cf::Out, &nodes, types, &mut again);
            assert_eq!(again.len(), ends.len());
            for (node, size) in sizes.iter().enumerate() {
                let expected: Vec<NodeId> = (0..*size).map(|other| NodeId(other + 100)).collect();
                assert_eq!(visited(&txn, NodeId(node as u64), types), expected);
            }
        }
        // What a transaction changed is not read ahead, and a commit is seen.
        let mut txn = db.begin();
        txn.delete(Cf::Out, edge_key(NodeId(1), ty, NodeId(100), EdgeId(1)));
        let mut ends = vec![];
        read_edges_ahead(&txn, Cf::Out, &nodes, &[ty], &mut ends);
        assert!(ends.is_empty() && visited(&txn, NodeId(1), &[ty]).is_empty());
        txn.commit().unwrap();
        let txn = db.begin();
        read_edges_ahead(&txn, Cf::Out, &nodes, &[ty], &mut ends);
        assert_eq!(ends.len(), 3 + SHORT_LIST + 2);
        assert!(visited(&txn, NodeId(1), &[ty]).is_empty());
    }

    #[test]
    fn typed_adjacency_validates_family_and_stops_on_callback_error() {
        let (_dir, _res, db, _cat) = setup();
        let node = NodeId(1);
        let ty = EdgeTypeId(0x0100);
        let mut txn = db.begin();
        txn.put(
            Cf::Out,
            edge_key(node, ty, NodeId(2), EdgeId(7)),
            Vec::new(),
        );
        txn.put(
            Cf::Out,
            edge_key(node, ty, NodeId(3), EdgeId(8)),
            Vec::new(),
        );
        let mut callbacks = 0;
        let result = visit_edges_of_type::<GraphError>(&txn, Cf::Out, node, ty, |_| {
            callbacks += 1;
            Err(StoreError::Corrupt("callback stopped".into()).into())
        });
        assert_eq!(callbacks, 1);
        assert!(result.unwrap_err().to_string().contains("callback stopped"));
        for cf in [Cf::Node, Cf::Meta, Cf::Pk, Cf::Idx] {
            assert!(visit_edges_of_type::<GraphError>(&txn, cf, node, ty, |_| {
                panic!("invalid family must not invoke callback")
            })
            .unwrap_err()
            .to_string()
            .contains("out or in"));
        }
        let mut corrupt = edge_key(node, ty, NodeId(4), EdgeId(9));
        corrupt.pop();
        txn.put(Cf::Out, corrupt, Vec::new());
        assert!(visit_edges_of_type::<GraphError>(&txn, Cf::Out, node, ty, |_| Ok(())).is_err());
    }

    #[test]
    fn index_backfill_conflicts_if_a_writer_commits_after_its_snapshot() {
        let (_dir, _res, db, cat) = setup();
        let mut mapping: GraphMapping =
            serde_json::from_str(include_str!("../../core/tests/fixtures/graph_mapping.json"))
                .unwrap();
        mapping.nodes[0].indexed_fields.push("name".into());
        let mut migration = db.begin();
        db.stage_ontology(&mut migration, &mapping, true).unwrap();
        let mut writer = db.begin();
        merge_node(
            &mut writer,
            &cat,
            "Customer",
            "new",
            &props(&[("name", Value::Str("Alice".into()))]),
        )
        .unwrap();
        writer.commit().unwrap();
        assert!(matches!(migration.commit(), Err(TxnError::Conflict)));
        assert_eq!(db.catalog().unwrap().unwrap(), cat);
        let next = db.apply_ontology(&mapping).unwrap();
        assert_eq!(
            find_by_indexed_property(
                &db.begin(),
                next.node_type("Customer").unwrap(),
                "name",
                &Value::Str("Alice".into())
            )
            .unwrap()
            .unwrap()
            .len(),
            1
        );
    }

    fn props(pairs: &[(&str, Value)]) -> BTreeMap<String, Value> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect()
    }

    /// Creates a Customer and a Company in one committed transaction, for
    /// tests that need two already-existing, already-visible nodes before
    /// opening the concurrent transactions under test.
    fn seed_customer_and_company(db: &Database, cat: &Catalog) -> (NodeId, NodeId) {
        let mut t = db.begin();
        let c = merge_node(&mut t, cat, "Customer", "c:1", &BTreeMap::new()).unwrap();
        let k = merge_node(&mut t, cat, "Company", "k:1", &BTreeMap::new()).unwrap();
        t.commit().unwrap();
        (c, k)
    }

    #[test]
    fn merge_node_is_idempotent_and_null_removes() {
        let (_d, _r, db, cat) = setup();
        let mut t = db.begin();
        let a = merge_node(
            &mut t,
            &cat,
            "Customer",
            "user:7",
            &props(&[("name", Value::Str("Ana".into()))]),
        )
        .unwrap();
        let b = merge_node(
            &mut t,
            &cat,
            "Customer",
            "user:7",
            &props(&[("segment", Value::Str("smb".into())), ("name", Value::Null)]),
        )
        .unwrap();
        t.commit().unwrap();
        assert_eq!(a, b);
        let node = get_node(&db.begin(), a).unwrap().unwrap();
        let customer = cat.node_type("Customer").unwrap();
        assert_eq!(
            node.row.columns.get(&customer.column("segment").unwrap()),
            Some(&Value::Str("smb".into()))
        );
        assert!(!node
            .row
            .columns
            .contains_key(&customer.column("name").unwrap()));
    }

    #[test]
    fn finds_by_entity_id_with_and_without_label() {
        let (_d, _r, db, cat) = setup();
        let mut t = db.begin();
        merge_node(&mut t, &cat, "Customer", "user:7", &BTreeMap::new()).unwrap();
        merge_node(&mut t, &cat, "Company", "user:7", &BTreeMap::new()).unwrap();
        merge_node(&mut t, &cat, "Customer", "user:70", &BTreeMap::new()).unwrap();
        t.commit().unwrap();
        let r = db.begin();
        assert_eq!(find_by_entity_id(&r, "user:7", None).unwrap().len(), 2);
        let customer = cat.node_type("Customer").unwrap().id;
        assert_eq!(
            find_by_entity_id(&r, "user:7", Some(customer))
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn typed_entity_lookup_preserves_snapshots_overlays_and_tombstones() {
        let (_d, _r, db, cat) = setup();
        let customer = cat.node_type("Customer").unwrap().id;
        let company = cat.node_type("Company").unwrap().id;
        let before_create = db.begin();
        let mut writer = db.begin();
        let person = merge_node(&mut writer, &cat, "Customer", "shared", &BTreeMap::new()).unwrap();
        let business =
            merge_node(&mut writer, &cat, "Company", "shared", &BTreeMap::new()).unwrap();
        assert_eq!(
            find_typed_entity_id(&writer, "shared", customer).unwrap(),
            Some(person)
        );
        assert_eq!(
            find_typed_entity_id(&writer, "shared", company).unwrap(),
            Some(business)
        );
        assert_eq!(
            find_typed_entity_id(&writer, "missing", customer).unwrap(),
            None
        );
        writer.commit().unwrap();
        assert_eq!(
            find_typed_entity_id(&before_create, "shared", customer).unwrap(),
            None
        );

        let before_delete = db.begin();
        let mut writer = db.begin();
        detach_delete(&mut writer, person).unwrap();
        assert_eq!(
            find_typed_entity_id(&writer, "shared", customer).unwrap(),
            None
        );
        assert_eq!(
            find_typed_entity_id(&writer, "shared", company).unwrap(),
            Some(business)
        );
        writer.commit().unwrap();
        assert_eq!(
            find_typed_entity_id(&before_delete, "shared", customer).unwrap(),
            Some(person)
        );
        assert_eq!(
            find_typed_entity_id(&db.begin(), "shared", customer).unwrap(),
            None
        );
    }

    #[test]
    fn typed_entity_lookup_surfaces_malformed_primary_keys() {
        let (_d, _r, db, cat) = setup();
        let customer = cat.node_type("Customer").unwrap().id;
        let mut writer = db.begin();
        writer.put(Cf::Pk, pk_key("broken", customer), vec![0; 7]);
        let corrupt = |txn: &Txn| {
            assert!(matches!(find_typed_entity_id(txn, "broken", customer),
                Err(GraphError::Store(StoreError::Corrupt(message))) if message == "node id value"));
        };
        corrupt(&writer);
        writer.commit().unwrap();
        corrupt(&db.begin());
    }

    #[test]
    fn node_state_guard_rejects_corrupt_or_misdirected_primary_keys() {
        let (_d, _r, db, cat) = setup();
        let customer = cat.node_type("Customer").unwrap();
        let mut writer = db.begin();
        let other_label =
            merge_node(&mut writer, &cat, "Company", "target", &BTreeMap::new()).unwrap();
        let other_id =
            merge_node(&mut writer, &cat, "Customer", "other", &BTreeMap::new()).unwrap();
        let expected = BTreeMap::from([("absent".into(), Value::Null)]);
        let primary = pk_key("target", customer.id);
        for invalid in [vec![0; 7], node_key(other_label), node_key(other_id)] {
            writer.put(Cf::Pk, primary.clone(), invalid);
            assert!(matches!(
                guard_node_state(&mut writer, customer, "target", &expected, |_| Ok::<
                    _,
                    GraphError,
                >(
                    ()
                )),
                Err(GraphError::Store(StoreError::Corrupt(_)))
            ));
        }
    }

    #[test]
    fn nodes_of_type_reads_own_writes_and_deletes_in_id_order() {
        let (_d, _r, db, cat) = setup();
        let customer = cat.node_type("Customer").unwrap().id;
        let company = cat.node_type("Company").unwrap().id;
        let mut seed = db.begin();
        let c1 = merge_node(&mut seed, &cat, "Customer", "c:1", &BTreeMap::new()).unwrap();
        let k1 = merge_node(&mut seed, &cat, "Company", "k:1", &BTreeMap::new()).unwrap();
        let c2 = merge_node(&mut seed, &cat, "Customer", "c:2", &BTreeMap::new()).unwrap();
        seed.commit().unwrap();

        let mut txn = db.begin();
        let k2 = merge_node(&mut txn, &cat, "Company", "k:2", &BTreeMap::new()).unwrap();
        let c3 = merge_node(&mut txn, &cat, "Customer", "c:3", &BTreeMap::new()).unwrap();
        detach_delete(&mut txn, c1).unwrap();
        assert_eq!(nodes_of_type(&txn, customer).unwrap(), vec![c2, c3]);
        assert_eq!(nodes_of_type(&txn, company).unwrap(), vec![k1, k2]);
        assert!(nodes_of_type(&txn, TypeId(100)).unwrap().is_empty());
    }

    #[test]
    fn nodes_of_type_includes_last_sequence_and_isolates_maximum_type() {
        let (_d, _r, db, _cat) = setup();
        let max_seq = (1u64 << 42) - 1;
        let last = NodeId::new(0, TypeId(TypeId::MAX), max_seq).unwrap();
        let first = NodeId::new(0, TypeId(TypeId::MAX), 0).unwrap();
        let previous_type = NodeId::new(0, TypeId(TypeId::MAX - 1), max_seq).unwrap();
        let next_partition = NodeId::new(1, TypeId(TypeId::MAX), 0).unwrap();
        let mut txn = db.begin();
        for id in [last, previous_type, next_partition, first] {
            txn.put(Cf::Node, node_key(id), Vec::new());
        }
        assert_eq!(
            nodes_of_type(&txn, TypeId(TypeId::MAX)).unwrap(),
            vec![first, last]
        );
        assert_eq!(
            nodes_of_type(&txn, TypeId(TypeId::MAX - 1)).unwrap(),
            vec![previous_type]
        );
        assert!(matches!(
            nodes_of_type(&txn, TypeId(TypeId::MAX + 1)),
            Err(GraphError::Id(IdError::TypeOutOfRange))
        ));
    }

    #[test]
    fn nodes_of_type_reports_malformed_node_keys() {
        let (_d, _r, db, _cat) = setup();
        let id = NodeId::new(0, TypeId(7), 1).unwrap();
        let mut malformed = node_key(id);
        malformed.push(0);
        let mut txn = db.begin();
        txn.put(Cf::Node, malformed, Vec::new());
        assert!(matches!(
            nodes_of_type(&txn, TypeId(7)),
            Err(GraphError::Store(StoreError::Corrupt(_)))
        ));
    }

    #[test]
    fn merge_edge_never_duplicates_and_mirrors() {
        let (_d, _r, db, cat) = setup();
        let mut t = db.begin();
        let c = merge_node(&mut t, &cat, "Customer", "c:1", &BTreeMap::new()).unwrap();
        let k = merge_node(&mut t, &cat, "Company", "k:1", &BTreeMap::new()).unwrap();
        merge_edge(
            &mut t,
            &cat,
            c,
            "WORKS_AT",
            k,
            &props(&[("role", Value::Str("cto".into()))]),
        )
        .unwrap();
        merge_edge(&mut t, &cat, c, "WORKS_AT", k, &BTreeMap::new()).unwrap();
        t.commit().unwrap();
        let r = db.begin();
        assert_eq!(out_edges(&r, c).unwrap().len(), 1);
        let back = in_edges(&r, k).unwrap();
        assert_eq!(back.len(), 1);
        assert_eq!(back[0].other, c);
    }

    fn indexed_keyed_fixture() -> (
        tempfile::TempDir,
        Resources,
        Database,
        Catalog,
        NodeId,
        NodeId,
    ) {
        let (dir, resources, mut db, mut cat) = setup();
        cat.edge_types
            .iter_mut()
            .find(|ty| ty.name == "WORKS_AT")
            .unwrap()
            .merge_key_fields = vec!["role".into(), "event".into()];
        let mut seed = db.begin();
        crate::catalog::store(&mut seed, &cat).unwrap();
        let source = merge_node(&mut seed, &cat, "Customer", "source", &BTreeMap::new()).unwrap();
        let target = merge_node(&mut seed, &cat, "Company", "target", &BTreeMap::new()).unwrap();
        seed.commit().unwrap();
        db.enable_relationship_index_format(&resources).unwrap();
        let mut ddl = db.begin();
        crate::catalog::create_relationship_index(
            &mut ddl,
            "WORKS_AT",
            "role",
            Some("role_index"),
            false,
        )
        .unwrap();
        ddl.commit().unwrap();
        db.build_pending_indexes().unwrap();
        let cat = db.catalog().unwrap().unwrap();
        (dir, resources, db, cat, source, target)
    }

    #[test]
    fn a_relationship_index_recreated_while_its_drop_is_running_ends_exact() {
        let (_dir, resources, mut db, cat) = setup();
        let role = |value: String| props(&[("role", Value::Str(value))]);
        let mut seed = db.begin();
        let company = merge_node(&mut seed, &cat, "Company", "k", &BTreeMap::new()).unwrap();
        let people: Vec<_> = (0..40)
            .map(|i| {
                merge_node(
                    &mut seed,
                    &cat,
                    "Customer",
                    &format!("c{i}"),
                    &BTreeMap::new(),
                )
                .unwrap()
            })
            .collect();
        let set = |txn: &mut Txn, cat: &Catalog, i: usize, value: String| {
            merge_edge(txn, cat, people[i], "WORKS_AT", company, &role(value)).unwrap();
        };
        for i in 0..40 {
            set(&mut seed, &cat, i, format!("old{i}"));
        }
        seed.commit().unwrap();
        db.enable_relationship_index_format(&resources).unwrap();
        let change = |create: bool| {
            let mut ddl = db.begin();
            if create {
                crate::catalog::create_relationship_index(&mut ddl, "WORKS_AT", "role", None, false)
            } else {
                let name = "index_rel_WORKS_AT_role";
                crate::catalog::drop_index(&mut ddl, crate::catalog::IndexTarget::Name(name), false)
            }
            .unwrap();
            ddl.commit().unwrap();
        };
        let write = |i: usize, value: String| {
            let mut txn = db.begin();
            set(&mut txn, &db.catalog().unwrap().unwrap(), i, value);
            txn.commit().unwrap();
        };
        let entries = || {
            let mut keys = Vec::new();
            let txn = db.begin();
            txn.visit_prefix::<StoreError>(Cf::RelationshipIdx, b"", |key, value| {
                keys.push((key.to_vec(), value.to_vec()));
                Ok(())
            })
            .unwrap();
            keys
        };
        change(true);
        db.build_pending_indexes().unwrap();
        change(false);
        // With no index declared, nobody maintains the entries still on disk.
        (0..5).for_each(|i| write(i, "undeclared".into()));
        db.index_step(7).unwrap();
        change(true);
        for i in 5..40 {
            write(i, format!("during{i}"));
            assert!(db.index_step(1).unwrap(), "the rebuild was still running");
        }
        db.build_pending_indexes().unwrap();
        let rebuilt = entries();
        assert_eq!(rebuilt.len(), 80);
        // The same index built with nothing left of an older one and no writer beside it.
        change(false);
        db.build_pending_indexes().unwrap();
        assert!(entries().is_empty());
        change(true);
        db.build_pending_indexes().unwrap();
        assert_eq!(rebuilt, entries());
    }

    #[test]
    fn keyed_index_and_fallback_writers_conflict_in_either_commit_order() {
        for indexed_first in [false, true] {
            let (_dir, _resources, db, cat, source, target) = indexed_keyed_fixture();
            let mut fallback_catalog = cat.clone();
            // The populating planner takes the legacy scan while maintaining entries.
            for index in &mut fallback_catalog
                .edge_types
                .iter_mut()
                .find(|ty| ty.name == "WORKS_AT")
                .unwrap()
                .property_indexes
            {
                index.state = RelationshipIndexState::Populating;
            }
            let properties = props(&[
                ("role", Value::Str("same".into())),
                ("event", Value::Str("first".into())),
            ]);
            let mut indexed = db.begin();
            let mut fallback = db.begin();
            assert!(
                merge_keyed_edge::<GraphError>(
                    &mut indexed,
                    &cat,
                    source,
                    "WORKS_AT",
                    target,
                    false,
                    &properties,
                    |_| Ok(())
                )
                .unwrap()
                .3
            );
            assert!(
                merge_keyed_edge::<GraphError>(
                    &mut fallback,
                    &fallback_catalog,
                    source,
                    "WORKS_AT",
                    target,
                    false,
                    &properties,
                    |_| Ok(())
                )
                .unwrap()
                .3
            );
            let (first, second) = if indexed_first {
                (indexed, fallback)
            } else {
                (fallback, indexed)
            };
            first.commit().unwrap();
            assert!(matches!(second.commit(), Err(TxnError::Conflict)));
            assert_eq!(out_edges(&db.begin(), source).unwrap().len(), 1);
            check_invariants(&db).unwrap();
        }
    }

    #[test]
    fn keyed_index_and_endpoint_detach_conflict_in_either_commit_order() {
        for detach_source in [false, true] {
            for indexed_first in [false, true] {
                let (_dir, _resources, db, cat, source, target) = indexed_keyed_fixture();
                let properties = props(&[
                    ("role", Value::Str("same".into())),
                    ("event", Value::Str("first".into())),
                ]);
                let mut indexed = db.begin();
                let mut detach = db.begin();
                merge_keyed_edge::<GraphError>(
                    &mut indexed,
                    &cat,
                    source,
                    "WORKS_AT",
                    target,
                    false,
                    &properties,
                    |_| Ok(()),
                )
                .unwrap();
                detach_delete(&mut detach, if detach_source { source } else { target }).unwrap();
                let (first, second) = if indexed_first {
                    (indexed, detach)
                } else {
                    (detach, indexed)
                };
                first.commit().unwrap();
                assert!(matches!(second.commit(), Err(TxnError::Conflict)));
                check_invariants(&db).unwrap();
            }
        }
    }

    #[test]
    fn keyed_index_replay_survives_store_reopen() {
        let (dir, resources, db, cat, source, target) = indexed_keyed_fixture();
        let properties = props(&[
            ("role", Value::Str("same".into())),
            ("event", Value::Str("first".into())),
        ]);
        let mut seed = db.begin();
        let id = merge_keyed_edge::<GraphError>(
            &mut seed,
            &cat,
            source,
            "WORKS_AT",
            target,
            false,
            &properties,
            |_| Ok(()),
        )
        .unwrap()
        .2;
        seed.commit().unwrap();
        drop(db);
        let reopened = Database::open(dir.path(), &resources).unwrap();
        let cat = reopened.catalog().unwrap().unwrap();
        let mut replay = reopened.begin();
        let (_, _, actual, created) = merge_keyed_edge::<GraphError>(
            &mut replay,
            &cat,
            source,
            "WORKS_AT",
            target,
            false,
            &properties,
            |_| Ok(()),
        )
        .unwrap();
        assert_eq!(actual, id);
        assert!(!created);
        replay.commit().unwrap();
        check_invariants(&reopened).unwrap();
    }

    #[test]
    fn keyed_index_conflicts_on_same_identity_but_allows_disjoint_values() {
        let (_dir, _resources, db, cat, source, target) = indexed_keyed_fixture();
        let properties = |role: &str| {
            props(&[
                ("role", Value::Str(role.into())),
                ("event", Value::Str("first".into())),
            ])
        };
        let mut first = db.begin();
        let mut second = db.begin();
        for tx in [&mut first, &mut second] {
            assert!(
                merge_keyed_edge::<GraphError>(
                    tx,
                    &cat,
                    source,
                    "WORKS_AT",
                    target,
                    false,
                    &properties("same"),
                    |_| Ok(())
                )
                .unwrap()
                .3
            );
        }
        first.commit().unwrap();
        assert!(matches!(second.commit(), Err(TxnError::Conflict)));

        let mut first = db.begin();
        let mut second = db.begin();
        merge_keyed_edge::<GraphError>(
            &mut first,
            &cat,
            source,
            "WORKS_AT",
            target,
            false,
            &properties("a"),
            |_| Ok(()),
        )
        .unwrap();
        merge_keyed_edge::<GraphError>(
            &mut second,
            &cat,
            source,
            "WORKS_AT",
            target,
            false,
            &properties("b"),
            |_| Ok(()),
        )
        .unwrap();
        first.commit().unwrap();
        second.commit().unwrap();
        assert_eq!(out_edges(&db.begin(), source).unwrap().len(), 3);
        check_invariants(&db).unwrap();
    }

    #[test]
    fn keyed_index_rechecks_truncated_values_and_tracks_deletion() {
        let (_dir, _resources, db, cat, source, target) = indexed_keyed_fixture();
        let stem = "\0".repeat(65 * 1024);
        let properties = |suffix: &str| {
            props(&[
                ("role", Value::Str(format!("{stem}{suffix}"))),
                ("event", Value::Str("first".into())),
            ])
        };
        let mut seed = db.begin();
        let first = merge_keyed_edge::<GraphError>(
            &mut seed,
            &cat,
            source,
            "WORKS_AT",
            target,
            false,
            &properties("a"),
            |_| Ok(()),
        )
        .unwrap()
        .2;
        let second = merge_keyed_edge::<GraphError>(
            &mut seed,
            &cat,
            source,
            "WORKS_AT",
            target,
            false,
            &properties("b"),
            |_| Ok(()),
        )
        .unwrap()
        .2;
        assert_ne!(first, second);
        seed.commit().unwrap();
        let mut replay = db.begin();
        assert_eq!(
            merge_keyed_edge::<GraphError>(
                &mut replay,
                &cat,
                source,
                "WORKS_AT",
                target,
                false,
                &properties("b"),
                |_| Ok(())
            )
            .unwrap()
            .2,
            second
        );
        let mut remove = db.begin();
        assert!(delete_edge(
            &mut remove,
            source,
            cat.edge_type("WORKS_AT").unwrap().id,
            target,
            second
        )
        .unwrap());
        remove.commit().unwrap();
        assert!(matches!(replay.commit(), Err(TxnError::Conflict)));
        let mut recreate = db.begin();
        let (_, _, replacement, created) = merge_keyed_edge::<GraphError>(
            &mut recreate,
            &cat,
            source,
            "WORKS_AT",
            target,
            false,
            &properties("b"),
            |_| Ok(()),
        )
        .unwrap();
        assert!(created);
        assert_ne!(replacement, second);
        recreate.commit().unwrap();
        check_invariants(&db).unwrap();
    }

    #[test]
    fn keyed_index_rejects_stale_ready_catalog_after_drop_and_recreate() {
        let (_dir, _resources, db, stale, source, target) = indexed_keyed_fixture();
        let properties = props(&[
            ("role", Value::Str("engineer".into())),
            ("event", Value::Str("first".into())),
        ]);
        let mut seed = db.begin();
        let id = merge_keyed_edge::<GraphError>(
            &mut seed,
            &stale,
            source,
            "WORKS_AT",
            target,
            false,
            &properties,
            |_| Ok(()),
        )
        .unwrap()
        .2;
        seed.commit().unwrap();
        let mut drop = db.begin();
        crate::catalog::drop_index(
            &mut drop,
            crate::catalog::IndexTarget::Name("role_index"),
            false,
        )
        .unwrap();
        drop.commit().unwrap();
        db.build_pending_indexes().unwrap();
        let mut recreate = db.begin();
        crate::catalog::create_relationship_index(
            &mut recreate,
            "WORKS_AT",
            "role",
            Some("role_index"),
            false,
        )
        .unwrap();
        recreate.commit().unwrap();
        let mut old = db.begin();
        assert!(merge_keyed_edge::<GraphError>(
            &mut old,
            &stale,
            source,
            "WORKS_AT",
            target,
            false,
            &properties,
            |_| Ok(())
        )
        .unwrap_err()
        .to_string()
        .contains("reload catalog"));
        let current = db.catalog().unwrap().unwrap();
        let mut fallback = db.begin();
        let (_, _, replay, created) = merge_keyed_edge::<GraphError>(
            &mut fallback,
            &current,
            source,
            "WORKS_AT",
            target,
            false,
            &properties,
            |_| Ok(()),
        )
        .unwrap();
        assert_eq!(replay, id);
        assert!(!created);
        fallback.commit().unwrap();
        db.build_pending_indexes().unwrap();
        check_invariants(&db).unwrap();
    }

    #[test]
    fn ready_relationship_index_bounds_keyed_merge_candidates_and_preserves_replay() {
        let (_d, resources, mut db, mut cat) = setup();
        cat.edge_types
            .iter_mut()
            .find(|ty| ty.name == "WORKS_AT")
            .unwrap()
            .merge_key_fields = vec!["role".into(), "event".into()];
        let mut seed = db.begin();
        crate::catalog::store(&mut seed, &cat).unwrap();
        let source = merge_node(&mut seed, &cat, "Customer", "source", &BTreeMap::new()).unwrap();
        let target = merge_node(&mut seed, &cat, "Company", "target", &BTreeMap::new()).unwrap();
        for number in 0..100 {
            merge_keyed_edge::<GraphError>(
                &mut seed,
                &cat,
                source,
                "WORKS_AT",
                target,
                false,
                &props(&[
                    ("role", Value::Str(format!("role-{number}"))),
                    ("event", Value::Str("first".into())),
                ]),
                |_| Ok(()),
            )
            .unwrap();
        }
        seed.commit().unwrap();
        db.enable_relationship_index_format(&resources).unwrap();
        let mut ddl = db.begin();
        crate::catalog::create_relationship_index(
            &mut ddl,
            "WORKS_AT",
            "role",
            Some("role_index"),
            false,
        )
        .unwrap();
        ddl.commit().unwrap();
        db.build_pending_indexes().unwrap();
        let cat = db.catalog().unwrap().unwrap();

        let mut tx = db.begin();
        let mut visits = 0;
        let wanted = props(&[
            ("role", Value::Str("role-50".into())),
            ("event", Value::Str("second".into())),
        ]);
        let (_, _, second, created) = merge_keyed_edge::<GraphError>(
            &mut tx,
            &cat,
            source,
            "WORKS_AT",
            target,
            false,
            &wanted,
            |_| {
                visits += 1;
                Ok(())
            },
        )
        .unwrap();
        assert!(created);
        assert!(
            visits < 10,
            "unrelated key candidates were scanned: {visits}"
        );
        let (actual_source, actual_target, replay, created) = merge_keyed_edge::<GraphError>(
            &mut tx,
            &cat,
            target,
            "WORKS_AT",
            source,
            true,
            &wanted,
            |_| Ok(()),
        )
        .unwrap();
        assert_eq!(
            (actual_source, actual_target, replay),
            (source, target, second)
        );
        assert!(!created);
        tx.commit().unwrap();
        check_invariants(&db).unwrap();
    }

    #[test]
    fn keyed_relationship_scan_does_not_decode_unrelated_payloads() {
        let (_d, _r, db, mut cat) = setup();
        cat.edge_types
            .iter_mut()
            .find(|ty| ty.name == "WORKS_AT")
            .unwrap()
            .merge_key_fields = vec!["role".into()];
        let mut tx = db.begin();
        let source = merge_node(&mut tx, &cat, "Customer", "source", &BTreeMap::new()).unwrap();
        let target = merge_node(&mut tx, &cat, "Company", "target", &BTreeMap::new()).unwrap();
        let large = props(&[
            ("role", Value::Str("engineer".into())),
            ("payload", Value::Str("x".repeat(2 << 20))),
        ]);
        let (_, _, first, _) = merge_keyed_edge::<GraphError>(
            &mut tx,
            &cat,
            source,
            "WORKS_AT",
            target,
            false,
            &large,
            |_| Ok(()),
        )
        .unwrap();
        tx.commit().unwrap();

        let mut tx = db.begin();
        let mut largest_admission = 0;
        let (_, _, second, created) = merge_keyed_edge::<GraphError>(
            &mut tx,
            &cat,
            source,
            "WORKS_AT",
            target,
            false,
            &props(&[("role", Value::Str("reviewer".into()))]),
            |bytes| {
                largest_admission = largest_admission.max(bytes);
                if bytes > 4096 {
                    return Err(GraphError::Catalog("test decode budget exceeded".into()));
                }
                Ok(())
            },
        )
        .unwrap();
        assert!(created);
        assert_ne!(first, second);
        assert!(largest_admission > 0);
        assert!(largest_admission < 4096);
        tx.commit().unwrap();
        check_invariants(&db).unwrap();

        // Updating the matching large row still admits its complete mutation decode.
        let mut tx = db.begin();
        let error = merge_keyed_edge::<GraphError>(
            &mut tx,
            &cat,
            source,
            "WORKS_AT",
            target,
            false,
            &props(&[("role", Value::Str("engineer".into()))]),
            |bytes| {
                if bytes > 4096 {
                    Err(GraphError::Catalog("test decode budget exceeded".into()))
                } else {
                    Ok(())
                }
            },
        )
        .unwrap_err();
        assert!(error.to_string().contains("test decode budget exceeded"));
    }

    #[test]
    fn keyed_relationship_helpers_preserve_identity_and_block_legacy_bypass() {
        let (_d, _r, db, mut cat) = setup();
        cat.edge_types
            .iter_mut()
            .find(|ty| ty.name == "WORKS_AT")
            .unwrap()
            .merge_key_fields = vec!["role".into()];
        let mut tx = db.begin();
        let source = merge_node(&mut tx, &cat, "Customer", "source", &BTreeMap::new()).unwrap();
        let target = merge_node(&mut tx, &cat, "Company", "target", &BTreeMap::new()).unwrap();
        let first = props(&[("role", Value::Str("engineer".into()))]);
        assert!(merge_edge(&mut tx, &cat, source, "WORKS_AT", target, &first).is_err());
        let (_, _, id, created) = merge_keyed_edge::<GraphError>(
            &mut tx,
            &cat,
            source,
            "WORKS_AT",
            target,
            false,
            &first,
            |_| Ok(()),
        )
        .unwrap();
        assert!(created);
        assert_ne!(id, EdgeId::MERGED);
        let (_, _, replay, created) = merge_keyed_edge::<GraphError>(
            &mut tx,
            &cat,
            source,
            "WORKS_AT",
            target,
            false,
            &first,
            |_| Ok(()),
        )
        .unwrap();
        assert_eq!(id, replay);
        assert!(!created);
        assert!(update_edge_with_id(
            &mut tx,
            &cat,
            source,
            "WORKS_AT",
            target,
            id,
            &props(&[("role", Value::Null)])
        )
        .is_err());
        assert!(update_edge_with_id(
            &mut tx,
            &cat,
            source,
            "WORKS_AT",
            target,
            EdgeId(u64::MAX),
            &first
        )
        .is_err());
        let second = props(&[("role", Value::Str("reviewer".into()))]);
        let (_, _, other, _) = merge_keyed_edge::<GraphError>(
            &mut tx,
            &cat,
            source,
            "WORKS_AT",
            target,
            false,
            &second,
            |_| Ok(()),
        )
        .unwrap();
        assert_ne!(id, other);
        tx.commit().unwrap();
        let mut tx = db.begin();
        assert_eq!(out_edges(&tx, source).unwrap().len(), 2);
        assert_eq!(in_edges(&tx, target).unwrap().len(), 2);
        detach_delete(&mut tx, source).unwrap();
        tx.commit().unwrap();
        assert!(in_edges(&db.begin(), target).unwrap().is_empty());
        check_invariants(&db).unwrap();
    }

    #[test]
    fn a_wrong_signature_is_refused() {
        let (_d, _r, db, cat) = setup();
        let mut t = db.begin();
        let c = merge_node(&mut t, &cat, "Customer", "c:1", &BTreeMap::new()).unwrap();
        let k = merge_node(&mut t, &cat, "Company", "k:1", &BTreeMap::new()).unwrap();
        assert!(matches!(
            merge_edge(&mut t, &cat, k, "WORKS_AT", c, &BTreeMap::new()),
            Err(GraphError::BadSignature(_))
        ));
    }

    #[test]
    fn detach_delete_removes_node_key_and_both_mirrors() {
        let (_d, _r, db, cat) = setup();
        let mut t = db.begin();
        let c = merge_node(&mut t, &cat, "Customer", "c:1", &BTreeMap::new()).unwrap();
        let k = merge_node(&mut t, &cat, "Company", "k:1", &BTreeMap::new()).unwrap();
        merge_edge(&mut t, &cat, c, "WORKS_AT", k, &BTreeMap::new()).unwrap();
        t.commit().unwrap();
        let mut t = db.begin();
        detach_delete(&mut t, c).unwrap();
        t.commit().unwrap();
        let r = db.begin();
        assert!(get_node(&r, c).unwrap().is_none());
        assert!(find_by_entity_id(&r, "c:1", None).unwrap().is_empty());
        assert!(in_edges(&r, k).unwrap().is_empty());
        check_invariants(&db).unwrap();
    }

    #[test]
    fn controlled_detach_refuses_before_staging_removals() {
        let (_d, _r, db, cat) = setup();
        let mut seed = db.begin();
        let hub = merge_node(&mut seed, &cat, "Customer", "hub", &BTreeMap::new()).unwrap();
        let neighbor =
            merge_node(&mut seed, &cat, "Company", "neighbor", &BTreeMap::new()).unwrap();
        merge_edge(&mut seed, &cat, hub, "WORKS_AT", neighbor, &BTreeMap::new()).unwrap();
        seed.commit().unwrap();
        let mut txn = db.begin();
        let refused = detach_delete_with_control(&mut txn, &cat, hub, |bytes| {
            if bytes > 0 {
                Err(GraphError::Catalog("synthetic guard refusal".into()))
            } else {
                Ok(())
            }
        });
        assert!(
            matches!(refused, Err(GraphError::Catalog(ref s)) if s == "synthetic guard refusal")
        );
        assert!(get_node(&txn, hub).unwrap().is_some());
        assert_eq!(out_edges(&txn, hub).unwrap().len(), 1);
        assert_eq!(in_edges(&txn, neighbor).unwrap().len(), 1);
        txn.commit().unwrap();
        check_invariants(&db).unwrap();
    }

    #[test]
    fn controlled_detach_can_refuse_while_collecting_edges_without_removing_any() {
        let (_d, _r, db, cat) = setup();
        let mut seed = db.begin();
        let hub = merge_node(&mut seed, &cat, "Customer", "hub", &BTreeMap::new()).unwrap();
        let neighbor =
            merge_node(&mut seed, &cat, "Company", "neighbor", &BTreeMap::new()).unwrap();
        let edge_type = cat.edge_type("WORKS_AT").unwrap().id;
        for i in 0..256 {
            seed.put(
                Cf::Out,
                edge_key(hub, edge_type, neighbor, EdgeId(i)),
                Vec::new(),
            );
            seed.put(
                Cf::In,
                edge_key(neighbor, edge_type, hub, EdgeId(i)),
                Vec::new(),
            );
        }
        seed.commit().unwrap();
        let mut txn = db.begin();
        let mut used = 0usize;
        assert!(detach_delete_with_control(&mut txn, &cat, hub, |bytes| {
            used = used.saturating_add(bytes);
            if used > 16 * 1024 {
                Err(GraphError::Catalog("synthetic guard refusal".into()))
            } else {
                Ok(())
            }
        })
        .is_err());
        assert!(get_node(&txn, hub).unwrap().is_some());
        assert_eq!(out_edges(&txn, hub).unwrap().len(), 256);
        assert_eq!(in_edges(&txn, neighbor).unwrap().len(), 256);
        txn.commit().unwrap();
        check_invariants(&db).unwrap();
    }

    #[test]
    fn controlled_detach_keeps_endpoint_and_phantom_conflicts_in_both_commit_orders() {
        for merge_first in [false, true] {
            for source in [false, true] {
                let (_d, _r, db, cat) = setup();
                let (a, b) = seed_customer_and_company(&db, &cat);
                let mut merge = db.begin();
                let mut delete = db.begin();
                merge_edge(&mut merge, &cat, a, "WORKS_AT", b, &BTreeMap::new()).unwrap();
                detach_delete_with_control(&mut delete, &cat, if source { a } else { b }, |_| {
                    Ok::<_, GraphError>(())
                })
                .unwrap();
                if merge_first {
                    merge.commit().unwrap();
                    assert!(matches!(delete.commit(), Err(TxnError::Conflict)));
                } else {
                    delete.commit().unwrap();
                    assert!(matches!(merge.commit(), Err(TxnError::Conflict)));
                }
                check_invariants(&db).unwrap();
            }
        }
    }

    #[test]
    fn high_degree_detach_streams_snapshot_and_transaction_overlay_edges() {
        let (_d, _r, db, cat) = setup();
        let mut seed = db.begin();
        let hub = merge_node(&mut seed, &cat, "Customer", "hub", &BTreeMap::new()).unwrap();
        let neighbor =
            merge_node(&mut seed, &cat, "Company", "neighbor", &BTreeMap::new()).unwrap();
        seed.commit().unwrap();

        let edge_type = EdgeTypeId(1);
        let mut seed = db.begin();
        for id in 0..2_048 {
            let id = EdgeId(id);
            seed.put(Cf::Out, edge_key(hub, edge_type, neighbor, id), Vec::new());
            seed.put(Cf::In, edge_key(neighbor, edge_type, hub, id), Vec::new());
        }
        // A self-loop appears in both prefix scans and must be removed once.
        seed.put(
            Cf::Out,
            edge_key(hub, edge_type, hub, EdgeId(2_048)),
            Vec::new(),
        );
        seed.put(
            Cf::In,
            edge_key(hub, edge_type, hub, EdgeId(2_048)),
            Vec::new(),
        );
        seed.commit().unwrap();

        let mut delete = db.begin();
        // A staged tombstone must stay hidden, while a staged insertion must
        // be included in the dependency-tracked streaming scan.
        delete.delete(Cf::Out, edge_key(hub, edge_type, neighbor, EdgeId(0)));
        delete.delete(Cf::In, edge_key(neighbor, edge_type, hub, EdgeId(0)));
        delete.put(
            Cf::Out,
            edge_key(hub, edge_type, neighbor, EdgeId(2_049)),
            Vec::new(),
        );
        delete.put(
            Cf::In,
            edge_key(neighbor, edge_type, hub, EdgeId(2_049)),
            Vec::new(),
        );
        detach_delete_with_control(&mut delete, &cat, hub, |_| Ok::<_, GraphError>(())).unwrap();
        delete.commit().unwrap();

        assert!(get_node(&db.begin(), hub).unwrap().is_none());
        assert!(in_edges(&db.begin(), neighbor).unwrap().is_empty());
        check_invariants(&db).unwrap();
    }

    #[test]
    fn acl_properties_are_refused_for_now() {
        let (_d, _r, db, cat) = setup();
        let mut t = db.begin();
        let r = merge_node(
            &mut t,
            &cat,
            "Customer",
            "c:1",
            &props(&[("acl_allow", Value::Null)]),
        );
        assert!(matches!(r, Err(GraphError::ReservedProperty(_))));
    }

    #[test]
    fn the_catalog_persists() {
        let (dir, res, db, _cat) = setup();
        let mapping: GraphMapping =
            serde_json::from_str(include_str!("../../core/tests/fixtures/graph_mapping.json"))
                .unwrap();
        assert_eq!(db.apply_ontology(&mapping).unwrap().version, 2);
        drop(db);
        let db = Database::open(dir.path(), &res).unwrap();
        assert_eq!(db.catalog().unwrap().unwrap().version, 2);
    }

    // --- Added beyond the brief: the task's carried-over rule requires every
    // public function and every GraphError variant to be exercised by a
    // test. The brief's seven tests above never reach UnknownLabel,
    // UnknownEdgeType, GraphError::Store, or GraphError::Txn, and only reach
    // NodeNotFound implicitly (not at all, in fact - see below). They also
    // never prove that corrupt stored bytes become an error instead of a
    // panic, which the task states as a hard requirement.

    #[test]
    fn merge_node_with_unknown_label_is_an_error() {
        let (_d, _r, db, cat) = setup();
        let mut t = db.begin();
        match merge_node(&mut t, &cat, "Nope", "x:1", &BTreeMap::new()) {
            Err(GraphError::UnknownLabel(l)) => assert_eq!(l, "Nope"),
            other => panic!("expected UnknownLabel, got {other:?}"),
        }
    }

    #[test]
    fn merge_edge_with_unknown_edge_type_is_an_error() {
        let (_d, _r, db, cat) = setup();
        let (c, k) = seed_customer_and_company(&db, &cat);
        let mut t = db.begin();
        match merge_edge(&mut t, &cat, c, "NOPE", k, &BTreeMap::new()) {
            Err(GraphError::UnknownEdgeType(n)) => assert_eq!(n, "NOPE"),
            other => panic!("expected UnknownEdgeType, got {other:?}"),
        }
    }

    #[test]
    fn merge_edge_to_a_nonexistent_node_is_not_found() {
        let (_d, _r, db, cat) = setup();
        let mut t = db.begin();
        let c = merge_node(&mut t, &cat, "Customer", "c:1", &BTreeMap::new()).unwrap();
        let company_ty = cat.node_type("Company").unwrap().id;
        let ghost = NodeId::new(0, company_ty, 999_999).unwrap();
        match merge_edge(&mut t, &cat, c, "WORKS_AT", ghost, &BTreeMap::new()) {
            Err(GraphError::NodeNotFound(id)) => assert_eq!(id, ghost),
            other => panic!("expected NodeNotFound, got {other:?}"),
        }
    }

    #[test]
    fn merge_edge_refuses_a_corrupt_endpoint_without_staging_the_edge() {
        let (_d, _r, db, cat) = setup();
        let (source, target) = seed_customer_and_company(&db, &cat);
        let mut tx = db.begin();
        let ty = cat.edge_type("WORKS_AT").unwrap().id;
        // Valid empty entity-id header, followed by a truncated property row.
        tx.put(Cf::Node, node_key(target), vec![0, 0, 0, 0, 0]);
        assert!(matches!(
            merge_edge(&mut tx, &cat, source, "WORKS_AT", target, &BTreeMap::new()),
            Err(GraphError::Store(StoreError::Codec(
                brainwire_core::codec::CodecError::Truncated
            )))
        ));
        assert!(!edge_exists(&tx, (source, ty, target, EdgeId::MERGED)).unwrap());
    }

    #[test]
    fn detach_delete_of_a_nonexistent_node_is_not_found() {
        let (_d, _r, db, cat) = setup();
        let mut t = db.begin();
        let company_ty = cat.node_type("Company").unwrap().id;
        let ghost = NodeId::new(0, company_ty, 999_999).unwrap();
        match detach_delete(&mut t, ghost) {
            Err(GraphError::NodeNotFound(id)) => assert_eq!(id, ghost),
            other => panic!("expected NodeNotFound, got {other:?}"),
        }
    }

    #[test]
    fn merge_node_reports_not_found_when_pk_points_to_a_missing_node() {
        let (_d, _r, db, cat) = setup();
        let customer = cat.node_type("Customer").unwrap();
        let ghost = NodeId::new(0, customer.id, 4_242).unwrap();
        let mut t = db.begin();
        // Corrupt the pk index directly, in the transaction's own overlay: it
        // points at a node id that was never written to `node`. merge_node
        // must surface this as NodeNotFound when it follows the pk, not
        // panic on the missing node.
        t.put(
            Cf::Pk,
            pk_key("ghost:1", customer.id),
            ghost.0.to_be_bytes().to_vec(),
        );
        match merge_node(&mut t, &cat, "Customer", "ghost:1", &BTreeMap::new()) {
            Err(GraphError::NodeNotFound(id)) => assert_eq!(id, ghost),
            other => panic!("expected NodeNotFound, got {other:?}"),
        }
    }

    #[test]
    fn get_node_on_corrupt_bytes_is_a_store_error_not_a_panic() {
        let (_d, _r, db, _cat) = setup();
        let ghost = NodeId::new(0, TypeId(1), 7).unwrap();
        let mut t = db.begin();
        // Fewer than 4 bytes: decode_node cannot even read the entity_id
        // length prefix.
        t.put(Cf::Node, node_key(ghost), vec![0u8, 1, 2]);
        t.commit().unwrap();
        let r = db.begin();
        match get_node(&r, ghost) {
            Err(GraphError::Store(StoreError::Corrupt(_))) => {}
            Ok(_) => panic!("expected a decode error for corrupt node bytes, got Ok"),
            Err(other) => panic!("expected Store(Corrupt), got {other:?}"),
        }
    }

    #[test]
    fn apply_ontology_txn_error_surfaces_as_graph_error() {
        let dir = tempfile::tempdir().unwrap();
        let res = Resources::new(StoreConfig::for_tests());
        // Create every column family, then close the read-write handle so a
        // second, read-only handle can attach to the same path (mirrors
        // txn.rs's a_failed_write_is_a_store_error_not_a_panic and alloc.rs's
        // reserve_propagates_a_store_error_instead_of_panicking).
        drop(Database::open(dir.path(), &res).unwrap());

        let opts = Database::read_only_options();
        let cfs = crate::db::COLUMN_FAMILIES
            .iter()
            .map(|name| rocksdb::ColumnFamilyDescriptor::new(*name, rocksdb::Options::default()));
        let ro = rocksdb::DB::open_cf_descriptors_read_only(&opts, dir.path(), cfs, false).unwrap();
        let db = Database::for_test(ro, 1_000_000);

        let mapping: GraphMapping =
            serde_json::from_str(include_str!("../../core/tests/fixtures/graph_mapping.json"))
                .unwrap();
        match db.apply_ontology(&mapping) {
            Err(GraphError::Txn(TxnError::Store(_))) => {}
            other => panic!("expected Txn(Store), got {other:?}"),
        }
    }

    // --- Two rules carried from the Task 7/8 reviews into this task's
    // dispatch (spec 1.4, first committer wins). Rule 1: merge_edge must
    // depend on both endpoints' node keys via get_for_update, so a
    // concurrent detach_delete of an endpoint makes one of the two commits
    // conflict instead of leaving a dangling edge (Rule 2 - no write outside
    // a Txn - is a structural property checked by inspection: every write in
    // this file goes through Txn::put/Txn::delete followed by Txn::commit,
    // never through Database's private `db` field).

    #[test]
    fn merge_edge_conflicts_when_a_concurrent_detach_delete_of_the_destination_commits_first() {
        let (_d, _r, db, cat) = setup();
        let (c, k) = seed_customer_and_company(&db, &cat);

        let mut merge_txn = db.begin();
        let mut delete_txn = db.begin();
        merge_edge(&mut merge_txn, &cat, c, "WORKS_AT", k, &BTreeMap::new()).unwrap();
        detach_delete(&mut delete_txn, k).unwrap();
        delete_txn.commit().unwrap();
        assert!(matches!(merge_txn.commit(), Err(TxnError::Conflict)));
    }

    #[test]
    fn merge_edge_conflicts_when_a_concurrent_detach_delete_of_the_source_commits_first() {
        let (_d, _r, db, cat) = setup();
        let (c, k) = seed_customer_and_company(&db, &cat);

        let mut merge_txn = db.begin();
        let mut delete_txn = db.begin();
        merge_edge(&mut merge_txn, &cat, c, "WORKS_AT", k, &BTreeMap::new()).unwrap();
        detach_delete(&mut delete_txn, c).unwrap();
        delete_txn.commit().unwrap();
        assert!(matches!(merge_txn.commit(), Err(TxnError::Conflict)));
    }

    // Fix round 1 (reviewer Critical, on top of this file's original rule 1):
    // the *opposite* commit order from the four tests above — merge_edge
    // reaches commit() FIRST, and a concurrent detach_delete of an endpoint,
    // whose own snapshot predates the merge and so never saw the new edge,
    // commits second. Before `edges_for_update` tracked its prefix,
    // this order left the new edge dangling and check_invariants silent
    // about it (see git history of this file, and task-9-report.md's "Fix
    // round 1" section, for the previous version of this test that pinned
    // that bug as the then-current, true behavior). Now the delete's own
    // range dependency on the node's (Out, In) prefixes catches the write
    // merge_edge lands under them, so it is *delete_txn* — the second
    // committer — that conflicts; k and the edge it never got to touch both
    // survive.

    #[test]
    fn merge_edge_first_then_a_concurrent_detach_delete_of_the_destination_conflicts() {
        let (_d, _r, db, cat) = setup();
        let (c, k) = seed_customer_and_company(&db, &cat);

        let mut merge_txn = db.begin();
        let mut delete_txn = db.begin();
        merge_edge(&mut merge_txn, &cat, c, "WORKS_AT", k, &BTreeMap::new()).unwrap();
        // delete_txn's snapshot predates merge_txn's commit, so its own scan
        // for k's edges (inside detach_delete) finds none yet - and must
        // depend on the range anyway.
        detach_delete(&mut delete_txn, k).unwrap();
        merge_txn.commit().unwrap();
        assert!(matches!(delete_txn.commit(), Err(TxnError::Conflict)));

        let r = db.begin();
        assert!(
            get_node(&r, k).unwrap().is_some(),
            "k must survive: its delete never committed"
        );
        assert_eq!(
            out_edges(&r, c).unwrap().len(),
            1,
            "the edge must survive too"
        );
        check_invariants(&db).unwrap();
    }

    #[test]
    fn merge_edge_first_then_a_concurrent_detach_delete_of_the_source_conflicts() {
        let (_d, _r, db, cat) = setup();
        let (c, k) = seed_customer_and_company(&db, &cat);

        let mut merge_txn = db.begin();
        let mut delete_txn = db.begin();
        merge_edge(&mut merge_txn, &cat, c, "WORKS_AT", k, &BTreeMap::new()).unwrap();
        detach_delete(&mut delete_txn, c).unwrap();
        merge_txn.commit().unwrap();
        assert!(matches!(delete_txn.commit(), Err(TxnError::Conflict)));

        let r = db.begin();
        assert!(get_node(&r, c).unwrap().is_some());
        assert_eq!(in_edges(&r, k).unwrap().len(), 1);
        check_invariants(&db).unwrap();
    }

    // Sanity checks alongside the fix: the new range dependency must not
    // over-constrain ordinary concurrent activity that never touches it.

    #[test]
    fn two_merge_edges_into_the_same_hub_from_different_sources_both_commit() {
        let (_d, _r, db, cat) = setup();
        let mut t = db.begin();
        let c1 = merge_node(&mut t, &cat, "Customer", "c:1", &BTreeMap::new()).unwrap();
        let c2 = merge_node(&mut t, &cat, "Customer", "c:2", &BTreeMap::new()).unwrap();
        let k = merge_node(&mut t, &cat, "Company", "k:1", &BTreeMap::new()).unwrap();
        t.commit().unwrap();

        let mut t1 = db.begin();
        let mut t2 = db.begin();
        merge_edge(&mut t1, &cat, c1, "WORKS_AT", k, &BTreeMap::new()).unwrap();
        merge_edge(&mut t2, &cat, c2, "WORKS_AT", k, &BTreeMap::new()).unwrap();
        t1.commit().unwrap();
        t2.commit().unwrap();

        let r = db.begin();
        assert_eq!(in_edges(&r, k).unwrap().len(), 2);
        check_invariants(&db).unwrap();
    }

    #[test]
    fn detach_delete_of_an_unrelated_node_does_not_conflict_with_a_concurrent_merge_edge() {
        let (_d, _r, db, cat) = setup();
        let mut t = db.begin();
        let c = merge_node(&mut t, &cat, "Customer", "c:1", &BTreeMap::new()).unwrap();
        let k = merge_node(&mut t, &cat, "Company", "k:1", &BTreeMap::new()).unwrap();
        let unrelated = merge_node(&mut t, &cat, "Company", "k:2", &BTreeMap::new()).unwrap();
        t.commit().unwrap();

        let mut merge_txn = db.begin();
        let mut delete_txn = db.begin();
        merge_edge(&mut merge_txn, &cat, c, "WORKS_AT", k, &BTreeMap::new()).unwrap();
        detach_delete(&mut delete_txn, unrelated).unwrap();
        merge_txn.commit().unwrap();
        delete_txn.commit().unwrap();
        check_invariants(&db).unwrap();
    }

    // Fix round 1 (reviewer Important 2a): no existing test ever executes
    // detach_delete's *incoming*-edge loop with a real edge present (the
    // brief's own happy-path test deletes the edge's source, which only
    // exercises the outgoing loop) - emptying that loop's body kept every
    // graph test green. Deleting the destination instead exercises it, and
    // proves the mirrored `out` entry the loop is responsible for
    // (`c`'s edge to `k`) is actually removed too.
    #[test]
    fn detach_delete_of_the_destination_also_removes_the_mirrored_out_edge() {
        let (_d, _r, db, cat) = setup();
        let mut t = db.begin();
        let c = merge_node(&mut t, &cat, "Customer", "c:1", &BTreeMap::new()).unwrap();
        let k = merge_node(&mut t, &cat, "Company", "k:1", &BTreeMap::new()).unwrap();
        merge_edge(&mut t, &cat, c, "WORKS_AT", k, &BTreeMap::new()).unwrap();
        t.commit().unwrap();

        let mut t = db.begin();
        detach_delete(&mut t, k).unwrap();
        t.commit().unwrap();

        let r = db.begin();
        assert!(get_node(&r, k).unwrap().is_none());
        assert!(out_edges(&r, c).unwrap().is_empty());
        check_invariants(&db).unwrap();
    }

    // Fix round 1 (reviewer Important 1): a property that starts out unknown
    // to the catalog lands in `row.extra`; once a later `apply_ontology`
    // promotes its name to a real column, a subsequent SET (including SET
    // NULL) must stop leaving the old value behind under its old, now-stale
    // home. Before the fix, step 2 below left "Al" sitting in `extra` forever.
    fn mapping_with_customer_properties(properties: &[&str]) -> GraphMapping {
        GraphMapping {
            version: "1".into(),
            nodes: vec![NodeSpec {
                synonyms: None,
                property_descriptions: BTreeMap::new(),
                description: None,
                label: "Customer".into(),
                properties: properties.iter().map(|s| s.to_string()).collect(),
                property_types: BTreeMap::new(),
                er_fields: vec![],
                indexed_fields: vec![],
                identifier_columns: BTreeMap::new(),
                display_color: None,
                fulltext_fields: vec![],
            }],
            edges: vec![],
            timeline: vec![],
        }
    }

    #[test]
    fn promoting_a_property_to_a_column_clears_the_stale_extra_value() {
        let dir = tempfile::tempdir().unwrap();
        let res = Resources::new(StoreConfig::for_tests());
        let db = Database::open(dir.path(), &res).unwrap();

        // v1: "nickname" is not a column, so it lands in extra.
        let v1 = db
            .apply_ontology(&mapping_with_customer_properties(&["name"]))
            .unwrap();
        let mut t = db.begin();
        let id = merge_node(
            &mut t,
            &v1,
            "Customer",
            "c:1",
            &props(&[("nickname", Value::Str("Al".into()))]),
        )
        .unwrap();
        t.commit().unwrap();
        let node = get_node(&db.begin(), id).unwrap().unwrap();
        assert_eq!(
            node.row.extra.get("nickname"),
            Some(&Value::Str("Al".into()))
        );

        // v2: "nickname" is promoted to a real column.
        let v2 = db
            .apply_ontology(&mapping_with_customer_properties(&["name", "nickname"]))
            .unwrap();
        let nickname_col = v2
            .node_type("Customer")
            .unwrap()
            .column("nickname")
            .unwrap();

        // SET NULL through the now-promoted name must clear the stale extra
        // value, not just no-op on a column that was never set.
        let mut t = db.begin();
        merge_node(
            &mut t,
            &v2,
            "Customer",
            "c:1",
            &props(&[("nickname", Value::Null)]),
        )
        .unwrap();
        t.commit().unwrap();
        let node = get_node(&db.begin(), id).unwrap().unwrap();
        assert!(!node.row.columns.contains_key(&nickname_col));
        assert!(
            !node.row.extra.contains_key("nickname"),
            "stale extra value must be cleared once its name is promoted to a column"
        );

        // A real SET afterward must not leave both a column value and a
        // stale extra value for the same logical property.
        let mut t = db.begin();
        merge_node(
            &mut t,
            &v2,
            "Customer",
            "c:1",
            &props(&[("nickname", Value::Str("Bob".into()))]),
        )
        .unwrap();
        t.commit().unwrap();
        let node = get_node(&db.begin(), id).unwrap().unwrap();
        assert_eq!(
            node.row.columns.get(&nickname_col),
            Some(&Value::Str("Bob".into()))
        );
        assert!(!node.row.extra.contains_key("nickname"));
    }

    #[test]
    fn non_null_set_after_promotion_removes_the_old_extra_value_directly() {
        let dir = tempfile::tempdir().unwrap();
        let res = Resources::new(StoreConfig::for_tests());
        let db = Database::open(dir.path(), &res).unwrap();
        let v1 = db
            .apply_ontology(&mapping_with_customer_properties(&["name"]))
            .unwrap();
        let mut seed = db.begin();
        let id = merge_node(
            &mut seed,
            &v1,
            "Customer",
            "c:1",
            &props(&[("nickname", Value::Str("Al".into()))]),
        )
        .unwrap();
        seed.commit().unwrap();
        let v2 = db
            .apply_ontology(&mapping_with_customer_properties(&["name", "nickname"]))
            .unwrap();
        let nickname_col = v2
            .node_type("Customer")
            .unwrap()
            .column("nickname")
            .unwrap();

        let mut update = db.begin();
        merge_node(
            &mut update,
            &v2,
            "Customer",
            "c:1",
            &props(&[("nickname", Value::Str("Bob".into()))]),
        )
        .unwrap();
        update.commit().unwrap();

        let node = get_node(&db.begin(), id).unwrap().unwrap();
        assert_eq!(
            node.row.columns.get(&nickname_col),
            Some(&Value::Str("Bob".into()))
        );
        assert!(!node.row.extra.contains_key("nickname"));
    }

    // Fix round 1 (reviewer Important 2b): check_invariants had no test for
    // any of its own negative paths - a body of `Ok(())` would have passed
    // every other test in this file. One test per invariant it checks,
    // written by corrupting state directly through a Txn with raw keys
    // (never through the public graph API, which cannot produce these
    // states on its own).

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn typed_invariant_check_rejects_nodes_without_a_catalog_type() {
        let root = tempfile::tempdir().unwrap();
        let resources = Resources::new(StoreConfig::for_tests());
        let mapping: GraphMapping = serde_json::from_str(
            r#"{"version":"1","nodes":[{"label":"Page","properties":["title"],"property_types":{"title":"string"}}]}"#,
        ).unwrap();
        let path = root.path().join("typed");
        Database::create_typed(&path, &resources, &mapping).unwrap();
        let db = Database::open(&path, &resources).unwrap();
        let mut tx = db.begin();
        let id = tx.next_node_id(TypeId(2)).unwrap();
        tx.put(
            Cf::Node,
            node_key(id),
            encode_node("corrupt", &Row::default()),
        );
        tx.commit().unwrap();
        let error = check_invariants(&db).unwrap_err();
        assert!(error.contains("has no catalog type"), "{error}");
    }

    #[test]
    fn check_invariants_catches_a_pk_pointing_to_a_missing_node() {
        let (_d, _r, db, cat) = setup();
        let customer = cat.node_type("Customer").unwrap();
        let ghost = NodeId::new(0, customer.id, 777).unwrap();
        let mut t = db.begin();
        t.put(
            Cf::Pk,
            pk_key("ghost:1", customer.id),
            ghost.0.to_be_bytes().to_vec(),
        );
        t.commit().unwrap();
        let err = check_invariants(&db).unwrap_err();
        assert!(err.contains("missing node"), "unexpected message: {err}");
    }

    /// One record gone from any family is found, and named.
    #[test]
    fn check_invariants_finds_the_record_missing_from_each_family() {
        for (cf, message) in [
            (Cf::Pk, "has no matching pk"),
            (Cf::Node, "missing"),
            (Cf::Idx, "missing index entry"),
            (Cf::Out, "has no mirror in out"),
            (Cf::In, "has no mirror in in"),
        ] {
            let (_d, _r, db, cat) = setup();
            let props = BTreeMap::from([("segment".into(), Value::Str("doc-1".into()))]);
            let mut t = db.begin();
            let c = merge_node(&mut t, &cat, "Customer", "c:1", &props).unwrap();
            let k = merge_node(&mut t, &cat, "Company", "k:1", &BTreeMap::new()).unwrap();
            merge_edge(&mut t, &cat, c, "WORKS_AT", k, &BTreeMap::new()).unwrap();
            t.commit().unwrap();
            check_invariants(&db).unwrap();
            let mut t = db.begin();
            let mut key = None;
            t.visit_prefix::<StoreError>(cf, &[], |found, _| {
                key.get_or_insert(found.to_vec());
                Ok(())
            })
            .unwrap();
            t.delete(cf, key.unwrap());
            t.commit().unwrap();
            let err = check_invariants(&db).unwrap_err();
            assert!(err.contains(message), "{}: {err}", cf.name());
        }
    }

    #[test]
    fn check_invariants_catches_a_stale_index_entry() {
        let (_d, _r, db, cat) = setup();
        let props = BTreeMap::from([("segment".into(), Value::Str("doc-1".into()))]);
        let mut t = db.begin();
        let c = merge_node(&mut t, &cat, "Customer", "c:1", &props).unwrap();
        t.commit().unwrap();
        let ty = cat.node_type("Customer").unwrap();
        let prefix = index_field_prefix(ty.id, "segment");
        let mut entry = None;
        let mut t = db.begin();
        t.visit_prefix::<StoreError>(Cf::Idx, &prefix, |key, _| {
            entry = Some(key.to_vec());
            Ok(())
        })
        .unwrap();
        // The same value for a node that does not exist.
        let mut stale = entry.unwrap();
        let ghost = NodeId::new(0, ty.id, c.seq() + 7).unwrap();
        let at = stale.len() - 8;
        stale[at..].copy_from_slice(&ghost.0.to_be_bytes());
        t.put(Cf::Idx, stale, Vec::new());
        t.commit().unwrap();
        let err = check_invariants(&db).unwrap_err();
        assert!(err.contains("stale index entry"), "{err}");
    }

    #[test]
    fn check_invariants_catches_a_missing_edge_mirror() {
        let (_d, _r, db, cat) = setup();
        let (c, k) = seed_customer_and_company(&db, &cat);
        let et = cat.edge_type("WORKS_AT").unwrap();
        let mut t = db.begin();
        // Write only the `out` side directly: merge_edge would also write
        // the `in` mirror, but this bypasses it.
        t.put(
            Cf::Out,
            edge_key(c, et.id, k, EdgeId::MERGED),
            encode_row(&Row::default()),
        );
        t.commit().unwrap();
        let err = check_invariants(&db).unwrap_err();
        assert!(err.contains("no mirror"), "unexpected message: {err}");
    }

    #[test]
    fn check_invariants_catches_a_node_above_its_id_counter() {
        let (_d, _r, db, cat) = setup();
        let mut t = db.begin();
        let c = merge_node(&mut t, &cat, "Customer", "c:1", &BTreeMap::new()).unwrap();
        t.commit().unwrap();
        // Corrupt the counter to sit at c's own sequence instead of past it.
        let mut t = db.begin();
        t.put(
            Cf::Meta,
            crate::alloc::node_counter_key(c.type_id()),
            c.seq().to_be_bytes().to_vec(),
        );
        t.commit().unwrap();
        let err = check_invariants(&db).unwrap_err();
        assert!(
            err.contains("above its counter"),
            "unexpected message: {err}"
        );
    }

    // Added beyond the reviewer's exact list: check_invariants' *new*
    // endpoint-existence check (added in this same fix round, see above)
    // is itself new logic and deserves the same treatment as the three
    // pre-existing invariants above, rather than shipping unverified.
    #[test]
    fn check_invariants_catches_an_edge_with_a_missing_endpoint() {
        let (_d, _r, db, cat) = setup();
        let mut t = db.begin();
        let c = merge_node(&mut t, &cat, "Customer", "c:1", &BTreeMap::new()).unwrap();
        t.commit().unwrap();
        let et = cat.edge_type("WORKS_AT").unwrap();
        // Write both sides of an edge directly, but to a target that has no
        // `node` entry at all - merge_edge's own existence check would
        // refuse this; only a raw write can produce it.
        let company_ty = cat.node_type("Company").unwrap().id;
        let ghost = NodeId::new(0, company_ty, 555_555).unwrap();
        let mut t = db.begin();
        t.put(
            Cf::Out,
            edge_key(c, et.id, ghost, EdgeId::MERGED),
            encode_row(&Row::default()),
        );
        t.put(
            Cf::In,
            edge_key(ghost, et.id, c, EdgeId::MERGED),
            Vec::new(),
        );
        t.commit().unwrap();
        let err = check_invariants(&db).unwrap_err();
        assert!(
            err.contains("missing endpoint"),
            "unexpected message: {err}"
        );
    }

    #[test]
    fn stats_counts_nodes_and_outgoing_edges() {
        let (_d, _r, db, cat) = setup();
        assert_eq!(db.stats().unwrap(), GraphStats { nodes: 0, edges: 0 });
        let (customer, company) = seed_customer_and_company(&db, &cat);
        let mut txn = db.begin();
        merge_edge(
            &mut txn,
            &cat,
            customer,
            "WORKS_AT",
            company,
            &BTreeMap::new(),
        )
        .unwrap();
        txn.commit().unwrap();
        assert_eq!(db.stats().unwrap(), GraphStats { nodes: 2, edges: 1 });
    }

    #[test]
    fn sparse_projection_maps_persisted_edges_to_csr_rows() {
        let (_d, _r, db, cat) = setup();
        let (customer, company) = seed_customer_and_company(&db, &cat);
        let mut txn = db.begin();
        merge_edge(
            &mut txn,
            &cat,
            customer,
            "WORKS_AT",
            company,
            &BTreeMap::new(),
        )
        .unwrap();
        txn.commit().unwrap();

        let projection = db.sparse_projection(None).unwrap();
        assert_eq!(projection.nodes, vec![customer, company]);
        assert_eq!(projection.matrix.non_zero_count(), 1);
        assert_eq!(projection.matrix.matvec(&[0.0, 2.0]).unwrap(), [2.0, 0.0]);
        assert_eq!(projection.pagerank(10, 0.85).unwrap().len(), 2);
        let works_at = cat.edge_type("WORKS_AT").unwrap().id;
        assert_eq!(
            db.sparse_projection(Some(works_at))
                .unwrap()
                .matrix
                .non_zero_count(),
            1
        );
    }

    #[test]
    fn projection_rejects_corrupt_keys_and_missing_endpoints() {
        let (_d, _r, db, cat) = setup();
        let (customer, company) = seed_customer_and_company(&db, &cat);
        let edge_type = cat.edge_type("WORKS_AT").unwrap().id;
        for key in [
            vec![0; 25],
            vec![0; 27],
            edge_key(customer, edge_type, NodeId(999), EdgeId::MERGED),
        ] {
            let mut tx = db.begin();
            tx.put(Cf::Out, key, encode_row(&Row::default()));
            assert!(sparse_projection(&tx, &ProjectionOptions::default()).is_err());
        }
        let mut tx = db.begin();
        tx.put(Cf::Node, vec![0; 7], vec![]);
        assert!(sparse_projection(&tx, &ProjectionOptions::default()).is_err());
        drop(tx);
        let mut tx = db.begin();
        merge_edge(
            &mut tx,
            &cat,
            customer,
            "WORKS_AT",
            company,
            &BTreeMap::new(),
        )
        .unwrap();
        let projection = sparse_projection(&tx, &ProjectionOptions::default()).unwrap();
        assert_eq!(projection.relationship_count, 1);
        assert_eq!(db.sparse_projection(None).unwrap().relationship_count, 0);
        assert!(matches!(
            sparse_projection(
                &tx,
                &ProjectionOptions {
                    max_nodes: 1,
                    ..ProjectionOptions::default()
                }
            ),
            Err(ProjectionError::Limit { .. })
        ));
    }

    #[test]
    fn projection_filters_types_and_aggregates_parallel_coordinates() {
        let (_d, _r, db, cat) = setup();
        let (customer, company) = seed_customer_and_company(&db, &cat);
        let works_at = cat.edge_type("WORKS_AT").unwrap().id;
        let mut tx = db.begin();
        merge_edge(
            &mut tx,
            &cat,
            customer,
            "WORKS_AT",
            company,
            &BTreeMap::new(),
        )
        .unwrap();
        // Exercise a distinct edge ID at the same source/type/target.
        tx.put(
            Cf::Out,
            edge_key(customer, works_at, company, EdgeId(42)),
            encode_row(&Row::default()),
        );
        let projection = sparse_projection(&tx, &ProjectionOptions::default()).unwrap();
        assert_eq!(projection.relationship_count, 2);
        assert_eq!(projection.matrix.non_zero_count(), 1);
        assert_eq!(projection.matrix.matvec(&[0.0, 3.0]).unwrap(), [6.0, 0.0]);
        assert_eq!(projection.out_degrees, [2, 0]);
        assert_eq!(projection.in_degrees, [0, 2]);
        let options = ProjectionOptions {
            relationship_type: Some(cat.edge_type("IN_SEGMENT").unwrap().id),
            ..ProjectionOptions::default()
        };
        let filtered = sparse_projection(&tx, &options).unwrap();
        assert_eq!(filtered.relationship_count, 0);
        assert_eq!(filtered.scanned_relationship_count, 2);
        assert_eq!(filtered.nodes.len(), 2);
        assert!(sparse_projection(
            &tx,
            &ProjectionOptions {
                max_relationships: 1,
                ..options
            }
        )
        .is_err());
    }
}
