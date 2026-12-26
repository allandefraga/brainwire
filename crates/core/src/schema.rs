//! The ontology becomes the schema (spec 2.1). Input: the platform's
//! GraphMappingConfig as JSON. Output: a versioned catalog with stable ids.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::fulltext::Analyzer;
use crate::ids::{EdgeTypeId, TypeId};
use crate::value::Value;
use crate::vector::Similarity;

#[derive(Debug, Clone, Deserialize)]
pub struct GraphMapping {
    pub version: String,
    pub nodes: Vec<NodeSpec>,
    #[serde(default)]
    pub edges: Vec<EdgeSpec>,
    #[serde(default)]
    pub timeline: Vec<TimelineSpec>,
}

impl GraphMapping {
    pub fn has_property_types(&self) -> bool {
        self.nodes
            .iter()
            .any(|spec| !spec.property_types.is_empty())
            || self
                .edges
                .iter()
                .any(|spec| !spec.property_types.is_empty())
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct NodeSpec {
    #[serde(default)]
    pub description: Option<String>,
    /// Other names people use for the type. Left out, the stored ones stay; `[]` clears them.
    #[serde(default)]
    pub synonyms: Option<Vec<String>>,
    /// What a property means, by property name.
    #[serde(default)]
    pub property_descriptions: BTreeMap<String, String>,
    pub label: String,
    #[serde(default)]
    pub properties: Vec<String>,
    #[serde(default)]
    pub property_types: BTreeMap<String, ScalarType>,
    #[serde(default)]
    pub er_fields: Vec<String>,
    #[serde(default)]
    pub indexed_fields: Vec<String>,
    #[serde(default)]
    pub identifier_columns: BTreeMap<String, String>,
    #[serde(default)]
    pub display_color: Option<String>,
    /// Properties of the label's ontology full-text index, `fulltext_<Label>`.
    #[serde(default)]
    pub fulltext_fields: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct EdgeSpec {
    #[serde(default)]
    pub description: Option<String>,
    /// Other names people use for the type. Left out, the stored ones stay; `[]` clears them.
    #[serde(default)]
    pub synonyms: Option<Vec<String>>,
    /// What a property means, by property name.
    #[serde(default)]
    pub property_descriptions: BTreeMap<String, String>,
    #[serde(rename = "type")]
    pub name: String,
    pub from: EndpointSpec,
    pub to: EndpointSpec,
    #[serde(default)]
    pub properties: Vec<String>,
    #[serde(default)]
    pub property_types: BTreeMap<String, ScalarType>,
    #[serde(default)]
    pub merge_key_fields: Option<Vec<String>>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct EndpointSpec {
    pub label: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TimelineSpec {
    pub event_type: String,
    pub entity_join: String,
    pub timestamp_field: String,
    #[serde(default)]
    pub properties: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Column {
    pub id: u16,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub property_type: Option<ScalarType>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScalarType {
    Boolean,
    Integer,
    Float,
    String,
}

impl ScalarType {
    pub fn name(self) -> &'static str {
        match self {
            Self::Boolean => "boolean",
            Self::Integer => "integer",
            Self::Float => "float",
            Self::String => "string",
        }
    }

    pub fn accepts(self, value: &Value) -> bool {
        match (self, value) {
            (Self::Boolean, Value::Bool(_))
            | (Self::Integer, Value::Int(_))
            | (Self::String, Value::Str(_)) => true,
            (Self::Float, Value::Float(value)) => value.is_finite(),
            _ => false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeType {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub synonyms: Vec<String>,
    pub id: TypeId,
    pub label: String,
    pub columns: Vec<Column>,
    pub indexed: Vec<String>,
    pub identifiers: Vec<(String, String)>,
    pub display_color: Option<String>,
    /// Names given through `CREATE INDEX`, by property. These indexes survive
    /// a later ontology re-apply; ontology-only ones use `index_name`'s default.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub index_names: BTreeMap<String, String>,
    /// Indexed properties still being backfilled online. Writers maintain
    /// their entries, but queries must not use them until they leave this list.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub populating: Vec<String>,
    /// Indexed properties whose index also holds the infinities, so that it answers a range
    /// with one bound, and the elements of lists, for `x IN n.list`, and keeps a long text
    /// short. Indexes built before v0.46 do none of it. The store that declares one takes a
    /// column family that an older server refuses (`Database::has_extended_index_format`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extended_indexes: Vec<String>,
    /// Column ids of dropped properties. They are never reused, so values
    /// still stored under them can never resurface under a new property.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub retired_columns: Vec<u16>,
    /// Full-text indexes on this label (declared by DDL or by the ontology).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fulltext: Vec<FulltextIndex>,
    /// Vector indexes on this label (declared by DDL).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub vector: Vec<VectorIndex>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VectorIndex {
    pub id: u32,
    pub name: String,
    pub property: String,
    pub dimensions: usize,
    pub similarity: Similarity,
    /// Existing nodes are still being indexed; queries wait for the end.
    #[serde(default)]
    pub populating: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FulltextIndex {
    pub id: u32,
    pub name: String,
    pub fields: Vec<String>,
    pub analyzer: Analyzer,
    pub state: FulltextState,
    /// Declared by the ontology's `fulltext_fields`, so a re-apply may change it.
    #[serde(default)]
    pub ontology: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FulltextState {
    Populating,
    Ready,
}

impl NodeType {
    pub fn column(&self, name: &str) -> Option<u16> {
        self.columns.iter().find(|c| c.name == name).map(|c| c.id)
    }

    pub fn index_name(&self, field: &str) -> String {
        self.index_names
            .get(field)
            .cloned()
            .unwrap_or_else(|| format!("index_{}_{field}", self.label))
    }

    /// The index of `field` holds the infinities and the elements of lists.
    pub fn index_extended(&self, field: &str) -> bool {
        self.extended_indexes.iter().any(|f| f == field)
    }

    /// Declared and fully built: a query may answer from this index.
    pub fn index_online(&self, field: &str) -> bool {
        self.indexed.iter().any(|f| f == field) && !self.populating.iter().any(|f| f == field)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EdgeType {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub synonyms: Vec<String>,
    pub id: EdgeTypeId,
    pub name: String,
    pub signatures: Vec<(TypeId, TypeId)>,
    pub columns: Vec<Column>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub merge_key_fields: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub property_indexes: Vec<RelationshipPropertyIndex>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RelationshipPropertyIndex {
    pub property: String,
    pub name: String,
    pub state: RelationshipIndexState,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RelationshipIndexState {
    Populating,
    Ready,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stream {
    pub id: u16,
    pub event_type: String,
    pub owner: TypeId,
    pub timestamp_field: String,
    pub columns: Vec<Column>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Catalog {
    pub version: u32,
    pub node_types: Vec<NodeType>,
    pub edge_types: Vec<EdgeType>,
    pub streams: Vec<Stream>,
    /// The source kind of a virtual graph's catalog (`files`, `unity`, ...), which
    /// `db.schema()` reports on each entry; `None` for a stored graph. Never stored.
    #[serde(skip)]
    pub virtual_source: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SchemaError {
    #[error("invalid or incompatible property type for {owner}.{field}: declare scalar types on supported properties when creating a new standalone graph")]
    BadPropertyType { owner: String, field: String },
    #[error("invalid or incompatible merge key fields for {0}")]
    BadMergeKey(String),
    #[error("invalid description for {0}: maximum 4096 UTF-8 bytes, no NUL, and one consistent value per type")]
    BadDescription(String),
    #[error("invalid description for property {0}: maximum 1024 UTF-8 bytes, no NUL, one consistent value, and a declared property")]
    BadPropertyDescription(String),
    #[error("invalid synonyms for {0}: at most 32, each of 1 to 128 UTF-8 bytes without NUL")]
    BadSynonyms(String),
    #[error("unknown label {0}")]
    UnknownLabel(String),
    #[error("more than 4095 node types")]
    TooManyTypes,
    #[error("entity_join must look like 'column -> Label.property': {0}")]
    BadEntityJoin(String),
    #[error("no ids left for {0}")]
    IdSpaceExhausted(String),
}

fn description<'a>(
    owner: &str,
    values: impl Iterator<Item = &'a Option<String>>,
) -> Result<Option<String>, SchemaError> {
    let mut resolved: Option<&String> = None;
    for text in values.flatten() {
        if text.len() > 4096 || text.contains('\0') || resolved.is_some_and(|prior| prior != text) {
            return Err(SchemaError::BadDescription(owner.into()));
        }
        resolved = Some(text);
    }
    Ok(resolved.cloned())
}

/// The synonyms and the property descriptions that one entry of an ontology declares.
type Meaning<'a> = (&'a Option<Vec<String>>, &'a BTreeMap<String, String>);

/// Stores the synonyms and the property descriptions that `specs` declare for one type.
fn describe(
    owner: &str,
    columns: &mut [Column],
    synonyms: &mut Vec<String>,
    specs: &[Meaning<'_>],
) -> Result<(), SchemaError> {
    let declared: Vec<&Vec<String>> = specs.iter().filter_map(|spec| spec.0.as_ref()).collect();
    if !declared.is_empty() {
        synonyms.clear();
        for name in declared.into_iter().flatten() {
            if name.is_empty() || name.len() > 128 || name.contains('\0') {
                return Err(SchemaError::BadSynonyms(owner.into()));
            }
            if !synonyms.contains(name) {
                synonyms.push(name.clone());
            }
            if synonyms.len() > 32 {
                return Err(SchemaError::BadSynonyms(owner.into()));
            }
        }
    }
    let mut seen = BTreeMap::new();
    for (field, text) in specs.iter().flat_map(|spec| spec.1) {
        let column = columns.iter_mut().find(|column| &column.name == field);
        let conflict = seen.insert(field, text).is_some_and(|prior| prior != text);
        match column {
            Some(column) if !conflict && text.len() <= 1024 && !text.contains('\0') => {
                column.description = Some(text.clone());
            }
            _ => {
                return Err(SchemaError::BadPropertyDescription(format!(
                    "{owner}.{field}"
                )))
            }
        }
    }
    Ok(())
}

fn is_reserved(name: &str) -> bool {
    name.to_ascii_lowercase().starts_with("acl_")
}

fn merge_keys(
    mapping: &GraphMapping,
    name: &str,
    previous: Option<&EdgeType>,
) -> Result<Vec<String>, SchemaError> {
    let mut declared: Option<&Vec<String>> = None;
    for keys in mapping
        .edges
        .iter()
        .filter(|edge| edge.name == name)
        .filter_map(|edge| edge.merge_key_fields.as_ref())
    {
        if keys.is_empty() || declared.is_some_and(|prior| prior != keys) {
            return Err(SchemaError::BadMergeKey(name.into()));
        }
        for (index, key) in keys.iter().enumerate() {
            let valid = !key.is_empty()
                && key.len() <= 128
                && key.bytes().enumerate().all(|(i, b)| {
                    b == b'_' || b.is_ascii_alphabetic() || (i > 0 && b.is_ascii_digit())
                });
            let column = previous
                .is_some_and(|edge| edge.columns.iter().any(|column| &column.name == key))
                || mapping
                    .edges
                    .iter()
                    .filter(|edge| edge.name == name)
                    .any(|edge| edge.properties.contains(key));
            if !valid || is_reserved(key) || keys[..index].contains(key) || !column {
                return Err(SchemaError::BadMergeKey(name.into()));
            }
        }
        declared = Some(keys);
    }
    match (declared, previous) {
        (Some(keys), Some(previous)) if keys != &previous.merge_key_fields => {
            Err(SchemaError::BadMergeKey(name.into()))
        }
        (Some(keys), _) => Ok(keys.clone()),
        (None, Some(previous)) => Ok(previous.merge_key_fields.clone()),
        (None, None) => Ok(vec![]),
    }
}

/// Keeps the previous columns (so old rows decode) and appends new names.
/// `owner` names whose columns these are, for the `IdSpaceExhausted` message
/// (e.g. "Customer", "WORKS_AT", "interaction").
fn merge_columns(
    previous: &[Column],
    retired: &[u16],
    names: &[String],
    owner: &str,
) -> Result<Vec<Column>, SchemaError> {
    let mut cols = previous.to_vec();
    for name in names.iter().filter(|n| !is_reserved(n)) {
        if !cols.iter().any(|c| &c.name == name) {
            let id = match cols
                .iter()
                .map(|c| c.id)
                .chain(retired.iter().copied())
                .max()
            {
                Some(max_id) => max_id
                    .checked_add(1)
                    .ok_or_else(|| SchemaError::IdSpaceExhausted(format!("columns of {owner}")))?,
                None => 0,
            };
            cols.push(Column {
                description: None,
                id,
                name: name.clone(),
                property_type: None,
            });
        }
    }
    Ok(cols)
}

fn apply_property_types(
    columns: &mut [Column],
    declarations: &BTreeMap<String, ScalarType>,
    owner: &str,
    existing: bool,
    merge_keys: &[String],
) -> Result<(), SchemaError> {
    for (field, kind) in declarations {
        let invalid = || SchemaError::BadPropertyType {
            owner: owner.into(),
            field: field.clone(),
        };
        if is_reserved(field)
            || field == "entity_id"
            || field.is_empty()
            || field.contains('\0')
            || (merge_keys.contains(field) && *kind != ScalarType::String)
        {
            return Err(invalid());
        }
        let column = columns
            .iter_mut()
            .find(|column| &column.name == field)
            .ok_or_else(invalid)?;
        match column.property_type {
            Some(prior) if prior == *kind => {}
            None if !existing => column.property_type = Some(*kind),
            _ => return Err(invalid()),
        }
    }
    Ok(())
}

fn owner_label(entity_join: &str) -> Result<String, SchemaError> {
    let bad = || SchemaError::BadEntityJoin(entity_join.to_string());
    let (_, target) = entity_join.split_once("->").ok_or_else(bad)?;
    let (label, _) = target.trim().split_once('.').ok_or_else(bad)?;
    if label.is_empty() {
        return Err(bad());
    }
    Ok(label.to_string())
}

impl Catalog {
    pub fn has_property_types(&self) -> bool {
        self.node_types
            .iter()
            .map(|ty| &ty.columns)
            .chain(self.edge_types.iter().map(|ty| &ty.columns))
            .flatten()
            .any(|column| column.property_type.is_some())
    }
    /// Whether an index has the form of [`NodeType::extended_indexes`].
    pub fn has_extended_index(&self) -> bool {
        self.node_types
            .iter()
            .any(|ty| !ty.extended_indexes.is_empty())
    }
    /// `old` with, at most, other indexes and new types and properties: what names its types and
    /// properties is still right.
    pub fn extends(&self, old: &Catalog) -> bool {
        let node = |new: &NodeType, old: &NodeType| {
            let bare = |ty: &NodeType| NodeType {
                columns: vec![],
                indexed: vec![],
                index_names: BTreeMap::new(),
                populating: vec![],
                extended_indexes: vec![],
                fulltext: vec![],
                vector: vec![],
                ..ty.clone()
            };
            new.columns.starts_with(&old.columns) && bare(new) == bare(old)
        };
        let edge = |new: &EdgeType, old: &EdgeType| {
            let bare = |ty: &EdgeType| EdgeType {
                columns: vec![],
                property_indexes: vec![],
                ..ty.clone()
            };
            new.columns.starts_with(&old.columns) && bare(new) == bare(old)
        };
        self.streams == old.streams
            && self.node_types.len() >= old.node_types.len()
            && self.edge_types.len() >= old.edge_types.len()
            && std::iter::zip(&self.node_types, &old.node_types).all(|(new, old)| node(new, old))
            && std::iter::zip(&self.edge_types, &old.edge_types).all(|(new, old)| edge(new, old))
    }

    pub fn node_type(&self, label: &str) -> Option<&NodeType> {
        self.node_types.iter().find(|t| t.label == label)
    }

    pub fn edge_type(&self, name: &str) -> Option<&EdgeType> {
        self.edge_types.iter().find(|t| t.name == name)
    }

    pub fn apply(
        mapping: &GraphMapping,
        previous: Option<&Catalog>,
    ) -> Result<Catalog, SchemaError> {
        let empty = Catalog {
            version: 0,
            node_types: vec![],
            edge_types: vec![],
            streams: vec![],
            virtual_source: None,
        };
        let prev = previous.unwrap_or(&empty);

        let mut node_types = prev.node_types.clone();
        let mut labels_seen: Vec<String> = Vec::new();
        for spec in &mapping.nodes {
            if !labels_seen.contains(&spec.label) {
                labels_seen.push(spec.label.clone());
            }
        }
        for label in &labels_seen {
            // Multiple NodeSpecs may share a label: the same conceptual entity
            // sourced from different connectors (e.g. Person <- hubspot_contacts +
            // zendesk_users + jira_users). They merge into one NodeType, mirroring
            // the platform's GraphMappingConfig (memory-worker/graph_mapping/
            // models.py: duplicate_node_labels_must_share_id_field,
            // presentation_is_resolved_per_label).
            let group: Vec<&NodeSpec> =
                mapping.nodes.iter().filter(|s| s.label == *label).collect();

            let description = description(label, group.iter().map(|spec| &spec.description))?;
            let mut indexed: Vec<String> = Vec::new();
            for spec in &group {
                for f in spec.er_fields.iter().chain(&spec.indexed_fields) {
                    if !indexed.contains(f) && !is_reserved(f) {
                        indexed.push(f.clone());
                    }
                }
            }
            let mut identifiers: Vec<(String, String)> = Vec::new();
            for spec in &group {
                for (c, t) in &spec.identifier_columns {
                    if !identifiers.iter().any(|(col, _)| col == c) {
                        identifiers.push((c.clone(), t.clone()));
                    }
                }
            }
            // First entry in declaration order that sets a color wins; a later
            // source with no opinion never erases an earlier source's color.
            let display_color = group.iter().find_map(|spec| spec.display_color.clone());
            let properties: Vec<String> = group
                .iter()
                .flat_map(|spec| spec.properties.clone())
                .collect();

            match node_types.iter_mut().find(|t| t.label == *label) {
                Some(t) => {
                    t.columns = merge_columns(&t.columns, &t.retired_columns, &properties, label)?;
                    for spec in &group {
                        apply_property_types(
                            &mut t.columns,
                            &spec.property_types,
                            label,
                            previous.is_some(),
                            &[],
                        )?;
                    }
                    // Indexes created online are not in the ontology file;
                    // re-applying it must not silently drop them.
                    for field in t.index_names.keys() {
                        if !indexed.contains(field) {
                            indexed.push(field.clone());
                        }
                    }
                    t.populating.retain(|field| indexed.contains(field));
                    t.extended_indexes.retain(|field| indexed.contains(field));
                    t.indexed = indexed;
                    t.identifiers = identifiers;
                    t.display_color = display_color;
                    if description.is_some() {
                        t.description = description;
                    }
                }
                None => {
                    let next = node_types.iter().map(|t| t.id.0 + 1).max().unwrap_or(1);
                    if next > TypeId::MAX {
                        return Err(SchemaError::TooManyTypes);
                    }
                    let mut columns = merge_columns(&[], &[], &properties, label)?;
                    for spec in &group {
                        apply_property_types(
                            &mut columns,
                            &spec.property_types,
                            label,
                            previous.is_some(),
                            &[],
                        )?;
                    }
                    node_types.push(NodeType {
                        synonyms: vec![],
                        description,
                        id: TypeId(next),
                        label: label.clone(),
                        columns,
                        indexed,
                        identifiers,
                        display_color,
                        index_names: BTreeMap::new(),
                        populating: vec![],
                        extended_indexes: vec![],
                        retired_columns: vec![],
                        fulltext: vec![],
                        vector: vec![],
                    });
                }
            }
        }
        let type_of = |label: &str| {
            node_types
                .iter()
                .find(|t| t.label == label)
                .map(|t| t.id)
                .ok_or_else(|| SchemaError::UnknownLabel(label.to_string()))
        };

        let mut edge_types = prev.edge_types.clone();
        for spec in &mapping.edges {
            let merge_key_fields = merge_keys(mapping, &spec.name, prev.edge_type(&spec.name))?;
            let description = description(
                &spec.name,
                mapping
                    .edges
                    .iter()
                    .filter(|s| s.name == spec.name)
                    .map(|s| &s.description),
            )?;
            let sig = (type_of(&spec.from.label)?, type_of(&spec.to.label)?);
            match edge_types.iter_mut().find(|t| t.name == spec.name) {
                Some(t) => {
                    t.merge_key_fields = merge_key_fields;
                    if description.is_some() {
                        t.description = description;
                    }
                    if !t.signatures.contains(&sig) {
                        t.signatures.push(sig);
                    }
                    t.columns = merge_columns(&t.columns, &[], &spec.properties, &spec.name)?;
                    apply_property_types(
                        &mut t.columns,
                        &spec.property_types,
                        &spec.name,
                        previous.is_some(),
                        &t.merge_key_fields,
                    )?;
                }
                None => {
                    let next = match edge_types.iter().map(|t| t.id.0).max() {
                        Some(max_id) => max_id
                            .checked_add(1)
                            .ok_or_else(|| SchemaError::IdSpaceExhausted("edge types".into()))?,
                        None => 1,
                    };
                    let mut columns = merge_columns(&[], &[], &spec.properties, &spec.name)?;
                    apply_property_types(
                        &mut columns,
                        &spec.property_types,
                        &spec.name,
                        previous.is_some(),
                        &merge_key_fields,
                    )?;
                    edge_types.push(EdgeType {
                        synonyms: vec![],
                        description,
                        id: EdgeTypeId(next),
                        name: spec.name.clone(),
                        signatures: vec![sig],
                        columns,
                        merge_key_fields,
                        property_indexes: vec![],
                    });
                }
            }
        }

        let mut streams = prev.streams.clone();
        for spec in &mapping.timeline {
            let owner = type_of(&owner_label(&spec.entity_join)?)?;
            match streams
                .iter_mut()
                .find(|s| s.event_type == spec.event_type && s.owner == owner)
            {
                Some(s) => {
                    s.columns = merge_columns(&s.columns, &[], &spec.properties, &spec.event_type)?
                }
                None => {
                    let next = match streams.iter().map(|s| s.id).max() {
                        Some(max_id) => max_id
                            .checked_add(1)
                            .ok_or_else(|| SchemaError::IdSpaceExhausted("streams".into()))?,
                        None => 1,
                    };
                    streams.push(Stream {
                        id: next,
                        event_type: spec.event_type.clone(),
                        owner,
                        timestamp_field: spec.timestamp_field.clone(),
                        columns: merge_columns(&[], &[], &spec.properties, &spec.event_type)?,
                    });
                }
            }
        }

        let version = prev
            .version
            .checked_add(1)
            .ok_or_else(|| SchemaError::IdSpaceExhausted("catalog version".into()))?;
        for ty in &mut node_types {
            let specs: Vec<_> = mapping
                .nodes
                .iter()
                .filter(|spec| spec.label == ty.label)
                .map(|spec| (&spec.synonyms, &spec.property_descriptions))
                .collect();
            describe(&ty.label, &mut ty.columns, &mut ty.synonyms, &specs)?;
        }
        for ty in &mut edge_types {
            let specs: Vec<_> = mapping
                .edges
                .iter()
                .filter(|spec| spec.name == ty.name)
                .map(|spec| (&spec.synonyms, &spec.property_descriptions))
                .collect();
            describe(&ty.name, &mut ty.columns, &mut ty.synonyms, &specs)?;
        }

        Ok(Catalog {
            version,
            node_types,
            edge_types,
            streams,
            virtual_source: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture() -> GraphMapping {
        serde_json::from_str(include_str!("../tests/fixtures/graph_mapping.json")).unwrap()
    }

    #[test]
    fn builds_the_catalog() {
        let cat = Catalog::apply(&fixture(), None).unwrap();
        assert_eq!(cat.version, 1);
        let customer = cat.node_type("Customer").unwrap();
        assert_eq!(customer.id, TypeId(1));
        assert_eq!(cat.node_type("Company").unwrap().id, TypeId(2));
        assert!(customer.column("acl_allow").is_none());
        assert_eq!(customer.indexed, vec!["email", "phone", "segment"]);
        assert_eq!(customer.identifiers.len(), 2);
        let in_segment = cat.edge_type("IN_SEGMENT").unwrap();
        assert_eq!(
            in_segment.signatures,
            vec![(TypeId(2), TypeId(3)), (TypeId(1), TypeId(3))]
        );
        assert_eq!(cat.streams[0].owner, TypeId(1));
    }

    #[test]
    fn ids_are_stable_across_applications() {
        let first = Catalog::apply(&fixture(), None).unwrap();
        let mut next = fixture();
        next.nodes.insert(
            0,
            serde_json::from_str(r#"{"label": "Product", "properties": ["sku"]}"#).unwrap(),
        );
        next.nodes[1].properties.insert(0, "nickname".into());
        let second = Catalog::apply(&next, Some(&first)).unwrap();
        assert_eq!(second.version, 2);
        assert_eq!(second.node_type("Customer").unwrap().id, TypeId(1));
        assert_eq!(second.node_type("Product").unwrap().id, TypeId(4));
        let customer = second.node_type("Customer").unwrap();
        assert_eq!(
            customer.column("name"),
            first.node_type("Customer").unwrap().column("name")
        );
        assert!(customer.column("nickname").is_some());
    }

    #[test]
    fn unknown_edge_label_is_an_error() {
        let mut m = fixture();
        m.edges[0].to.label = "Nope".into();
        assert_eq!(
            Catalog::apply(&m, None),
            Err(SchemaError::UnknownLabel("Nope".into()))
        );
    }

    #[test]
    fn bad_entity_join_is_an_error() {
        let mut m = fixture();
        m.timeline[0].entity_join = "customer_email".into();
        assert!(matches!(
            Catalog::apply(&m, None),
            Err(SchemaError::BadEntityJoin(_))
        ));
    }

    #[test]
    fn catalog_round_trips_as_json() {
        let cat = Catalog::apply(&fixture(), None).unwrap();
        let back: Catalog = serde_json::from_str(&serde_json::to_string(&cat).unwrap()).unwrap();
        assert_eq!(back, cat);
    }

    #[test]
    fn untyped_catalog_serialization_remains_byte_compatible() {
        let mapping: GraphMapping = serde_json::from_str(r#"{
            "version":"1","nodes":[{"label":"Page","properties":["title"]}],
            "edges":[{"type":"LINK","from":{"label":"Page"},"to":{"label":"Page"},"properties":["weight"]}]
        }"#).unwrap();
        let catalog = Catalog::apply(&mapping, None).unwrap();
        let expected = concat!(
            r#"{"version":1,"node_types":[{"id":1,"label":"Page","columns":[{"id":0,"name":"title"}],"indexed":[],"identifiers":[],"display_color":null}],"#,
            r#""edge_types":[{"id":1,"name":"LINK","signatures":[[1,1]],"columns":[{"id":0,"name":"weight"}]}],"streams":[]}"#,
        );
        assert_eq!(serde_json::to_vec(&catalog).unwrap(), expected.as_bytes());
    }

    // --- Added beyond the brief: the ontology is external input, and the
    // task rules require every SchemaError variant to be exercised. The
    // brief's own tests cover UnknownLabel and BadEntityJoin but not
    // TooManyTypes, and don't pin the "malformed/hostile JSON never panics"
    // contract. See task-5-report.md for the rationale.

    #[test]
    fn too_many_node_types_is_an_error() {
        let limit = u32::from(TypeId::MAX) + 1;
        let nodes = (0..limit)
            .map(|i| NodeSpec {
                synonyms: None,
                property_descriptions: BTreeMap::new(),
                description: None,
                label: format!("Type{i}"),
                properties: vec![],
                property_types: BTreeMap::new(),
                er_fields: vec![],
                indexed_fields: vec![],
                identifier_columns: BTreeMap::new(),
                display_color: None,
                fulltext_fields: vec![],
            })
            .collect();
        let m = GraphMapping {
            version: "1".into(),
            nodes,
            edges: vec![],
            timeline: vec![],
        };
        assert_eq!(Catalog::apply(&m, None), Err(SchemaError::TooManyTypes));
    }

    #[test]
    fn malformed_json_is_an_error_not_a_panic() {
        let syntactically_broken: Result<GraphMapping, _> = serde_json::from_str("{not valid json");
        assert!(syntactically_broken.is_err());

        let wrong_shape: Result<GraphMapping, _> =
            serde_json::from_str(r#"{"version": "1", "nodes": "not-an-array"}"#);
        assert!(wrong_shape.is_err());
    }

    #[test]
    fn missing_previous_catalog_starts_fresh_and_node_type_lookup_misses_are_none() {
        let cat = Catalog::apply(&fixture(), None).unwrap();
        assert!(cat.node_type("DoesNotExist").is_none());
        assert!(cat.edge_type("DOES_NOT_EXIST").is_none());
    }

    // --- Fix round 1 (controller ruling): id/version arithmetic must be
    // checked, not wrapping, so a huge ontology returns IdSpaceExhausted
    // instead of silently reusing an id. These build the previous Catalog
    // directly with a column already at u16::MAX, rather than generating
    // 65,536 properties.

    #[test]
    fn exhausting_column_ids_is_an_error() {
        let previous = Catalog {
            version: 1,
            node_types: vec![NodeType {
                synonyms: vec![],
                description: None,
                id: TypeId(1),
                label: "Customer".into(),
                columns: vec![Column {
                    description: None,
                    id: u16::MAX,
                    name: "old".into(),
                    property_type: None,
                }],
                indexed: vec![],
                identifiers: vec![],
                display_color: None,
                index_names: BTreeMap::new(),
                populating: vec![],
                extended_indexes: vec![],
                retired_columns: vec![],
                fulltext: vec![],
                vector: vec![],
            }],
            edge_types: vec![],
            streams: vec![],
            virtual_source: None,
        };
        let mapping = GraphMapping {
            version: "2".into(),
            nodes: vec![NodeSpec {
                synonyms: None,
                property_descriptions: BTreeMap::new(),
                description: None,
                label: "Customer".into(),
                properties: vec!["old".into(), "new_prop".into()],
                property_types: BTreeMap::new(),
                er_fields: vec![],
                indexed_fields: vec![],
                identifier_columns: BTreeMap::new(),
                display_color: None,
                fulltext_fields: vec![],
            }],
            edges: vec![],
            timeline: vec![],
        };
        assert_eq!(
            Catalog::apply(&mapping, Some(&previous)),
            Err(SchemaError::IdSpaceExhausted("columns of Customer".into()))
        );
    }

    #[test]
    fn exhausting_edge_type_ids_is_an_error() {
        let previous = Catalog {
            version: 1,
            node_types: vec![
                NodeType {
                    synonyms: vec![],
                    description: None,
                    id: TypeId(1),
                    label: "Customer".into(),
                    columns: vec![],
                    indexed: vec![],
                    identifiers: vec![],
                    display_color: None,
                    index_names: BTreeMap::new(),
                    populating: vec![],
                    extended_indexes: vec![],
                    retired_columns: vec![],
                    fulltext: vec![],
                    vector: vec![],
                },
                NodeType {
                    synonyms: vec![],
                    description: None,
                    id: TypeId(2),
                    label: "Company".into(),
                    columns: vec![],
                    indexed: vec![],
                    identifiers: vec![],
                    display_color: None,
                    index_names: BTreeMap::new(),
                    populating: vec![],
                    extended_indexes: vec![],
                    retired_columns: vec![],
                    fulltext: vec![],
                    vector: vec![],
                },
            ],
            edge_types: vec![EdgeType {
                synonyms: vec![],
                description: None,
                id: EdgeTypeId(u16::MAX),
                name: "OLD_EDGE".into(),
                signatures: vec![(TypeId(1), TypeId(2))],
                columns: vec![],
                merge_key_fields: vec![],
                property_indexes: vec![],
            }],
            streams: vec![],
            virtual_source: None,
        };
        let mapping = GraphMapping {
            version: "2".into(),
            nodes: vec![
                NodeSpec {
                    synonyms: None,
                    property_descriptions: BTreeMap::new(),
                    description: None,
                    label: "Customer".into(),
                    properties: vec![],
                    property_types: BTreeMap::new(),
                    er_fields: vec![],
                    indexed_fields: vec![],
                    identifier_columns: BTreeMap::new(),
                    display_color: None,
                    fulltext_fields: vec![],
                },
                NodeSpec {
                    synonyms: None,
                    property_descriptions: BTreeMap::new(),
                    description: None,
                    label: "Company".into(),
                    properties: vec![],
                    property_types: BTreeMap::new(),
                    er_fields: vec![],
                    indexed_fields: vec![],
                    identifier_columns: BTreeMap::new(),
                    display_color: None,
                    fulltext_fields: vec![],
                },
            ],
            edges: vec![EdgeSpec {
                synonyms: None,
                property_descriptions: BTreeMap::new(),
                description: None,
                name: "NEW_EDGE".into(),
                merge_key_fields: None,
                from: EndpointSpec {
                    label: "Customer".into(),
                },
                to: EndpointSpec {
                    label: "Company".into(),
                },
                properties: vec![],
                property_types: BTreeMap::new(),
            }],
            timeline: vec![],
        };
        assert_eq!(
            Catalog::apply(&mapping, Some(&previous)),
            Err(SchemaError::IdSpaceExhausted("edge types".into()))
        );
    }

    // --- Fix round 2 (controller ruling): entries that share a label merge
    // into one NodeType instead of erroring, mirroring the platform's
    // GraphMappingConfig (memory-worker/graph_mapping/models.py:703-835),
    // which explicitly supports one label sourced from several connectors.

    fn node(label: &str, properties: &[&str], display_color: Option<&str>) -> NodeSpec {
        NodeSpec {
            synonyms: None,
            property_descriptions: BTreeMap::new(),
            description: None,
            label: label.into(),
            properties: properties.iter().map(|s| s.to_string()).collect(),
            property_types: BTreeMap::new(),
            er_fields: vec![],
            indexed_fields: vec![],
            identifier_columns: BTreeMap::new(),
            display_color: display_color.map(String::from),
            fulltext_fields: vec![],
        }
    }

    #[test]
    fn sharing_a_label_merges_into_one_type() {
        let mapping = GraphMapping {
            version: "1".into(),
            nodes: vec![
                node("Customer", &["name", "email"], None),
                node("Customer", &["email", "phone", "acl_allow"], None),
            ],
            edges: vec![],
            timeline: vec![],
        };
        let cat = Catalog::apply(&mapping, None).unwrap();
        assert_eq!(
            cat.node_types
                .iter()
                .filter(|t| t.label == "Customer")
                .count(),
            1
        );
        let customer = cat.node_type("Customer").unwrap();
        assert_eq!(customer.column("name"), Some(0));
        assert_eq!(customer.column("email"), Some(1));
        assert_eq!(customer.column("phone"), Some(2));
        assert!(customer.column("acl_allow").is_none());
    }

    #[test]
    fn reapplying_shared_label_keeps_ids_stable_and_appends() {
        fn two_entries(second_properties: &[&str]) -> GraphMapping {
            GraphMapping {
                version: "1".into(),
                nodes: vec![
                    node("Customer", &["name", "email"], None),
                    node("Customer", second_properties, None),
                ],
                edges: vec![],
                timeline: vec![],
            }
        }

        let first = Catalog::apply(&two_entries(&["email", "phone", "acl_allow"]), None).unwrap();
        let second = Catalog::apply(
            &two_entries(&["email", "phone", "acl_allow", "cpf"]),
            Some(&first),
        )
        .unwrap();
        let customer = second.node_type("Customer").unwrap();
        assert_eq!(customer.column("name"), Some(0));
        assert_eq!(customer.column("email"), Some(1));
        assert_eq!(customer.column("phone"), Some(2));
        assert_eq!(customer.column("cpf"), Some(3));
    }

    #[test]
    fn shared_label_display_color_is_the_first_one_set() {
        let mapping = GraphMapping {
            version: "1".into(),
            nodes: vec![
                node("Customer", &[], None),
                node("Customer", &[], Some("#111111")),
                node("Customer", &[], Some("#222222")),
            ],
            edges: vec![],
            timeline: vec![],
        };
        let cat = Catalog::apply(&mapping, None).unwrap();
        assert_eq!(
            cat.node_type("Customer").unwrap().display_color,
            Some("#111111".into())
        );
    }

    #[test]
    fn edge_from_a_shared_label_resolves_to_the_merged_type() {
        let mapping = GraphMapping {
            version: "1".into(),
            nodes: vec![
                node("Customer", &["name"], None),
                node("Customer", &["phone"], None),
                node("Company", &["name"], None),
            ],
            edges: vec![EdgeSpec {
                synonyms: None,
                property_descriptions: BTreeMap::new(),
                description: None,
                name: "WORKS_AT".into(),
                merge_key_fields: None,
                from: EndpointSpec {
                    label: "Customer".into(),
                },
                to: EndpointSpec {
                    label: "Company".into(),
                },
                properties: vec![],
                property_types: BTreeMap::new(),
            }],
            timeline: vec![],
        };
        let cat = Catalog::apply(&mapping, None).unwrap();
        let customer_id = cat.node_type("Customer").unwrap().id;
        let company_id = cat.node_type("Company").unwrap().id;
        assert_eq!(
            cat.edge_type("WORKS_AT").unwrap().signatures,
            vec![(customer_id, company_id)]
        );
    }

    #[test]
    fn reapplying_the_ontology_keeps_online_indexes_and_their_state() {
        let mut first = Catalog::apply(&fixture(), None).unwrap();
        let customer = first
            .node_types
            .iter_mut()
            .find(|t| t.label == "Customer")
            .unwrap();
        customer.indexed.push("name".into());
        customer.populating.push("name".into());
        customer
            .index_names
            .insert("name".into(), "customer_name".into());
        let second = Catalog::apply(&fixture(), Some(&first)).unwrap();
        let customer = second.node_type("Customer").unwrap();
        assert_eq!(customer.indexed, vec!["email", "phone", "segment", "name"]);
        assert!(!customer.index_online("name"));
        assert!(customer.index_online("email"));
        assert_eq!(customer.index_name("name"), "customer_name");
        assert_eq!(customer.index_name("email"), "index_Customer_email");
    }

    #[test]
    fn retired_column_ids_are_never_reused() {
        let mut first = Catalog::apply(&fixture(), None).unwrap();
        let customer = first
            .node_types
            .iter_mut()
            .find(|t| t.label == "Customer")
            .unwrap();
        let last = customer.columns.pop().unwrap();
        customer.retired_columns.push(last.id);
        let second = Catalog::apply(&fixture(), Some(&first)).unwrap();
        let readded = second.node_type("Customer").unwrap().column(&last.name);
        assert_eq!(readded, Some(last.id + 1));
    }
    #[test]
    fn descriptions_are_bounded_persisted_and_backward_compatible() {
        let mapping: GraphMapping = serde_json::from_value(serde_json::json!({
            "version":"1", "nodes":[{"label":"Ticket", "description":"A customer request"}],
            "edges":[{"type":"RELATED", "from":{"label":"Ticket"}, "to":{"label":"Ticket"}, "description":"Related requests"}]
        })).unwrap();
        let cat = Catalog::apply(&mapping, None).unwrap();
        let encoded = serde_json::to_value(&cat).unwrap();
        assert_eq!(
            encoded["node_types"][0]["description"],
            "A customer request"
        );
        assert_eq!(encoded["edge_types"][0]["description"], "Related requests");
        let restored: Catalog = serde_json::from_value(encoded.clone()).unwrap();
        assert_eq!(restored, cat);
        let mut legacy = encoded;
        legacy["node_types"][0]
            .as_object_mut()
            .unwrap()
            .remove("description");
        legacy["edge_types"][0]
            .as_object_mut()
            .unwrap()
            .remove("description");
        assert!(serde_json::from_value::<Catalog>(legacy).is_ok());
        let oversized: GraphMapping = serde_json::from_value(serde_json::json!({
            "version":"2", "nodes":[{"label":"Ticket", "description":"x".repeat(4097)}]
        }))
        .unwrap();
        assert!(Catalog::apply(&oversized, Some(&cat)).is_err());
        let mut conflict = mapping.clone();
        conflict.nodes.push(conflict.nodes[0].clone());
        conflict.nodes[1].description = Some("Another meaning".into());
        assert!(Catalog::apply(&conflict, Some(&cat)).is_err());
        let mut nul = mapping.clone();
        nul.edges[0].description = Some("bad\0description".into());
        assert!(Catalog::apply(&nul, Some(&cat)).is_err());
        let mut omitted = mapping.clone();
        omitted.nodes[0].description = None;
        omitted.edges[0].description = None;
        let reapplied = Catalog::apply(&omitted, Some(&cat)).unwrap();
        assert_eq!(
            reapplied.node_types[0].description,
            cat.node_types[0].description
        );
        assert_eq!(
            reapplied.edge_types[0].description,
            cat.edge_types[0].description
        );
    }

    #[test]
    fn synonyms_and_property_descriptions_merge_persist_and_stay_on_a_plain_reapply() {
        let apply = |value: serde_json::Value, previous: Option<&Catalog>| {
            Catalog::apply(&serde_json::from_value(value).unwrap(), previous)
        };
        let edge = |field: &str, text: &str| {
            serde_json::json!({"type":"PLACED", "from":{"label":"Customer"},
                "to":{"label":"Customer"}, "properties":[field],
                "property_descriptions":{field:text}})
        };
        let cat = apply(
            serde_json::json!({"version":"1", "nodes":[
                {"label":"Customer", "properties":["seg"], "synonyms":["client", "account"],
                 "property_descriptions":{"seg":"Commercial segment"}},
                {"label":"Customer", "properties":["seg", "cpf"], "synonyms":["client", "buyer"],
                 "property_descriptions":{"seg":"Commercial segment", "cpf":"Tax number"}}],
                "edges":[edge("at", "When"), edge("via", "Channel")]}),
            None,
        )
        .unwrap();
        let customer = cat.node_type("Customer").unwrap();
        assert_eq!(customer.synonyms, ["client", "account", "buyer"]);
        let texts = |columns: &[Column]| -> Vec<Option<String>> {
            columns.iter().map(|c| c.description.clone()).collect()
        };
        assert_eq!(
            texts(&customer.columns),
            [Some("Commercial segment".into()), Some("Tax number".into())]
        );
        let placed = &cat.edge_type("PLACED").unwrap().columns;
        assert_eq!(texts(placed), [Some("When".into()), Some("Channel".into())]);
        let restored: Catalog =
            serde_json::from_value(serde_json::to_value(&cat).unwrap()).unwrap();
        assert_eq!(restored, cat);

        let plain = serde_json::json!({"version":"2", "nodes":[{"label":"Customer"}]});
        let kept = apply(plain, Some(&cat)).unwrap();
        assert_eq!(kept.node_type("Customer").unwrap(), customer);
        let cleared = serde_json::json!({"version":"3",
            "nodes":[{"label":"Customer", "synonyms":[]}]});
        let cleared = apply(cleared, Some(&cat)).unwrap();
        assert!(cleared.node_type("Customer").unwrap().synonyms.is_empty());

        let many: Vec<String> = (0..33).map(|i| format!("s{i}")).collect();
        for bad in [
            serde_json::json!({"synonyms":[""]}),
            serde_json::json!({"synonyms":["x".repeat(129)]}),
            serde_json::json!({"synonyms":many}),
            serde_json::json!({"property_descriptions":{"missing":"No such property"}}),
            serde_json::json!({"property_descriptions":{"seg":"x".repeat(1025)}}),
            serde_json::json!({"property_descriptions":{"seg":"nul\0"}}),
        ] {
            let mut node = bad;
            node["label"] = "Customer".into();
            let mapping = serde_json::json!({"version":"4", "nodes":[node]});
            assert!(apply(mapping, Some(&cat)).is_err());
        }
        let conflict = serde_json::json!({"version":"4", "nodes":[
            {"label":"Customer", "property_descriptions":{"seg":"One"}},
            {"label":"Customer", "property_descriptions":{"seg":"Other"}}]});
        assert!(apply(conflict, Some(&cat)).is_err());
    }

    fn keyed_mapping(keys: serde_json::Value) -> GraphMapping {
        serde_json::from_value(serde_json::json!({
            "version":"1", "nodes":[{"label":"Ticket"}],
            "edges":[{"type":"EVENT", "from":{"label":"Ticket"},
                "to":{"label":"Ticket"}, "properties":["event_key", "kind"],
                "merge_key_fields":keys}]
        }))
        .unwrap()
    }

    #[test]
    fn merge_keys_are_persisted_and_omitted_reapply_preserves_them() {
        let mapping = keyed_mapping(serde_json::json!(["event_key"]));
        let cat = Catalog::apply(&mapping, None).unwrap();
        let encoded = serde_json::to_value(&cat).unwrap();
        assert_eq!(
            encoded["edge_types"][0]["merge_key_fields"],
            serde_json::json!(["event_key"])
        );
        let restored: Catalog = serde_json::from_value(encoded).unwrap();
        assert_eq!(restored, cat);
        let mut omitted = serde_json::to_value(&restored).unwrap();
        omitted["edge_types"][0]
            .as_object_mut()
            .unwrap()
            .remove("merge_key_fields");
        assert!(serde_json::from_value::<Catalog>(omitted).is_ok());
        let mapping: GraphMapping = serde_json::from_value(serde_json::json!({
            "version":"2", "nodes":[{"label":"Ticket"}],
            "edges":[{"type":"EVENT", "from":{"label":"Ticket"}, "to":{"label":"Ticket"}}]
        }))
        .unwrap();
        let reapplied = Catalog::apply(&mapping, Some(&cat)).unwrap();
        assert_eq!(
            serde_json::to_value(reapplied).unwrap()["edge_types"][0]["merge_key_fields"],
            serde_json::json!(["event_key"])
        );
    }

    #[test]
    fn merge_keys_cannot_be_enabled_changed_or_cleared_on_an_existing_type() {
        let mapping = keyed_mapping(serde_json::json!(["event_key"]));
        let keyed = Catalog::apply(&mapping, None).unwrap();
        assert!(Catalog::apply(&mapping, Some(&keyed)).is_ok());
        assert!(Catalog::apply(&keyed_mapping(serde_json::json!(["kind"])), Some(&keyed)).is_err());
        assert!(Catalog::apply(&keyed_mapping(serde_json::json!([])), Some(&keyed)).is_err());
        let mut legacy = serde_json::to_value(&keyed).unwrap();
        legacy["edge_types"][0]
            .as_object_mut()
            .unwrap()
            .remove("merge_key_fields");
        let legacy: Catalog = serde_json::from_value(legacy).unwrap();
        assert!(Catalog::apply(&mapping, Some(&legacy)).is_err());
    }

    #[test]
    fn merge_keys_reject_bad_fields_and_conflicting_signatures() {
        for keys in [
            serde_json::json!([]),
            serde_json::json!([""]),
            serde_json::json!(["missing"]),
            serde_json::json!(["event_key", "event_key"]),
            serde_json::json!(["acl_allow"]),
            serde_json::json!(["bad field"]),
        ] {
            assert!(
                Catalog::apply(&keyed_mapping(keys.clone()), None).is_err(),
                "{keys}"
            );
        }
        let mut mapping = keyed_mapping(serde_json::json!(["event_key"]));
        let other = keyed_mapping(serde_json::json!(["kind"]));
        mapping.edges.extend(other.edges);
        assert!(Catalog::apply(&mapping, None).is_err());
        let mut reserved = keyed_mapping(serde_json::json!(["acl_allow"]));
        reserved.edges[0].properties.push("acl_allow".into());
        assert!(Catalog::apply(&reserved, None).is_err());
    }

    #[test]
    fn duplicate_signatures_share_one_explicit_merge_identity() {
        let mut mapping = keyed_mapping(serde_json::json!(["event_key"]));
        let mut omitted = mapping.edges[0].clone();
        omitted.merge_key_fields = None;
        mapping.edges.push(omitted);
        let cat = Catalog::apply(&mapping, None).unwrap();
        assert_eq!(cat.edge_types.len(), 1);
        assert_eq!(cat.edge_types[0].signatures.len(), 1);
        assert_eq!(cat.edge_types[0].merge_key_fields, vec!["event_key"]);
    }
}
