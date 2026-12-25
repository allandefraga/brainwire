//! Hybrid graphs (docs/design/2026-12-04-hybrid-graphs.md): a stored graph attaches one or
//! more virtual graphs, and links join a stored label to a virtual one by key. The definition lives
//! in `<data_dir>/.hybrid/<graph>.json`; nothing changes in the stored graph's store.
use crate::mapping::{Endpoint, MappingError, VertexTable, VirtualMapping};
use crate::translate::STORED_TABLE;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HybridDefinition {
    pub version: String,
    /// The attached virtual graphs; their labels and types never share a name.
    pub attach: Vec<String>,
    #[serde(default)]
    pub links: Vec<Link>,
}

/// A relationship type whose rows are rows of a table of the attached graph, one endpoint of
/// which is a stored label: that endpoint's one column holds the stored node's `entity_id`, or
/// the value of its `stored_key` property.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Link {
    #[serde(rename = "type")]
    pub rel_type: String,
    #[serde(rename = "virtual")]
    pub graph: String,
    pub table: String,
    pub key: Vec<String>,
    pub source: Endpoint,
    pub target: Endpoint,
    /// Property name to column, or to a typed column (`datetime_utc`).
    #[serde(default)]
    pub properties: BTreeMap<String, LinkProperty>,
    /// Properties with the same value on every relationship (a string, number or boolean).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub constants: BTreeMap<String, serde_json::Value>,
    /// The type queries name when `rel_type` is an internal name: a shared type, one that
    /// several links (or stored relationships) have ([`HybridDefinition::from_json`]).
    #[serde(skip)]
    pub public: Option<String>,
    /// How the stored end is matched: by this indexed property of the stored label, the
    /// column normalized first. `None`: by `entity_id`, as is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stored_key: Option<StoredKey>,
    /// As `EdgeTable::sources`: the link's source tables for the reader's table axis.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sources: Option<Vec<String>>,
}

/// A link property: a column as it is, or a typed column.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum LinkProperty {
    Column(String),
    Typed(TypedColumn),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TypedColumn {
    pub column: String,
    #[serde(default, rename = "type", skip_serializing_if = "Option::is_none")]
    pub kind: Option<PropertyType>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PropertyType {
    /// An instant as ISO-8601 UTC text ([`crate::instant`]).
    #[serde(rename = "datetime_utc")]
    DatetimeUtc,
}

impl LinkProperty {
    pub fn column(&self) -> &str {
        match self {
            Self::Column(c) | Self::Typed(TypedColumn { column: c, .. }) => c,
        }
    }

    /// The column the fragment mapping reads (`mapping::computed` for a typed one).
    fn mapped(&self) -> String {
        match self {
            Self::Typed(TypedColumn {
                column,
                kind: Some(PropertyType::DatetimeUtc),
            }) => crate::mapping::utc_column(column),
            _ => self.column().to_string(),
        }
    }
}

/// A link's stored end matched by a property of the stored label: a stored node is the end of
/// a row when its property's text equals the row's column, normalized (an edge to each such
/// node; a NULL column or a node without the property, none).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StoredKey {
    pub property: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub normalize: Vec<Normalizer>,
}

/// A function applied to the warehouse column before it is compared with the stored value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Normalizer {
    /// Spaces removed at both ends (as SQL `trim`).
    Trim,
    Lower,
}

impl StoredKey {
    /// The SQL functions to apply, innermost first (`trim` before `lower`).
    pub fn functions(&self) -> Vec<String> {
        let mut n = self.normalize.clone();
        n.sort();
        n.iter()
            .map(|f| match f {
                Normalizer::Trim => "trim".to_string(),
                Normalizer::Lower => "lower".to_string(),
            })
            .collect()
    }
}

impl Link {
    /// The type queries name: the shared type, or `rel_type`.
    pub fn public_type(&self) -> &str {
        self.public.as_deref().unwrap_or(&self.rel_type)
    }

    /// Property name to the fragment mapping's column: typed and constant ones computed.
    fn mapped_properties(&self) -> BTreeMap<String, String> {
        let mut out: BTreeMap<String, String> = self
            .properties
            .iter()
            .map(|(p, c)| (p.clone(), c.mapped()))
            .collect();
        for (p, v) in &self.constants {
            out.insert(p.clone(), crate::mapping::const_column(v));
        }
        // A shared type's relationship carries what a stored one does: its key columns are its
        // identity, not properties (a NULL constant stops them being added as such).
        if self.public.is_some() {
            for k in &self.key {
                out.entry(k.clone())
                    .or_insert_with(|| crate::mapping::const_column(&serde_json::Value::Null));
            }
        }
        out
    }

    /// The stored property the stored end is matched by; `None`: `entity_id`.
    pub fn stored_property(&self) -> Option<&str> {
        self.stored_key
            .as_ref()
            .map(|k| k.property.as_str())
            .filter(|p| *p != "entity_id")
    }

    /// The stored endpoint is the source (`true`) or the target, given the attached mapping.
    pub fn stored_is_source(&self, mapping: &VirtualMapping) -> bool {
        mapping.vertex(&self.source.label).is_none()
    }
    pub fn stored(&self, mapping: &VirtualMapping) -> &Endpoint {
        if self.stored_is_source(mapping) {
            &self.source
        } else {
            &self.target
        }
    }
    pub fn virtual_end(&self, mapping: &VirtualMapping) -> &Endpoint {
        if self.stored_is_source(mapping) {
            &self.target
        } else {
            &self.source
        }
    }
}

fn err<T>(m: impl Into<String>) -> Result<T, MappingError> {
    Err(MappingError(m.into()))
}

fn ident(what: &str, s: &str) -> Result<(), MappingError> {
    let ok = s
        .chars()
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && s.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
    if ok {
        Ok(())
    } else {
        err(format!("{what} \"{s}\" must be an identifier"))
    }
}

impl HybridDefinition {
    /// Parses a definition. A link type that several links have, or a link with
    /// `constants` (a timeline link), is shared: it may also be a stored type, and each such
    /// link gets an internal name, `<type>__<n>`, while queries and results use the type.
    pub fn from_json(text: &str) -> Result<Self, MappingError> {
        let mut def: Self = serde_json::from_str(text).map_err(|e| MappingError(e.to_string()))?;
        let mut count: BTreeMap<String, usize> = BTreeMap::new();
        for l in &def.links {
            *count.entry(l.rel_type.clone()).or_default() += 1;
        }
        let mut seen: BTreeMap<String, usize> = BTreeMap::new();
        for l in &mut def.links {
            if count[&l.rel_type] > 1 || !l.constants.is_empty() {
                let n = seen.entry(l.rel_type.clone()).or_default();
                *n += 1;
                let internal = format!("{}__{n}", l.rel_type);
                l.public = Some(std::mem::replace(&mut l.rel_type, internal));
            }
        }
        Ok(def)
    }

    /// The definition as written: shared link types under their own name.
    pub fn public(&self) -> Self {
        let mut def = self.clone();
        for l in &mut def.links {
            if let Some(p) = l.public.take() {
                l.rel_type = p;
            }
        }
        def
    }

    /// Checks the definition against the attached mappings (by graph name) and the stored
    /// graph's labels and relationship types: one label, one backing, across every attached
    /// graph; each link has exactly one stored endpoint, of one column.
    pub fn validate(
        &self,
        mappings: &BTreeMap<String, VirtualMapping>,
        stored_labels: &BTreeSet<String>,
        stored_types: &BTreeSet<String>,
    ) -> Result<(), MappingError> {
        if self.version != "1" {
            return err(format!(
                "unsupported hybrid definition version {}",
                self.version
            ));
        }
        if self.attach.is_empty() {
            return err("attach at least one virtual graph");
        }
        // Per label and per relationship type, the attached graph that declares it; a name
        // belongs to one attached graph whatever its kind (and is never both a stored name and
        // an attached one).
        let mut labels: BTreeMap<&str, &str> = BTreeMap::new();
        let mut types: BTreeMap<&str, &str> = BTreeMap::new();
        let stored_name = |n: &String| stored_labels.contains(n) || stored_types.contains(n);
        for (i, graph) in self.attach.iter().enumerate() {
            if self.attach[..i].contains(graph) {
                return err(format!("virtual graph {graph} is attached twice"));
            }
            let Some(mapping) = mappings.get(graph) else {
                return err(format!("virtual graph {graph} is not defined"));
            };
            for v in &mapping.nodes {
                if stored_name(&v.label) {
                    return err(format!(
                        "label {} is both stored and in virtual graph {graph}",
                        v.label
                    ));
                }
                if let Some(other) = labels.insert(&v.label, graph) {
                    return err(format!(
                        "label {} is in virtual graphs {other} and {graph}",
                        v.label
                    ));
                }
                if let Some(other) = types.get(v.label.as_str()).filter(|g| **g != graph) {
                    return err(format!(
                        "{} is a label in virtual graph {graph} and a relationship type in {other}",
                        v.label
                    ));
                }
            }
            for e in &mapping.edges {
                if stored_name(&e.rel_type) {
                    return err(format!(
                        "relationship type {} is both stored and in virtual graph {graph}",
                        e.rel_type
                    ));
                }
                if let Some(other) = labels.get(e.rel_type.as_str()).filter(|g| **g != graph) {
                    return err(format!(
                        "{} is a relationship type in virtual graph {graph} and a label in {other}",
                        e.rel_type
                    ));
                }
                if let Some(other) = types.insert(&e.rel_type, graph) {
                    if other != graph {
                        return err(format!(
                            "relationship type {} is in virtual graphs {other} and {graph}",
                            e.rel_type
                        ));
                    }
                }
            }
        }
        let mut seen = BTreeSet::new();
        for l in &self.links {
            ident("link type", &l.rel_type)?;
            if !seen.insert(&l.rel_type)
                || types.contains_key(l.rel_type.as_str())
                || labels.contains_key(l.rel_type.as_str())
                || stored_types.contains(&l.rel_type)
                || stored_labels.contains(&l.rel_type)
            {
                return err(format!(
                    "link type {} collides with another name",
                    l.rel_type
                ));
            }
            let Some(mapping) = mappings
                .get(&l.graph)
                .filter(|_| self.attach.contains(&l.graph))
            else {
                return err(format!(
                    "link {} names virtual graph {}, which is not attached",
                    l.rel_type, l.graph
                ));
            };
            if l.table.is_empty() || l.key.is_empty() {
                return err(format!("link {} needs a table and a key", l.rel_type));
            }
            for c in l
                .key
                .iter()
                .chain(&l.source.columns)
                .chain(&l.target.columns)
                .map(String::as_str)
                .chain(l.properties.values().map(LinkProperty::column))
            {
                if c.is_empty() {
                    return err(format!("link {} has an empty column name", l.rel_type));
                }
            }
            for p in l.properties.keys() {
                ident("property", p)?;
            }
            for (p, v) in &l.constants {
                ident("constant", p)?;
                if l.properties.contains_key(p) {
                    return err(format!(
                        "link {}: {p} is both a property and a constant",
                        l.public_type()
                    ));
                }
                if !(v.is_string() || v.is_number() || v.is_boolean()) {
                    return err(format!(
                        "link {}: constant {p} must be a string, a number or a boolean",
                        l.public_type()
                    ));
                }
            }
            if let Some(p) = &l.public {
                ident("link type", p)?;
                if types.contains_key(p.as_str())
                    || labels.contains_key(p.as_str())
                    || stored_labels.contains(p)
                    || self
                        .links
                        .iter()
                        .any(|o| o.public.is_none() && &o.rel_type == p)
                {
                    return err(format!("link type {p} collides with another name"));
                }
            }
            let virtual_ends = [&l.source, &l.target]
                .iter()
                .filter(|e| mapping.vertex(&e.label).is_some())
                .count();
            let stored_ends = [&l.source, &l.target]
                .iter()
                .filter(|e| stored_labels.contains(&e.label))
                .count();
            if virtual_ends != 1 || stored_ends != 1 {
                return err(format!(
                    "link {} needs exactly one stored and one virtual endpoint",
                    l.rel_type
                ));
            }
            let virtual_end = l.virtual_end(mapping);
            let vertex = mapping.vertex(&virtual_end.label).expect("counted above");
            if virtual_end.columns.len() != vertex.key.len() {
                return err(format!(
                    "link {}: {} has a key of {} columns",
                    l.rel_type,
                    vertex.label,
                    vertex.key.len()
                ));
            }
            if l.stored(mapping).columns.len() != 1 {
                return err(format!(
                    "link {}: the stored endpoint is one column (its entity_id or stored_key property)",
                    l.rel_type
                ));
            }
            if let Some(k) = &l.stored_key {
                ident("stored_key property", &k.property)?;
                let distinct: BTreeSet<_> = k.normalize.iter().collect();
                if distinct.len() != k.normalize.len() {
                    return err(format!("link {}: a normalizer is listed twice", l.rel_type));
                }
            }
        }
        Ok(())
    }

    /// Checks each link's `stored_key` against the stored catalog (`node_type` by label): the
    /// property is declared on the stored label or has an online index (exactly; a name that differs only in case is
    /// refused, and named), it has an online index (each row's lookup uses it), and a
    /// normalizer is only on a text property. Attach runs it; a query whose index went away
    /// fails instead of scanning.
    pub fn validate_stored_keys(
        &self,
        mappings: &BTreeMap<String, VirtualMapping>,
        node_type: &dyn Fn(&str) -> Option<brainwire_core::schema::NodeType>,
    ) -> Result<(), MappingError> {
        use brainwire_core::schema::ScalarType;
        for l in &self.links {
            let (Some(k), Some(mapping)) = (&l.stored_key, mappings.get(&l.graph)) else {
                continue;
            };
            let label = &l.stored(mapping).label;
            let Some(ty) = node_type(label) else {
                return err(format!(
                    "link {}: stored label {label} does not exist",
                    l.rel_type
                ));
            };
            if k.property == "entity_id" {
                continue;
            }
            let Some(column) = ty.columns.iter().find(|c| c.name == k.property) else {
                // Written without being declared (`db.createLabel`): an online index on
                // (label, property) is enough. Its type is unknown, so a normalizer passes.
                if ty.index_online(&k.property) {
                    continue;
                }
                let near: Vec<&str> = ty
                    .columns
                    .iter()
                    .filter(|c| c.name.eq_ignore_ascii_case(&k.property))
                    .map(|c| c.name.as_str())
                    .collect();
                return err(match near.as_slice() {
                    [] => format!(
                        "link {}: stored label {label} has no property {}",
                        l.rel_type, k.property
                    ),
                    [one] => format!(
                        "link {}: stored label {label} has no property {} (did you mean {one}?)",
                        l.rel_type, k.property
                    ),
                    many => format!(
                        "link {}: property {} of stored label {label} is ambiguous ({})",
                        l.rel_type,
                        k.property,
                        many.join(", ")
                    ),
                });
            };
            if let Some(t @ (ScalarType::Float | ScalarType::Boolean)) = column.property_type {
                return err(format!(
                    "link {}: a link matches a string or an integer property; {label}.{} is {}",
                    l.rel_type,
                    k.property,
                    t.name()
                ));
            }
            if !k.normalize.is_empty()
                && column
                    .property_type
                    .is_some_and(|t| t != ScalarType::String)
            {
                return err(format!(
                    "link {}: a normalizer needs a string property; {label}.{} is {}",
                    l.rel_type,
                    k.property,
                    column.property_type.map_or("", |t| t.name())
                ));
            }
            if !ty.index_online(&k.property) {
                return err(format!(
                    "link {}: {label}.{} has no online index; create one first \
                     (CREATE INDEX FOR (n:{label}) ON (n.{}), or the ontology's indexed_fields)",
                    l.rel_type, k.property, k.property
                ));
            }
        }
        Ok(())
    }

    /// Names both the stored catalog and an attachment use (a stored label or type added
    /// after attach): neither side may win silently.
    pub fn clashes(
        &self,
        mappings: &BTreeMap<String, VirtualMapping>,
        stored_labels: &BTreeSet<String>,
        stored_types: &BTreeSet<String>,
    ) -> BTreeSet<String> {
        let stored = |n: &String| stored_labels.contains(n) || stored_types.contains(n);
        self.attach
            .iter()
            .filter_map(|g| mappings.get(g))
            .flat_map(|m| {
                m.nodes
                    .iter()
                    .map(|n| &n.label)
                    .chain(m.edges.iter().map(|e| &e.rel_type))
            })
            .chain(self.links.iter().map(|l| &l.rel_type))
            .filter(|n| stored(n))
            .cloned()
            .collect()
    }

    /// Attached graph `graph`'s mapping plus its links as edges and each stored endpoint label
    /// as a pseudo vertex ([`STORED_TABLE`]): what a fragment translates against. `only`
    /// keeps the links whose type it holds (all of them when `None`).
    pub fn fragment_mapping(
        &self,
        graph: &str,
        mapping: &VirtualMapping,
        only: Option<&BTreeSet<String>>,
    ) -> VirtualMapping {
        let links = self
            .links
            .iter()
            .filter(|l| l.graph == graph && only.is_none_or(|o| o.contains(&l.rel_type)));
        with_links(mapping, links)
    }
}

/// `mapping` with `links` as edges, each stored endpoint label a pseudo vertex.
fn with_links<'l>(
    mapping: &VirtualMapping,
    links: impl Iterator<Item = &'l Link>,
) -> VirtualMapping {
    let mut m = mapping.clone();
    for l in links {
        let stored = l.stored(mapping);
        if m.vertex(&stored.label).is_none() {
            m.nodes.push(VertexTable {
                label: stored.label.clone(),
                table: STORED_TABLE.into(),
                key: vec!["bw:key".into()],
                properties: BTreeMap::new(),
                acl: None,
            });
        }
        m.edges.push(crate::mapping::EdgeTable {
            rel_type: l.rel_type.clone(),
            table: l.table.clone(),
            key: l.key.clone(),
            source: l.source.clone(),
            target: l.target.clone(),
            properties: l.mapped_properties(),
            sources: l.sources.clone(),
        });
    }
    m
}

pub fn definitions_dir(data_dir: &Path) -> PathBuf {
    data_dir.join(".hybrid")
}

fn io(e: std::io::Error) -> MappingError {
    MappingError(e.to_string())
}

fn path_of(data_dir: &Path, name: &str) -> Result<PathBuf, MappingError> {
    let valid = !name.is_empty()
        && name.len() <= 128
        && name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-');
    if !valid {
        return err(format!(
            "graph name \"{name}\" must be 1-128 characters of [A-Za-z0-9_-]"
        ));
    }
    Ok(definitions_dir(data_dir).join(format!("{name}.json")))
}

/// Writes (or replaces) the attachment of stored graph `name`: directory 0700, file 0600.
pub fn save(data_dir: &Path, name: &str, def: &HybridDefinition) -> Result<(), MappingError> {
    let target = path_of(data_dir, name)?;
    let dir = definitions_dir(data_dir);
    fs::create_dir_all(&dir).map_err(io)?;
    let json = serde_json::to_vec_pretty(&def.public()).map_err(|e| MappingError(e.to_string()))?;
    let tmp = dir.join(format!(".{name}.tmp"));
    let mut open = fs::OpenOptions::new();
    open.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
        open.mode(0o600);
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).map_err(io)?;
    }
    let mut f = open.open(&tmp).map_err(io)?;
    f.write_all(&json).map_err(io)?;
    f.sync_all().map_err(io)?;
    fs::rename(&tmp, &target).map_err(io)?;
    fs::File::open(&dir).and_then(|d| d.sync_all()).map_err(io)
}

/// The attachment of stored graph `name`, if it has one.
pub fn load(data_dir: &Path, name: &str) -> Result<Option<HybridDefinition>, MappingError> {
    let path = path_of(data_dir, name)?;
    match fs::read_to_string(&path) {
        Ok(text) => HybridDefinition::from_json(&text)
            .map(Some)
            .map_err(|e| MappingError(format!("{}: {e}", path.display()))),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(io(e)),
    }
}

/// Removes the attachment; `false` when there was none.
pub fn remove(data_dir: &Path, name: &str) -> Result<bool, MappingError> {
    match fs::remove_file(path_of(data_dir, name)?) {
        Ok(()) => Ok(true),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(io(e)),
    }
}

#[cfg(feature = "duckdb-engine")]
pub use runtime::{Attached, AttachmentState, HybridTxn, Opener};

#[cfg(feature = "duckdb-engine")]
mod runtime {
    use super::*;
    use crate::error::VirtualError;
    use crate::graph::{FragmentExtra, VirtualGraph, VirtualTxn};
    use crate::translate::ScalarKind;
    use brainwire_core::acl::ReadVisibility;
    use brainwire_core::value::Value;
    use brainwire_cypher::ast::{Clause, NodePat, Query};
    use brainwire_cypher::exec::hybrid::{
        AttachedSchema, AttachedType, Attachments, ColumnKind, FragmentControl, FragmentExplain,
        Kept,
    };
    use brainwire_cypher::{ExecError, Out};
    use std::borrow::Cow;
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    /// Opens an attached virtual graph by name: how a part that failed at start is retried.
    pub type Opener = Arc<dyn Fn(&str) -> Result<VirtualGraph, String> + Send + Sync>;

    /// The first retry of a part that failed to open, and the longest wait between retries.
    const RETRY_FIRST: Duration = Duration::from_secs(1);
    const RETRY_MAX: Duration = Duration::from_secs(60);

    /// An attached graph opened, with what its links need.
    struct Open {
        graph: VirtualGraph,
        extra: FragmentExtra,
        /// Per link type: whether its stored-key column is an integer.
        integer_keys: BTreeMap<String, bool>,
    }

    impl Open {
        /// Describes each link table: its stored-key column must be a string or an integer.
        fn new(
            links: &[Link],
            mapping: &VirtualMapping,
            graph: VirtualGraph,
        ) -> Result<Self, MappingError> {
            let mut extra = FragmentExtra::default();
            let mut integer_keys = BTreeMap::new();
            for l in links {
                let cols = graph.describe(&l.table).map_err(|e| {
                    MappingError(format!("link {}: table '{}': {e}", l.rel_type, l.table))
                })?;
                for (p, prop) in &l.properties {
                    let LinkProperty::Typed(TypedColumn {
                        column,
                        kind: Some(PropertyType::DatetimeUtc),
                    }) = prop
                    else {
                        continue;
                    };
                    use crate::duck::ColumnType as T;
                    match cols.iter().find(|(c, _)| c == column).map(|(_, t)| t) {
                        Some(T::Integer | T::Float | T::String | T::Temporal) => {}
                        Some(_) => {
                            return Err(MappingError(format!(
                                "link {}: property {p} is datetime_utc; column '{column}' must be text, a number, a date or a timestamp",
                                l.public_type()
                            )))
                        }
                        None => {
                            return Err(MappingError(format!(
                                "link {}: table '{}' has no column '{column}'",
                                l.public_type(),
                                l.table
                            )))
                        }
                    }
                }
                let stored_col = &l.stored(mapping).columns[0];
                let kind = cols.iter().find(|(c, _)| c == stored_col).ok_or_else(|| {
                    MappingError(format!(
                        "link {}: table '{}' has no column '{stored_col}'",
                        l.rel_type, l.table
                    ))
                })?;
                // A DATE or TIMESTAMP column would fail a batch on a key that is not one.
                let integer = match kind.1.scalar_kind() {
                    _ if kind.1 == crate::duck::ColumnType::Temporal => {
                        return Err(MappingError(format!(
                            "link {}: column '{stored_col}' is a date or time; use a string or an integer",
                            l.rel_type
                        )))
                    }
                    Some(ScalarKind::Integer) => true,
                    Some(ScalarKind::String) => false,
                    _ => {
                        return Err(MappingError(format!(
                            "link {}: column '{stored_col}' must be a string or an integer",
                            l.rel_type
                        )))
                    }
                };
                let functions = l.stored_key.as_ref().map(StoredKey::functions);
                if let Some(f) = functions.filter(|f| !f.is_empty()) {
                    if integer {
                        return Err(MappingError(format!(
                            "link {}: a normalizer needs a text column; '{stored_col}' is an integer",
                            l.rel_type
                        )));
                    }
                    extra.add_normalizer(&l.rel_type, f);
                }
                integer_keys.insert(l.rel_type.clone(), integer);
                extra.add_table(&l.table, &cols);
            }
            Ok(Self {
                graph,
                extra,
                integer_keys,
            })
        }
    }

    enum State {
        Open(Arc<Open>),
        /// `retry`: `None` when reopening cannot help (a name clash, an invalid definition).
        /// `graph`: the graph the server serves already, when only a link table failed.
        Failed {
            why: String,
            retry: Option<Retry>,
            graph: Option<VirtualGraph>,
        },
    }

    /// When a failed part may be reopened, the backoff after the next failed attempt, and
    /// whether an attempt is running (on its own thread, never a query's).
    struct Retry {
        next: Instant,
        wait: Duration,
        opening: bool,
    }

    /// One attached virtual graph.
    struct Part {
        name: String,
        source: &'static str,
        mapping: VirtualMapping,
        /// `mapping` with every link as an edge, without the stored labels they reach: all that
        /// a reader's policy is judged on.
        whole: VirtualMapping,
        links: Vec<Link>,
        labels: BTreeSet<String>,
        types: BTreeMap<String, AttachedType>,
        state: Mutex<State>,
    }

    impl Part {
        fn new(def: &HybridDefinition, name: &str, mapping: &VirtualMapping, state: State) -> Self {
            let links: Vec<Link> = def
                .links
                .iter()
                .filter(|l| l.graph == name)
                .cloned()
                .collect();
            let mut types: BTreeMap<String, AttachedType> = mapping
                .edges
                .iter()
                .map(|e| (e.rel_type.clone(), AttachedType::Virtual))
                .collect();
            for l in &links {
                types.insert(
                    l.rel_type.clone(),
                    AttachedType::Link {
                        stored_label: l.stored(mapping).label.clone(),
                        virtual_label: l.virtual_end(mapping).label.clone(),
                        stored_is_source: l.stored_is_source(mapping),
                        stored_key: l.stored_property().map(str::to_string),
                    },
                );
            }
            let mut whole = with_links(mapping, links.iter());
            whole.nodes.truncate(mapping.nodes.len());
            Self {
                name: name.to_string(),
                source: mapping.source.kind(),
                whole,
                labels: mapping.nodes.iter().map(|n| n.label.clone()).collect(),
                types,
                mapping: mapping.clone(),
                links,
                state: Mutex::new(state),
            }
        }

        /// The first attempt may run at the first query; the backoff starts after it fails.
        fn failed(why: String, retry: bool, graph: Option<VirtualGraph>) -> State {
            State::Failed {
                why,
                retry: retry.then(|| Retry {
                    next: Instant::now(),
                    wait: RETRY_FIRST,
                    opening: false,
                }),
                graph,
            }
        }

        fn state(&self) -> std::sync::MutexGuard<'_, State> {
            self.state.lock().unwrap_or_else(|e| e.into_inner())
        }

        /// The opened graph, or why it is unavailable (for clients). A part that failed to
        /// open starts one attempt on a background thread once its wait has passed; the query
        /// that started it, and every query until it succeeds, fails at once.
        fn open(self: &Arc<Self>, opener: Option<&Opener>) -> Result<Arc<Open>, String> {
            let mut state = self.state();
            let State::Failed { why, retry, graph } = &mut *state else {
                let State::Open(o) = &*state else {
                    unreachable!()
                };
                return Ok(Arc::clone(o));
            };
            let (Some(r), Some(opener)) = (retry.as_mut(), opener) else {
                return Err(why.clone());
            };
            if r.opening {
                return Err(format!("{why}; retrying now"));
            }
            let now = Instant::now();
            if now < r.next {
                let secs = r.next.saturating_duration_since(now).as_secs().max(1);
                return Err(format!("{why}; next retry in {secs}s"));
            }
            r.opening = true;
            let (part, opener, served) = (Arc::clone(self), Arc::clone(opener), graph.clone());
            let spawned = std::thread::Builder::new()
                .name(format!("bw-reopen-{}", self.name))
                .spawn(move || part.attempt(&opener, served));
            if let Err(e) = spawned {
                r.opening = false;
                return Err(format!("{why}; retry not started: {e}"));
            }
            Err(format!("{why}; retrying now"))
        }

        /// One reopening attempt; on failure (a panic included, or `opening` would never clear)
        /// the next waits from now, doubling up to [`RETRY_MAX`].
        fn attempt(&self, opener: &Opener, served: Option<VirtualGraph>) {
            let attempt = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                served
                    .map(Ok)
                    .unwrap_or_else(|| opener(&self.name))
                    .and_then(|graph| {
                        Open::new(&self.links, &self.mapping, graph).map_err(|e| e.to_string())
                    })
            }))
            .unwrap_or_else(|_| Err("the attempt panicked".into()));
            let mut state = self.state();
            match attempt {
                Ok(open) => {
                    eprintln!("attached virtual graph {}: opened on retry", self.name);
                    *state = State::Open(Arc::new(open));
                }
                Err(error) => {
                    eprintln!(
                        "attached virtual graph {}: retry failed: {error}",
                        self.name
                    );
                    if let State::Failed {
                        why,
                        retry: Some(r),
                        ..
                    } = &mut *state
                    {
                        *why = if error.starts_with(crate::credentials::REQUIRED) {
                            error
                        } else {
                            "the source did not open (see the server log)".into()
                        };
                        r.next = Instant::now() + r.wait;
                        r.wait = (r.wait * 2).min(RETRY_MAX);
                        r.opening = false;
                    }
                }
            }
        }

        /// This graph's mapping plus the links `query` names: an untyped hop or unlabeled node
        /// never reaches a link or a stored pseudo vertex it does not name.
        fn fragment_mapping(&self, query: &Query) -> VirtualMapping {
            let (_, types) = brainwire_cypher::exec::hybrid::names(query);
            with_links(
                &self.mapping,
                self.links.iter().filter(|l| types.contains(&l.rel_type)),
            )
        }
    }

    /// The state of one attached graph, for `hgraph status` and the log.
    #[derive(Debug, Clone, PartialEq)]
    pub struct AttachmentState {
        pub graph: String,
        pub source: String,
        /// `Err`: why queries reading it fail, and whether it is retried.
        pub state: Result<(), (String, bool)>,
    }

    /// A stored graph's attachments, shared by its transactions. Each attached graph that
    /// failed to open makes the queries reading it fail with `DatabaseUnavailable` (stored-only
    /// queries and the other attached graphs still run) and is retried on later queries.
    pub struct Attached {
        parts: Vec<Arc<Part>>,
        /// The attached names are unknown (the definition or an attached graph's mapping did
        /// not load): every label and type the stored catalog lacks counts as attached, so
        /// queries naming them fail instead of matching nothing. `(graph, why)`.
        unknown: Option<(String, String)>,
        /// Names the stored catalog took after attach: they count as attached (and fail).
        clashes: BTreeSet<String>,
        opener: Option<Opener>,
    }

    impl Attached {
        /// `mappings` are the attached graphs' mappings (known even when a graph failed to
        /// open), `graphs` the opened graphs or each failure. `Err` when a link table of an
        /// opened graph cannot be described.
        pub fn new(
            def: &HybridDefinition,
            mappings: &BTreeMap<String, VirtualMapping>,
            mut graphs: BTreeMap<String, Result<VirtualGraph, String>>,
        ) -> Result<Self, MappingError> {
            let mut parts = vec![];
            for name in &def.attach {
                let mapping = mappings
                    .get(name)
                    .ok_or_else(|| MappingError(format!("virtual graph {name} is not defined")))?;
                let links: Vec<Link> = def
                    .links
                    .iter()
                    .filter(|l| &l.graph == name)
                    .cloned()
                    .collect();
                let state = match graphs.remove(name) {
                    Some(Ok(graph)) => State::Open(Arc::new(Open::new(&links, mapping, graph)?)),
                    Some(Err(why)) => Part::failed(why, true, None),
                    None => {
                        Part::failed(format!("virtual graph {name} failed to load"), true, None)
                    }
                };
                parts.push(Arc::new(Part::new(def, name, mapping, state)));
            }
            Ok(Self {
                parts,
                unknown: None,
                clashes: BTreeSet::new(),
                opener: None,
            })
        }

        /// An attachment whose names are unknown because its definition or an attached graph's
        /// mapping did not load; `why` says what failed.
        pub fn unavailable(name: &str, why: String) -> Self {
            Self {
                parts: vec![],
                unknown: Some((name.to_string(), why)),
                clashes: BTreeSet::new(),
                opener: None,
            }
        }

        /// The checks the server runs at start, shared with `hgraph status`: names the
        /// stored catalog also holds, the definition against that catalog (when `stored` is
        /// given), and the link tables. `Err` carries the attachment with its failed parts and
        /// the detailed reason of the first (for the log or an operator; the attachment's own
        /// message is shorter).
        #[allow(clippy::result_large_err)]
        pub fn checked(
            def: &HybridDefinition,
            mappings: &BTreeMap<String, VirtualMapping>,
            mut graphs: BTreeMap<String, Result<VirtualGraph, String>>,
            stored: Option<(&BTreeSet<String>, &BTreeSet<String>)>,
        ) -> Result<Self, (Self, String)> {
            let (clashes, invalid) = match stored {
                Some((labels, types)) => (
                    def.clashes(mappings, labels, types),
                    def.validate(mappings, labels, types).err(),
                ),
                None => (BTreeSet::new(), None),
            };
            let fixed = if !clashes.is_empty() {
                Some(format!(
                    "{} named both in the stored graph and in an attached graph; remove the name from one side",
                    clashes.iter().cloned().collect::<Vec<_>>().join(", ")
                ))
            } else {
                invalid.map(|e| format!("the hybrid definition is invalid: {e}"))
            };
            let mut parts = vec![];
            let mut first: Option<String> = None;
            for name in &def.attach {
                let Some(mapping) = mappings.get(name) else {
                    let why = format!("virtual graph {name} is not defined");
                    return Err((Self::unavailable(name, why.clone()), why));
                };
                let links: Vec<Link> = def
                    .links
                    .iter()
                    .filter(|l| &l.graph == name)
                    .cloned()
                    .collect();
                let graph = graphs
                    .remove(name)
                    .unwrap_or_else(|| Err(format!("virtual graph {name} failed to load")));
                let state = match (&fixed, graph) {
                    (Some(why), _) => Part::failed(why.clone(), false, None),
                    (None, Err(why)) => Part::failed(why, true, None),
                    (None, Ok(graph)) => match Open::new(&links, mapping, graph.clone()) {
                        Ok(open) => State::Open(Arc::new(open)),
                        Err(error) => {
                            first.get_or_insert(error.to_string());
                            let why = "a link table cannot be described (see the server log)";
                            // The retry describes the link tables again on the same graph.
                            Part::failed(why.into(), true, Some(graph))
                        }
                    },
                };
                if let State::Failed { why, .. } = &state {
                    first.get_or_insert_with(|| why.clone());
                }
                parts.push(Arc::new(Part::new(def, name, mapping, state)));
            }
            let attached = Self {
                parts,
                unknown: None,
                clashes,
                opener: None,
            };
            match first {
                None => Ok(attached),
                Some(why) => Err((attached, why)),
            }
        }

        /// Marks names the stored catalog also holds; queries naming them fail.
        pub fn with_clashes(mut self, clashes: BTreeSet<String>) -> Self {
            self.clashes = clashes;
            self
        }

        /// How an attached graph that failed to open is reopened on a later query.
        pub fn with_opener(mut self, opener: Opener) -> Self {
            self.opener = Some(opener);
            self
        }

        /// The attached graphs' names.
        pub fn names(&self) -> Vec<String> {
            match &self.unknown {
                Some((name, _)) => vec![name.clone()],
                None => self.parts.iter().map(|p| p.name.clone()).collect(),
            }
        }

        /// Whether every attached graph is open; the first failure otherwise.
        pub fn status(&self) -> Result<(), String> {
            if let Some((_, why)) = &self.unknown {
                return Err(why.clone());
            }
            match self.states().into_iter().find_map(|s| s.state.err()) {
                Some((why, _)) => Err(why),
                None => Ok(()),
            }
        }

        /// Each attached graph's state now.
        pub fn states(&self) -> Vec<AttachmentState> {
            if let Some((graph, why)) = &self.unknown {
                return vec![AttachmentState {
                    graph: graph.clone(),
                    source: String::new(),
                    state: Err((why.clone(), false)),
                }];
            }
            self.parts
                .iter()
                .map(|p| AttachmentState {
                    graph: p.name.clone(),
                    source: p.source.to_string(),
                    state: match &*p.state() {
                        State::Open(_) => Ok(()),
                        State::Failed { why, retry, .. } => Err((why.clone(), retry.is_some())),
                    },
                })
                .collect()
        }

        /// A transaction's view: pins each source the first time a query reads it.
        /// `allowed`: the reader has read access to every attached graph's name.
        pub fn begin(
            self: &Arc<Self>,
            visibility: Option<ReadVisibility>,
            allowed: bool,
        ) -> HybridTxn {
            self.begin_with(visibility, &|_| allowed)
        }

        /// [`Attached::begin`] with read access decided per attached graph name.
        pub fn begin_with(
            self: &Arc<Self>,
            visibility: Option<ReadVisibility>,
            allowed: &dyn Fn(&str) -> bool,
        ) -> HybridTxn {
            // An attached graph cannot apply every policy (see `VirtualMapping::settled`): to such
            // a reader it is one it has no access to, and stored-only queries run.
            let hard = visibility.as_ref().filter(|v| v.needs_recorded_writers());
            let allowed = self
                .parts
                .iter()
                .map(|p| allowed(&p.name) && hard.is_none_or(|v| p.whole.settled(v).is_some()))
                .collect();
            HybridTxn {
                attached: Arc::clone(self),
                visibility,
                allowed,
                txns: self.parts.iter().map(|_| None).collect(),
            }
        }

        fn part_of(&self, name: &str) -> Option<usize> {
            self.parts
                .iter()
                .position(|p| p.labels.contains(name) || p.types.contains_key(name))
        }
    }

    pub struct HybridTxn {
        attached: Arc<Attached>,
        visibility: Option<ReadVisibility>,
        /// Per attached graph: the reader may read it.
        allowed: Vec<bool>,
        /// Per attached graph, pinned at first use and held until the transaction ends.
        txns: Vec<Option<(Arc<Open>, VirtualTxn)>>,
    }

    fn unavailable(graph: &str, source: &str, why: impl std::fmt::Display) -> ExecError {
        let why = why.to_string();
        if why.starts_with(crate::credentials::REQUIRED) {
            return ExecError::External {
                code: crate::credentials::UNAVAILABLE,
                message: why,
            };
        }
        let source = if source.is_empty() {
            String::new()
        } else {
            format!(" ({source} source)")
        };
        ExecError::External {
            code: "Neo.TransientError.General.DatabaseUnavailable",
            message: format!("attached virtual graph '{graph}'{source} is unavailable: {why}"),
        }
    }

    pub(crate) fn exec(e: VirtualError) -> ExecError {
        match e {
            VirtualError::Memory(e) | VirtualError::Procedure(e) => e,
            VirtualError::TimedOut | VirtualError::Cancelled => ExecError::TimedOut,
            e => ExecError::External {
                code: e.code(),
                message: e.to_string(),
            },
        }
    }

    /// The fragment mapping with each projected label's and type's properties cut to what the
    /// plan reads: the SQL returns no other column.
    fn project<'m>(mapping: &'m VirtualMapping, projection: &Kept) -> Cow<'m, VirtualMapping> {
        if projection.is_empty() {
            return Cow::Borrowed(mapping);
        }
        let mut m = mapping.clone();
        for n in &mut m.nodes {
            if let Some(keep) = projection.get(&n.label) {
                n.properties.retain(|p, _| keep.contains(p));
            }
        }
        for e in &mut m.edges {
            if let Some(keep) = projection.get(&e.rel_type) {
                // A `datetime_utc` property also decides which rows are relationships, and an
                // entry named as a key column keeps the column from being added as a property.
                let key = &e.key;
                e.properties.retain(|p, c| {
                    keep.contains(p)
                        || key.contains(p)
                        || matches!(
                            crate::mapping::computed(c),
                            Some(crate::mapping::Computed::Utc(_))
                        )
                });
            }
        }
        Cow::Owned(m)
    }

    /// Whether the stored-key column of the link a fragment reads (if any) is an integer.
    /// Whether the link reaching the stored endpoint `boundary` (any link when `None`) keys
    /// it by an integer column.
    fn integer_key(open: &Open, query: &Query, boundary: Option<&str>) -> bool {
        query
            .clauses
            .iter()
            .filter_map(|c| match c {
                Clause::Match { patterns, .. } => Some(patterns),
                _ => None,
            })
            .flatten()
            .flat_map(|p| {
                let nodes: Vec<&NodePat> = std::iter::once(&p.start)
                    .chain(p.hops.iter().map(|(_, n)| n))
                    .collect();
                p.hops.iter().enumerate().filter_map(move |(i, (r, _))| {
                    let ends = [nodes[i], nodes[i + 1]];
                    boundary
                        .is_none_or(|b| ends.iter().any(|n| n.var.as_deref() == Some(b)))
                        .then_some(r)
                })
            })
            .flat_map(|r| r.types.iter())
            .find_map(|t| open.integer_keys.get(t).copied())
            .unwrap_or(false)
    }

    impl HybridTxn {
        /// Attached graph `g`, pinned: its grant first (a reader without it learns nothing
        /// about its state), then its state (retried when it failed to open).
        fn txn(&mut self, g: usize) -> Result<(&Open, &mut VirtualTxn), ExecError> {
            let a = Arc::clone(&self.attached);
            if let Some((name, why)) = &a.unknown {
                // An unreadable definition has no graph name to grant.
                return Err(unavailable(name, "", why));
            }
            let part = a
                .parts
                .get(g)
                .ok_or_else(|| ExecError::Semantic(format!("no attached graph {g}")))?
                .clone();
            if !self.allowed[g] {
                return Err(ExecError::Forbidden(
                    "no read access to the attached virtual graph",
                ));
            }
            if self.txns[g].is_none() {
                let open = part
                    .open(a.opener.as_ref())
                    .map_err(|why| unavailable(&part.name, part.source, why))?;
                let txn = open
                    .graph
                    .begin(self.visibility.as_ref())
                    .map_err(|e| unavailable(&part.name, part.source, e))?;
                self.txns[g] = Some((open, txn));
            }
            let (open, txn) = self.txns[g].as_mut().expect("pinned above");
            Ok((&**open, txn))
        }

        /// The attached graph a whole query reads: the owner of the first name it names.
        fn graph_of(&self, query: &Query) -> usize {
            let (labels, types) = brainwire_cypher::exec::hybrid::names(query);
            labels
                .iter()
                .chain(&types)
                .find_map(|n| self.attached.part_of(n))
                .unwrap_or(0)
        }
    }

    impl Attachments for HybridTxn {
        fn graph(&self) -> &str {
            self.graph_name(0)
        }
        fn graphs(&self) -> usize {
            self.attached.parts.len().max(1)
        }
        fn graph_name(&self, graph: usize) -> &str {
            match (&self.attached.unknown, self.attached.parts.get(graph)) {
                (Some((name, _)), _) => name,
                (None, Some(p)) => &p.name,
                (None, None) => "",
            }
        }
        fn owner(&self, name: &str) -> Option<usize> {
            if self.attached.unknown.is_some() {
                return Some(0);
            }
            self.attached.part_of(name)
        }
        fn link_types(&self) -> Vec<String> {
            self.attached
                .parts
                .iter()
                .flat_map(|p| p.links.iter().map(|l| l.rel_type.clone()))
                .collect()
        }
        fn shared_types(&self) -> BTreeMap<String, Vec<String>> {
            let mut out: BTreeMap<String, Vec<String>> = BTreeMap::new();
            for l in self.attached.parts.iter().flat_map(|p| &p.links) {
                if let Some(p) = &l.public {
                    out.entry(p.clone()).or_default().push(l.rel_type.clone());
                }
            }
            out
        }
        fn names_unknown(&self) -> bool {
            self.attached.unknown.is_some()
        }
        fn readable(&self, graph: usize) -> bool {
            self.allowed.get(graph).copied().unwrap_or(true)
        }
        fn labels(&self, graph: usize) -> Vec<String> {
            self.attached
                .parts
                .get(graph)
                .map(|p| p.labels.iter().cloned().collect())
                .unwrap_or_default()
        }
        fn schema(&self, graph: usize) -> Option<AttachedSchema> {
            let p = self.attached.parts.get(graph)?;
            let props = |m: &BTreeMap<String, String>, key: &[String]| {
                crate::discovery::properties(m, key)
                    .into_iter()
                    .map(|(name, _)| name)
                    .collect::<Vec<_>>()
            };
            let nodes = p
                .mapping
                .nodes
                .iter()
                .map(|n| (n.label.clone(), props(&n.properties, &n.key)))
                .collect();
            let edges = p.mapping.edges.iter().map(|e| {
                (
                    e.rel_type.clone(),
                    e.source.label.clone(),
                    e.target.label.clone(),
                    props(&e.properties, &e.key),
                )
            });
            let links = p.links.iter().map(|l| {
                let names = l.properties.keys().chain(l.constants.keys());
                (
                    l.public.clone().unwrap_or_else(|| l.rel_type.clone()),
                    l.source.label.clone(),
                    l.target.label.clone(),
                    names
                        .cloned()
                        .collect::<BTreeSet<_>>()
                        .into_iter()
                        .collect(),
                )
            });
            Some(AttachedSchema {
                source: p.source.to_string(),
                nodes,
                relationships: edges.chain(links).collect(),
            })
        }
        fn virtual_types(&self, graph: usize) -> Vec<String> {
            let Some(p) = self.attached.parts.get(graph) else {
                return vec![];
            };
            let types: BTreeSet<String> =
                p.mapping.edges.iter().map(|e| e.rel_type.clone()).collect();
            types.into_iter().collect()
        }
        fn has_label(&self, label: &str) -> bool {
            self.attached.unknown.is_some()
                || self.attached.parts.iter().any(|p| p.labels.contains(label))
        }
        fn rel_type(&self, rel_type: &str) -> Option<AttachedType> {
            match self
                .attached
                .parts
                .iter()
                .find_map(|p| p.types.get(rel_type))
            {
                Some(t) => Some(t.clone()),
                None => self
                    .attached
                    .unknown
                    .is_some()
                    .then_some(AttachedType::Virtual),
            }
        }
        fn check(&mut self) -> Result<(), ExecError> {
            for g in 0..self.graphs() {
                self.txn(g)?;
            }
            Ok(())
        }
        fn check_graph(&mut self, graph: usize) -> Result<(), ExecError> {
            self.txn(graph).map(|_| ())
        }
        fn clashes(&self, name: &str) -> bool {
            self.attached.clashes.contains(name)
        }
        fn aggregates_whole(&self, graph: usize) -> bool {
            self.attached
                .parts
                .get(graph)
                .is_some_and(|p| matches!(p.source, "redshift" | "databricks"))
        }
        fn column_kind(&self, name: &str, property: &str) -> ColumnKind {
            let Some(part) = self.attached.part_of(name).map(|g| &self.attached.parts[g]) else {
                return ColumnKind::Other;
            };
            let open = match &*part.state() {
                State::Open(o) => Arc::clone(o),
                State::Failed { .. } => return ColumnKind::Other,
            };
            let m = &part.mapping;
            let link = part.links.iter().find(|l| l.rel_type == name);
            let (table, column) = match (m.vertex(name), m.edge(name), link) {
                (Some(v), _, _) => (&v.table, v.properties.get(property)),
                (None, Some(e), _) => (&e.table, e.properties.get(property)),
                (None, None, Some(l)) => (
                    &l.table,
                    match l.properties.get(property) {
                        Some(LinkProperty::Column(c)) => Some(c),
                        _ => None,
                    },
                ),
                _ => return ColumnKind::Other,
            };
            let Some(column) = column else {
                return ColumnKind::Other;
            };
            match open
                .graph
                .column_kind(table, column)
                .or_else(|| open.extra.column_kind(table, column))
            {
                Some(ScalarKind::Integer | ScalarKind::Float) => ColumnKind::Number,
                Some(ScalarKind::String) => ColumnKind::Text,
                Some(ScalarKind::Boolean) => ColumnKind::Boolean,
                _ => ColumnKind::Other,
            }
        }
        fn fragment(
            &mut self,
            graph: usize,
            query: &Query,
            params: &BTreeMap<String, Value>,
            boundary: Option<&str>,
            keys: Option<&[String]>,
            projection: &Kept,
            control: &FragmentControl<'_>,
            row: &mut dyn FnMut(Vec<Out>) -> Result<bool, ExecError>,
        ) -> Result<(), ExecError> {
            let attached = Arc::clone(&self.attached);
            let (open, txn) = self.txn(graph)?;
            let integer = integer_key(open, query, boundary);
            let full = attached.parts[graph].fragment_mapping(query);
            let mapping = project(&full, projection);
            let mut failed = None;
            let result = txn.run_mapped(
                &mapping,
                &open.extra,
                query,
                params,
                keys.map(|k| (k, integer, boundary)),
                control,
                &mut |_| true,
                &mut |out| match row(out) {
                    Ok(more) => Ok(more),
                    Err(e) => {
                        failed = Some(e);
                        Err(VirtualError::Cancelled)
                    }
                },
            );
            match (result, failed) {
                (_, Some(e)) => Err(e),
                (Ok(_), None) => Ok(()),
                (Err(e), None) => Err(exec(e)),
            }
        }
        fn whole(
            &mut self,
            query: &Query,
            params: &BTreeMap<String, Value>,
            control: &FragmentControl<'_>,
            fields: &mut dyn FnMut(&[String]) -> bool,
            row: &mut dyn FnMut(Vec<Out>) -> Result<bool, ExecError>,
        ) -> Result<(), ExecError> {
            let g = self.graph_of(query);
            let (open, txn) = self.txn(g)?;
            let mapping = open.graph.mapping().clone();
            let mut failed = None;
            let result = txn.run_mapped(
                &mapping,
                // Run whole, single-table aggregates reach the warehouse as on the graph.
                &FragmentExtra::whole(),
                query,
                params,
                None,
                control,
                fields,
                &mut |out| match row(out) {
                    Ok(more) => Ok(more),
                    Err(e) => {
                        failed = Some(e);
                        Err(VirtualError::Cancelled)
                    }
                },
            );
            match (result, failed) {
                (_, Some(e)) => Err(e),
                (Ok(_), None) => Ok(()),
                (Err(e), None) => Err(exec(e)),
            }
        }
        fn explain(
            &mut self,
            graph: usize,
            query: &Query,
            params: &BTreeMap<String, Value>,
            boundary: Option<&str>,
            keyed: bool,
            projection: &Kept,
        ) -> Result<FragmentExplain, ExecError> {
            let attached = Arc::clone(&self.attached);
            let (open, txn) = self.txn(graph)?;
            let integer = integer_key(open, query, boundary);
            let full = attached.parts[graph].fragment_mapping(query);
            let mapping = project(&full, projection);
            let (source, snapshot, sql) = txn
                .explain_mapped(
                    &mapping,
                    &open.extra,
                    query,
                    params,
                    boundary.filter(|_| keyed),
                    integer,
                )
                .map_err(exec)?;
            Ok(FragmentExplain {
                source,
                snapshot,
                sql,
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mapping() -> VirtualMapping {
        VirtualMapping::from_json(
            r#"{"version":"1","source":{"kind":"duckdb","path":"x.duckdb"},
                "nodes":[{"label":"Order","table":"orders","key":["order_id"]}]}"#,
        )
        .unwrap()
    }

    fn def(links: &str) -> HybridDefinition {
        HybridDefinition::from_json(&format!(
            r#"{{"version":"1","attach":["lake"],"links":[{links}]}}"#
        ))
        .unwrap()
    }

    #[test]
    fn a_link_needs_exactly_one_stored_endpoint() {
        let stored: BTreeSet<String> = ["Customer".to_string()].into();
        let none = BTreeSet::new();
        let ok = def(
            r#"{"type":"PLACED_BY","virtual":"lake","table":"orders","key":["order_id"],
                "source":{"label":"Order","columns":["order_id"]},
                "target":{"label":"Customer","columns":["customer_id"]}}"#,
        );
        let mappings = |m: VirtualMapping| BTreeMap::from([("lake".to_string(), m)]);
        ok.validate(&mappings(mapping()), &stored, &none).unwrap();
        assert!(!ok.links[0].stored_is_source(&mapping()));
        let both_virtual = def(
            r#"{"type":"SELF","virtual":"lake","table":"orders","key":["order_id"],
                "source":{"label":"Order","columns":["order_id"]},
                "target":{"label":"Order","columns":["order_id"]}}"#,
        );
        assert!(both_virtual
            .validate(&mappings(mapping()), &stored, &none)
            .is_err());
        let collides: BTreeSet<String> = ["Order".to_string(), "Customer".to_string()].into();
        assert!(ok.validate(&mappings(mapping()), &collides, &none).is_err());
        let fragment = ok.fragment_mapping("lake", &mapping(), None);
        assert_eq!(fragment.vertex("Customer").unwrap().table, STORED_TABLE);
        assert!(fragment.edge("PLACED_BY").is_some());
    }

    /// Timeline links share their type with each other and with a stored type; the written
    /// definition keeps the public names.
    #[test]
    fn links_with_constants_share_their_type() {
        let stored: BTreeSet<String> = ["Customer".to_string()].into();
        let types: BTreeSet<String> = ["HAD_EVENT".to_string()].into();
        let link = |event: &str, extra: &str| {
            format!(
                r#"{{"type":"HAD_EVENT","virtual":"lake","table":"orders","key":["order_id"],
                    "source":{{"label":"Customer","columns":["customer_id"]}},
                    "target":{{"label":"Order","columns":["order_id"]}},
                    "constants":{{"event_type":"{event}"{extra}}},
                    "properties":{{"at":{{"column":"placed_at","type":"datetime_utc"}}}}}}"#
            )
        };
        let d = def(&format!("{},{}", link("placed", ""), link("shipped", "")));
        let mappings = BTreeMap::from([("lake".to_string(), mapping())]);
        d.validate(&mappings, &stored, &types).unwrap();
        let names: Vec<_> = d
            .links
            .iter()
            .map(|l| (l.rel_type.as_str(), l.public_type()))
            .collect();
        assert_eq!(
            names,
            [("HAD_EVENT__1", "HAD_EVENT"), ("HAD_EVENT__2", "HAD_EVENT")]
        );
        let written = serde_json::to_string(&d.public()).unwrap();
        assert!(
            !written.contains("__") && written.contains("datetime_utc"),
            "{written}"
        );
        // A constant may not repeat a property, nor be a list.
        for bad in [link("x", r#","at":"y""#), link("x", r#","k":[1]"#)] {
            assert!(
                def(&bad).validate(&mappings, &stored, &types).is_err(),
                "{bad}"
            );
        }
    }

    #[test]
    fn names_of_several_attached_graphs_never_collide() {
        let lake = mapping();
        let desk = VirtualMapping::from_json(
            r#"{"version":"1","source":{"kind":"duckdb","path":"y.duckdb"},
                "nodes":[{"label":"Ticket","table":"tickets","key":["ticket_id"]}]}"#,
        )
        .unwrap();
        let dup = VirtualMapping::from_json(
            r#"{"version":"1","source":{"kind":"duckdb","path":"z.duckdb"},
                "nodes":[{"label":"Order","table":"o2","key":["id"]}]}"#,
        )
        .unwrap();
        let stored: BTreeSet<String> = ["Customer".to_string()].into();
        let none = BTreeSet::new();
        let two = |second: &str| {
            HybridDefinition::from_json(&format!(
                r#"{{"version":"1","attach":["lake","{second}"],"links":[
                    {{"type":"PLACED_BY","virtual":"lake","table":"orders","key":["order_id"],
                      "source":{{"label":"Order","columns":["order_id"]}},
                      "target":{{"label":"Customer","columns":["customer_id"]}}}},
                    {{"type":"FILED_BY","virtual":"{second}","table":"tickets","key":["ticket_id"],
                      "source":{{"label":"Ticket","columns":["ticket_id"]}},
                      "target":{{"label":"Customer","columns":["customer_id"]}}}}]}}"#
            ))
            .unwrap()
        };
        let mappings: BTreeMap<String, VirtualMapping> = [
            ("lake".to_string(), lake.clone()),
            ("desk".to_string(), desk),
            ("dup".to_string(), dup),
        ]
        .into();
        two("desk").validate(&mappings, &stored, &none).unwrap();
        let e = two("dup").validate(&mappings, &stored, &none).unwrap_err();
        assert!(
            e.0.contains("label Order is in virtual graphs lake and dup"),
            "{e:?}"
        );
        // A link names an attached graph, and a graph is attached once.
        let mut stray = two("desk");
        stray.links[1].graph = "lake".into();
        assert!(stray.validate(&mappings, &stored, &none).is_err());
        let mut twice = two("desk");
        twice.attach.push("lake".into());
        let e = twice.validate(&mappings, &stored, &none).unwrap_err();
        assert!(e.0.contains("attached twice"), "{e:?}");
        // A name is a label in one place and a relationship type in another: refused, in
        // either direction, also against the stored catalog.
        let typed = VirtualMapping::from_json(
            r#"{"version":"1","source":{"kind":"duckdb","path":"w.duckdb"},
                "nodes":[{"label":"Ticket","table":"tickets","key":["ticket_id"]}],
                "edges":[{"type":"Order","table":"t2","key":["k"],
                  "source":{"label":"Ticket","columns":["a"]},"target":{"label":"Ticket","columns":["b"]}}]}"#,
        )
        .unwrap();
        let mut kinds = mappings.clone();
        kinds.insert("desk".into(), typed);
        let e = two("desk").validate(&kinds, &stored, &none).unwrap_err();
        assert!(e.0.contains("Order"), "{e:?}");
        let stored_type: BTreeSet<String> = ["Ticket".to_string()].into();
        let e = two("desk")
            .validate(&mappings, &stored, &stored_type)
            .unwrap_err();
        assert!(e.0.contains("Ticket"), "{e:?}");
        // Each attached graph's fragment mapping carries only its own links.
        let fragment = two("desk").fragment_mapping("lake", &lake, None);
        assert!(fragment.edge("PLACED_BY").is_some());
        assert!(fragment.edge("FILED_BY").is_none());
    }

    #[test]
    fn a_link_by_property_is_checked_against_the_stored_catalog() {
        let link = |key: &str| {
            def(&format!(
                r#"{{"type":"PLACED_BY","virtual":"lake","table":"orders","key":["order_id"],
                    "source":{{"label":"Order","columns":["order_id"]}},
                    "target":{{"label":"Customer","columns":["email"]}}{key}}}"#
            ))
        };
        let mappings = BTreeMap::from([("lake".to_string(), mapping())]);
        let customer: brainwire_core::schema::NodeType = serde_json::from_str(
            r#"{"id":1,"label":"Customer","identifiers":[],"display_color":null,
                "columns":[{"id":1,"name":"email","property_type":"string"},
                           {"id":2,"name":"ext"},
                           {"id":3,"name":"code","property_type":"integer"},
                           {"id":4,"name":"Mail"},{"id":5,"name":"MAIL"},
                           {"id":6,"name":"phone","property_type":"string"},
                           {"id":7,"name":"score","property_type":"float"}],
                "indexed":["email","ext","code","phone","score"],"populating":["phone"]}"#,
        )
        .unwrap();
        let types = |label: &str| (label == "Customer").then(|| customer.clone());
        let check = |key: &str| {
            let d = link(key);
            d.validate(
                &mappings,
                &["Customer".to_string()].into(),
                &BTreeSet::new(),
            )
            .and_then(|()| d.validate_stored_keys(&mappings, &types))
            .map_err(|e| e.0)
        };
        // entity_id (no stored_key, or named), and indexed properties, with or without a
        // normalizer on a string (or untyped) property.
        check("").unwrap();
        check(r#","stored_key":{"property":"entity_id"}"#).unwrap();
        check(r#","stored_key":{"property":"email","normalize":["lower","trim"]}"#).unwrap();
        check(r#","stored_key":{"property":"ext","normalize":["trim"]}"#).unwrap();
        check(r#","stored_key":{"property":"code"}"#).unwrap();
        let refused = |key: &str, needle: &str| {
            let e = check(key).unwrap_err();
            assert!(e.contains(needle), "{key}: {e}");
        };
        refused(
            r#","stored_key":{"property":"nope"}"#,
            "has no property nope",
        );
        refused(
            r#","stored_key":{"property":"EMAIL"}"#,
            "has no property EMAIL (did you mean email?)",
        );
        refused(
            r#","stored_key":{"property":"mail"}"#,
            "is ambiguous (Mail, MAIL)",
        );
        refused(
            r#","stored_key":{"property":"code","normalize":["lower"]}"#,
            "a normalizer needs a string property",
        );
        refused(r#","stored_key":{"property":"phone"}"#, "no online index");
        refused(
            r#","stored_key":{"property":"score"}"#,
            "Customer.score is float",
        );
        refused(
            r#","stored_key":{"property":"email","normalize":["lower","lower"]}"#,
            "listed twice",
        );
        refused(
            r#","stored_key":{"property":"e-mail"}"#,
            "must be an identifier",
        );
        // An unknown normalizer, or field, does not parse.
        for bad in [
            r#","stored_key":{"property":"email","normalize":["upper"]}"#,
            r#","stored_key":{"property":"email","case":"lower"}"#,
        ] {
            assert!(HybridDefinition::from_json(&format!(
                r#"{{"version":"1","attach":["lake"],"links":[{{"type":"T","virtual":"lake",
                    "table":"orders","key":["order_id"],
                    "source":{{"label":"Order","columns":["order_id"]}},
                    "target":{{"label":"Customer","columns":["email"]}}{bad}}}]}}"#
            ))
            .is_err());
        }
        // The stored label must exist in the catalog.
        let none = |_: &str| None;
        let d = link(r#","stored_key":{"property":"email"}"#);
        let e = d.validate_stored_keys(&mappings, &none).unwrap_err();
        assert!(
            e.0.contains("stored label Customer does not exist"),
            "{e:?}"
        );
        // Functions, innermost first, whatever the order written.
        let k: StoredKey =
            serde_json::from_str(r#"{"property":"email","normalize":["lower","trim"]}"#).unwrap();
        assert_eq!(k.functions(), ["trim", "lower"]);
        // A definition without stored_key serializes as before.
        assert!(!serde_json::to_string(&link(""))
            .unwrap()
            .contains("stored_key"));
    }

    #[test]
    fn definitions_round_trip_and_detach() {
        let dir = tempfile::tempdir().unwrap();
        let d = def("");
        assert_eq!(load(dir.path(), "crm").unwrap(), None);
        save(dir.path(), "crm", &d).unwrap();
        assert_eq!(load(dir.path(), "crm").unwrap(), Some(d));
        assert!(remove(dir.path(), "crm").unwrap());
        assert!(!remove(dir.path(), "crm").unwrap());
    }
}
