//! Hybrid graphs (docs/design/2026-12-04-hybrid-graphs.md, M1): a stored graph attaches one
//! virtual graph, and links join a stored label to a virtual one by key. The definition lives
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
    /// The attached virtual graphs (M1: exactly one).
    pub attach: Vec<String>,
    #[serde(default)]
    pub links: Vec<Link>,
}

/// A relationship type whose rows are rows of a table of the attached graph, one endpoint of
/// which is a stored label: that endpoint's one column holds the stored node's `entity_id`.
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
    #[serde(default)]
    pub properties: BTreeMap<String, String>,
}

impl Link {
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
    pub fn from_json(text: &str) -> Result<Self, MappingError> {
        serde_json::from_str(text).map_err(|e| MappingError(e.to_string()))
    }

    /// Checks the definition against the attached mapping and the stored graph's labels and
    /// relationship types: one label, one backing; each link has exactly one stored endpoint,
    /// of one column.
    pub fn validate(
        &self,
        mapping: &VirtualMapping,
        stored_labels: &BTreeSet<String>,
        stored_types: &BTreeSet<String>,
    ) -> Result<(), MappingError> {
        if self.version != "1" {
            return err(format!(
                "unsupported hybrid definition version {}",
                self.version
            ));
        }
        let [graph] = self.attach.as_slice() else {
            return err("attach exactly one virtual graph (M1)");
        };
        for v in &mapping.nodes {
            if stored_labels.contains(&v.label) {
                return err(format!(
                    "label {} is both stored and in virtual graph {graph}",
                    v.label
                ));
            }
        }
        for e in &mapping.edges {
            if stored_types.contains(&e.rel_type) {
                return err(format!(
                    "relationship type {} is both stored and in virtual graph {graph}",
                    e.rel_type
                ));
            }
        }
        let mut seen = BTreeSet::new();
        for l in &self.links {
            ident("link type", &l.rel_type)?;
            if !seen.insert(&l.rel_type)
                || mapping.edge(&l.rel_type).is_some()
                || mapping.vertex(&l.rel_type).is_some()
                || stored_types.contains(&l.rel_type)
                || stored_labels.contains(&l.rel_type)
            {
                return err(format!(
                    "link type {} collides with another name",
                    l.rel_type
                ));
            }
            if &l.graph != graph {
                return err(format!(
                    "link {} names virtual graph {}, not the attached {graph}",
                    l.rel_type, l.graph
                ));
            }
            if l.table.is_empty() || l.key.is_empty() {
                return err(format!("link {} needs a table and a key", l.rel_type));
            }
            for c in l
                .key
                .iter()
                .chain(&l.source.columns)
                .chain(&l.target.columns)
                .chain(l.properties.values())
            {
                if c.is_empty() {
                    return err(format!("link {} has an empty column name", l.rel_type));
                }
            }
            for p in l.properties.keys() {
                ident("property", p)?;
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
                    "link {}: the stored endpoint is one column (its entity_id)",
                    l.rel_type
                ));
            }
        }
        Ok(())
    }

    /// Names both the stored catalog and the attachment use (a stored label or type added
    /// after attach): neither side may win silently.
    pub fn clashes(
        &self,
        mapping: &VirtualMapping,
        stored_labels: &BTreeSet<String>,
        stored_types: &BTreeSet<String>,
    ) -> BTreeSet<String> {
        let stored = |n: &String| stored_labels.contains(n) || stored_types.contains(n);
        mapping
            .nodes
            .iter()
            .map(|n| &n.label)
            .chain(mapping.edges.iter().map(|e| &e.rel_type))
            .chain(self.links.iter().map(|l| &l.rel_type))
            .filter(|n| stored(n))
            .cloned()
            .collect()
    }

    /// The attached mapping plus each link as an edge and each stored endpoint label as a
    /// pseudo vertex ([`STORED_TABLE`]): what a fragment translates against.
    pub fn fragment_mapping(&self, mapping: &VirtualMapping) -> VirtualMapping {
        let mut m = mapping.clone();
        for l in &self.links {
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
                properties: l.properties.clone(),
            });
        }
        m
    }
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
    let json = serde_json::to_vec_pretty(def).map_err(|e| MappingError(e.to_string()))?;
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

#[cfg(feature = "duckdb")]
pub use runtime::{Attached, HybridTxn};

#[cfg(feature = "duckdb")]
mod runtime {
    use super::*;
    use crate::error::VirtualError;
    use crate::graph::{FragmentExtra, VirtualGraph, VirtualTxn};
    use crate::translate::ScalarKind;
    use brainwire_core::acl::ReadVisibility;
    use brainwire_core::value::Value;
    use brainwire_cypher::ast::{Clause, Pattern, Query};
    use brainwire_cypher::exec::hybrid::{
        AttachedType, Attachments, ColumnKind, FragmentControl, FragmentExplain, Kept,
    };
    use brainwire_cypher::{ExecError, Out};
    use std::borrow::Cow;
    use std::sync::Arc;

    /// A stored graph's attachment, shared by its transactions. `graph` is the attached
    /// virtual graph, or why it failed to load: then queries reading it fail with
    /// `DatabaseUnavailable` and stored-only queries still run.
    pub struct Attached {
        pub name: String,
        graph: Result<VirtualGraph, String>,
        labels: BTreeSet<String>,
        types: BTreeMap<String, AttachedType>,
        fragment: VirtualMapping,
        extra: FragmentExtra,
        /// Per link type: whether its stored-key column is an integer.
        integer_keys: BTreeMap<String, bool>,
        /// The attached names are unknown (the definition or the virtual graph's mapping did not
        /// load): every label and type the stored catalog lacks counts as attached, so queries
        /// naming them fail instead of matching nothing.
        unknown: bool,
        /// Names the stored catalog took after attach: they count as attached (and fail).
        clashes: BTreeSet<String>,
    }

    impl Attached {
        /// `mapping` is the attached graph's mapping (known even when the graph failed to
        /// open); `graph` the opened graph or the failure.
        pub fn new(
            def: &HybridDefinition,
            mapping: &VirtualMapping,
            graph: Result<VirtualGraph, String>,
        ) -> Result<Self, MappingError> {
            let name = def.attach[0].clone();
            let mut types: BTreeMap<String, AttachedType> = mapping
                .edges
                .iter()
                .map(|e| (e.rel_type.clone(), AttachedType::Virtual))
                .collect();
            for l in &def.links {
                types.insert(
                    l.rel_type.clone(),
                    AttachedType::Link {
                        stored_label: l.stored(mapping).label.clone(),
                        virtual_label: l.virtual_end(mapping).label.clone(),
                        stored_is_source: l.stored_is_source(mapping),
                    },
                );
            }
            let mut extra = FragmentExtra::default();
            let mut integer_keys = BTreeMap::new();
            if let Ok(g) = &graph {
                for l in &def.links {
                    let cols = g.describe(&l.table).map_err(|e| {
                        MappingError(format!("link {}: table '{}': {e}", l.rel_type, l.table))
                    })?;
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
                    integer_keys.insert(l.rel_type.clone(), integer);
                    extra.add_table(&l.table, &cols);
                }
            }
            Ok(Self {
                name,
                graph,
                labels: mapping.nodes.iter().map(|n| n.label.clone()).collect(),
                types,
                fragment: def.fragment_mapping(mapping),
                extra,
                integer_keys,
                unknown: false,
                clashes: BTreeSet::new(),
            })
        }

        /// An attachment whose names are unknown because its definition (`def` is `None`) or
        /// the attached graph's mapping did not load; `why` says what failed.
        pub fn unavailable(name: &str, why: String) -> Self {
            Self {
                name: name.to_string(),
                graph: Err(why),
                labels: BTreeSet::new(),
                types: BTreeMap::new(),
                fragment: VirtualMapping {
                    version: "1".into(),
                    source: crate::mapping::SourceSpec::DuckDb {
                        path: PathBuf::new(),
                    },
                    governed: false,
                    cache: false,
                    nodes: vec![],
                    edges: vec![],
                },
                extra: FragmentExtra::default(),
                integer_keys: BTreeMap::new(),
                unknown: true,
                clashes: BTreeSet::new(),
            }
        }

        /// The checks the server runs at start, shared with `hgraph status`: names the
        /// stored catalog also holds, the definition against that catalog (when `stored` is
        /// given), and the link tables. `Err` carries the failed attachment and the detailed
        /// reason (for the log or an operator; the attachment's own message is shorter).
        #[allow(clippy::result_large_err)]
        pub fn checked(
            def: &HybridDefinition,
            mapping: &VirtualMapping,
            graph: Result<VirtualGraph, String>,
            stored: Option<(&BTreeSet<String>, &BTreeSet<String>)>,
        ) -> Result<Self, (Self, String)> {
            let attached_name = def.attach.first().cloned().unwrap_or_default();
            let (clashes, invalid) = match stored {
                Some((labels, types)) => (
                    def.clashes(mapping, labels, types),
                    def.validate(mapping, labels, types).err(),
                ),
                None => (BTreeSet::new(), None),
            };
            let graph = if !clashes.is_empty() {
                Err(format!(
                    "{} named both in the stored graph and in {attached_name}; remove the name from one side",
                    clashes.iter().cloned().collect::<Vec<_>>().join(", ")
                ))
            } else if let Some(error) = invalid {
                Err(format!("the hybrid definition is invalid: {error}"))
            } else {
                graph
            };
            let attached = match Self::new(def, mapping, graph) {
                Ok(a) => a,
                Err(error) => {
                    let why = "a link table cannot be described (see the server log)";
                    let failed = Self::new(def, mapping, Err(why.into()))
                        .unwrap_or_else(|e| Self::unavailable(&attached_name, e.to_string()))
                        .with_clashes(clashes);
                    return Err((failed, error.to_string()));
                }
            }
            .with_clashes(clashes);
            match attached.status() {
                Ok(()) => Ok(attached),
                Err(why) => {
                    let why = why.to_string();
                    Err((attached, why))
                }
            }
        }

        /// Marks names the stored catalog also holds; queries naming them fail.
        pub fn with_clashes(mut self, clashes: BTreeSet<String>) -> Self {
            self.clashes = clashes;
            self
        }

        /// Whether the attached graph opened; the failure otherwise.
        pub fn status(&self) -> Result<(), &str> {
            self.graph.as_ref().map(|_| ()).map_err(|e| e.as_str())
        }

        /// A transaction's view: pins the source the first time a query reads it.
        /// `allowed`: the reader has read access to the attached graph's name.
        pub fn begin(
            self: &Arc<Self>,
            visibility: Option<ReadVisibility>,
            allowed: bool,
        ) -> HybridTxn {
            HybridTxn {
                attached: Arc::clone(self),
                visibility,
                allowed,
                txn: None,
            }
        }
    }

    pub struct HybridTxn {
        attached: Arc<Attached>,
        visibility: Option<ReadVisibility>,
        allowed: bool,
        /// Pinned at first use, held until the transaction ends.
        txn: Option<VirtualTxn>,
    }

    fn unavailable(graph: &str, why: impl std::fmt::Display) -> ExecError {
        ExecError::External {
            code: "Neo.TransientError.General.DatabaseUnavailable",
            message: format!("attached virtual graph '{graph}' is unavailable: {why}"),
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
                e.properties.retain(|p, _| keep.contains(p));
            }
        }
        Cow::Owned(m)
    }

    /// The link type a fragment reads, if any.
    fn link_of<'q>(a: &Attached, query: &'q Query) -> Option<&'q str> {
        query.clauses.iter().find_map(|c| match c {
            Clause::Match { patterns, .. } => patterns.iter().find_map(|p: &Pattern| {
                p.hops.iter().find_map(|(r, _)| {
                    r.types
                        .iter()
                        .find(|t| a.integer_keys.contains_key(*t))
                        .map(|t| t.as_str())
                })
            }),
            _ => None,
        })
    }

    impl HybridTxn {
        fn txn(&mut self) -> Result<&mut VirtualTxn, ExecError> {
            let a = &self.attached;
            // The grant first: a reader without it learns nothing about the attachment's state.
            // An unreadable definition has no graph name to grant.
            if !self.allowed && !a.unknown {
                return Err(ExecError::Forbidden(
                    "no read access to the attached virtual graph",
                ));
            }
            if a.unknown {
                return Err(unavailable(
                    &a.name,
                    a.graph.as_ref().err().map_or("", |e| e),
                ));
            }
            if self.txn.is_none() {
                let a = &self.attached;
                let graph = a.graph.as_ref().map_err(|e| unavailable(&a.name, e))?;
                let txn = graph
                    .begin(self.visibility.as_ref())
                    .map_err(|e| unavailable(&a.name, e))?;
                self.txn = Some(txn);
            }
            Ok(self.txn.as_mut().expect("pinned above"))
        }
    }

    impl Attachments for HybridTxn {
        fn graph(&self) -> &str {
            &self.attached.name
        }
        fn has_label(&self, label: &str) -> bool {
            self.attached.unknown || self.attached.labels.contains(label)
        }
        fn rel_type(&self, rel_type: &str) -> Option<AttachedType> {
            match self.attached.types.get(rel_type) {
                Some(t) => Some(t.clone()),
                None => self.attached.unknown.then_some(AttachedType::Virtual),
            }
        }
        fn check(&mut self) -> Result<(), ExecError> {
            self.txn().map(|_| ())
        }
        fn clashes(&self, name: &str) -> bool {
            self.attached.clashes.contains(name)
        }
        fn column_kind(&self, name: &str, property: &str) -> ColumnKind {
            let a = &self.attached;
            let Ok(graph) = &a.graph else {
                return ColumnKind::Other;
            };
            let (table, column) = match (a.fragment.vertex(name), a.fragment.edge(name)) {
                (Some(v), _) => (&v.table, v.properties.get(property)),
                (None, Some(e)) => (&e.table, e.properties.get(property)),
                _ => return ColumnKind::Other,
            };
            let Some(column) = column else {
                return ColumnKind::Other;
            };
            match graph
                .column_kind(table, column)
                .or_else(|| a.extra.column_kind(table, column))
            {
                Some(ScalarKind::Integer | ScalarKind::Float) => ColumnKind::Number,
                Some(ScalarKind::String) => ColumnKind::Text,
                Some(ScalarKind::Boolean) => ColumnKind::Boolean,
                _ => ColumnKind::Other,
            }
        }
        fn fragment(
            &mut self,
            query: &Query,
            params: &BTreeMap<String, Value>,
            boundary: Option<&str>,
            keys: Option<&[String]>,
            projection: &Kept,
            control: &FragmentControl<'_>,
            row: &mut dyn FnMut(Vec<Out>) -> Result<bool, ExecError>,
        ) -> Result<(), ExecError> {
            let attached = Arc::clone(&self.attached);
            let integer = link_of(&attached, query)
                .and_then(|t| attached.integer_keys.get(t).copied())
                .unwrap_or(false);
            let _ = boundary;
            let txn = self.txn()?;
            let mut failed = None;
            let mapping = project(&attached.fragment, projection);
            let result = txn.run_mapped(
                &mapping,
                &attached.extra,
                query,
                params,
                keys.map(|k| (k, integer)),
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
            let attached = Arc::clone(&self.attached);
            let graph = attached
                .graph
                .as_ref()
                .map_err(|e| unavailable(&attached.name, e))?;
            let mapping = graph.mapping().clone();
            let txn = self.txn()?;
            let mut failed = None;
            let result = txn.run_mapped(
                &mapping,
                &FragmentExtra::default(),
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
            query: &Query,
            params: &BTreeMap<String, Value>,
            _boundary: Option<&str>,
            keyed: bool,
            projection: &Kept,
        ) -> Result<FragmentExplain, ExecError> {
            let attached = Arc::clone(&self.attached);
            let integer = link_of(&attached, query)
                .and_then(|t| attached.integer_keys.get(t).copied())
                .unwrap_or(false);
            let txn = self.txn()?;
            let mapping = project(&attached.fragment, projection);
            let (source, snapshot, sql) = txn
                .explain_mapped(&mapping, &attached.extra, query, params, keyed, integer)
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
        ok.validate(&mapping(), &stored, &none).unwrap();
        assert!(!ok.links[0].stored_is_source(&mapping()));
        let both_virtual = def(
            r#"{"type":"SELF","virtual":"lake","table":"orders","key":["order_id"],
                "source":{"label":"Order","columns":["order_id"]},
                "target":{"label":"Order","columns":["order_id"]}}"#,
        );
        assert!(both_virtual.validate(&mapping(), &stored, &none).is_err());
        let collides: BTreeSet<String> = ["Order".to_string(), "Customer".to_string()].into();
        assert!(ok.validate(&mapping(), &collides, &none).is_err());
        let fragment = ok.fragment_mapping(&mapping());
        assert_eq!(fragment.vertex("Customer").unwrap().table, STORED_TABLE);
        assert!(fragment.edge("PLACED_BY").is_some());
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
