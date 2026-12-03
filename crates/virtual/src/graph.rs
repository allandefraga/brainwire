//! Runs a Cypher query on a virtual graph: translate, execute on the source, rebuild `Out`s.
use crate::discovery;
use crate::duck::{ColumnType, DuckOptions, DuckSource, SourceTxn};
use crate::error::VirtualError;
use crate::mapping::{entity_id, SourceSpec, VirtualMapping};
use crate::translate::{translate, ColumnTypes, OutputColumn, TranslateError, TranslateOptions};
use brainwire_core::acl::{NodeAcl, ReadVisibility};
use brainwire_core::ids::{NodeId, TypeId};
use brainwire_core::schema::ScalarType;
use brainwire_core::value::Value;
use brainwire_cypher::ast::Clause;
use brainwire_cypher::{
    ExecError, ExternalQueryBudget, NodeOut, Out, QueryAccess, QueryOutput, RelationshipOut,
};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

/// Virtual node ids use the highest partition whose ids still fit Bolt's signed 64-bit integer
/// (partition 1023 would set bit 63); stored graphs use partition 0.
const PARTITION: u16 = 511;

struct Inner {
    name: String,
    mapping: VirtualMapping,
    source: DuckSource,
    column_types: ColumnTypes,
    temporal: BTreeMap<String, BTreeSet<String>>,
    property_types: discovery::PropertyTypes,
}

#[derive(Clone)]
pub struct VirtualGraph {
    inner: Arc<Inner>,
}

impl VirtualGraph {
    /// Opens the source and describes every mapped table once, for Cypher comparison semantics.
    pub fn open(
        name: &str,
        mapping: VirtualMapping,
        options: &DuckOptions,
    ) -> Result<Self, VirtualError> {
        mapping
            .validate()
            .map_err(|e| VirtualError::Mapping(format!("graph '{name}': {e}")))?;
        let source = DuckSource::open(&mapping.source, options)?;
        let mut column_types = ColumnTypes::new();
        let mut temporal = BTreeMap::new();
        let mut property_types = discovery::PropertyTypes::new();
        {
            let txn = source.begin(None)?;
            let tables = mapping
                .nodes
                .iter()
                .map(|n| &n.table)
                .chain(mapping.edges.iter().map(|e| &e.table));
            for table in tables {
                let cols = txn.columns(table).map_err(|e| {
                    VirtualError::Source(format!("graph '{name}': table '{table}': {e}"))
                })?;
                let dates: BTreeSet<String> = cols
                    .iter()
                    .filter(|(_, t)| *t == ColumnType::Temporal)
                    .map(|(c, _)| c.clone())
                    .collect();
                property_types.insert(
                    table.clone(),
                    cols.iter()
                        .filter_map(|(c, t)| Some((c.clone(), property_type(t)?)))
                        .collect(),
                );
                temporal.insert(table.clone(), dates);
                column_types.insert(
                    table.clone(),
                    cols.into_iter()
                        .filter_map(|(c, t)| t.scalar_kind().map(|k| (c, k)))
                        .collect(),
                );
            }
        }
        Ok(Self {
            inner: Arc::new(Inner {
                name: name.to_string(),
                mapping,
                source,
                column_types,
                temporal,
                property_types,
            }),
        })
    }

    pub fn name(&self) -> &str {
        &self.inner.name
    }

    pub fn begin(&self, visibility: Option<&ReadVisibility>) -> Result<VirtualTxn, VirtualError> {
        Ok(VirtualTxn {
            graph: self.inner.clone(),
            txn: self.inner.source.begin(visibility)?,
            visibility: visibility.cloned(),
            access: QueryAccess {
                write: false,
                instance_admin: false,
            },
        })
    }
}

pub struct VirtualTxn {
    graph: Arc<Inner>,
    txn: SourceTxn,
    visibility: Option<ReadVisibility>,
    /// What the caller may run among the catalog procedures (`db.memory` is for administrators).
    access: QueryAccess,
}

impl VirtualTxn {
    /// The caller's access; writes stay refused whatever it says.
    pub fn with_access(mut self, access: QueryAccess) -> Self {
        self.access = access;
        self
    }
}

/// The scalar type a stored graph would declare for a column; lists and other types are untyped.
pub(crate) fn property_type(t: &ColumnType) -> Option<ScalarType> {
    Some(match t {
        ColumnType::Boolean => ScalarType::Boolean,
        ColumnType::Integer => ScalarType::Integer,
        ColumnType::Float => ScalarType::Float,
        ColumnType::String | ColumnType::Temporal => ScalarType::String,
        ColumnType::StringList | ColumnType::Other(_) => return None,
    })
}

fn exec(e: ExecError) -> VirtualError {
    match e {
        ExecError::TimedOut => VirtualError::TimedOut,
        e @ (ExecError::MemoryLimit { .. }
        | ExecError::MemoryPoolExhausted { .. }
        | ExecError::ProcessMemoryLimit { .. }) => VirtualError::Memory(e),
        e => VirtualError::Semantic(e.to_string()),
    }
}

fn is_write(c: &Clause) -> bool {
    matches!(
        c,
        Clause::Merge { .. }
            | Clause::Create(_)
            | Clause::Set(_)
            | Clause::Remove(_)
            | Clause::Delete { .. }
    )
}

/// `EXPLAIN` (any case) and the rest of the statement.
fn explain_prefix(q: &str) -> Option<&str> {
    let q = q.trim_start();
    let head = q.get(..7)?;
    let rest = &q[7..];
    (head.eq_ignore_ascii_case("explain") && rest.starts_with(char::is_whitespace)).then_some(rest)
}

fn all_null(v: &[Value]) -> bool {
    v.iter().all(|x| matches!(x, Value::Null))
}

fn strings(v: &Value) -> Vec<String> {
    match v {
        Value::List(l) => l
            .iter()
            .filter_map(|x| match x {
                Value::Str(s) => Some(s.clone()),
                _ => None,
            })
            .collect(),
        _ => vec![],
    }
}

/// Same NULL rules as `bw_visible`: a NULL `allow` means the row carries no ACL.
fn node_acl(a: &[Value]) -> (Option<NodeAcl>, bool) {
    let doc = !matches!(a[5], Value::Null);
    if matches!(a[0], Value::Null) {
        return (None, doc);
    }
    let source_table = match &a[3] {
        Value::Str(s) if !s.is_empty() => Some(s.clone()),
        _ => None,
    };
    (
        Some(NodeAcl {
            allow: strings(&a[0]),
            deny: strings(&a[1]),
            connector_ids: strings(&a[2]),
            source_table,
            sources: strings(&a[4]),
        }),
        doc,
    )
}

/// Per-RUN identity: the same node (or relationship) returned twice is one id.
#[derive(Default)]
struct Interner {
    nodes: HashMap<(usize, String), NodeId>,
    next_node: u64,
    rels: HashMap<(String, String), i64>,
}

impl Interner {
    fn node(&mut self, label: usize, entity: &str) -> Result<NodeId, VirtualError> {
        if let Some(id) = self.nodes.get(&(label, entity.to_string())) {
            return Ok(*id);
        }
        let id = NodeId::new(PARTITION, TypeId(label as u16), self.next_node)
            .map_err(|e| VirtualError::Source(format!("virtual node id: {e:?}")))?;
        self.next_node += 1;
        self.nodes.insert((label, entity.to_string()), id);
        Ok(id)
    }

    fn rel(&mut self, rel_type: &str, entity: &str) -> i64 {
        let next = self.rels.len() as i64;
        *self
            .rels
            .entry((rel_type.to_string(), entity.to_string()))
            .or_insert(next)
    }
}

impl VirtualTxn {
    pub fn interrupt_handle(&self) -> Arc<duckdb::InterruptHandle> {
        self.txn.interrupt_handle()
    }

    pub fn run(
        &mut self,
        query: &str,
        params: &BTreeMap<String, Value>,
        budget: &mut ExternalQueryBudget,
    ) -> Result<QueryOutput, VirtualError> {
        budget.check().map_err(exec)?;
        let (explain, text) = match explain_prefix(query) {
            Some(rest) => (true, rest),
            None => (false, query),
        };
        let parsed =
            brainwire_cypher::parse(text).map_err(|e| VirtualError::Syntax(e.to_string()))?;
        let writes = parsed
            .clauses
            .iter()
            .chain(parsed.unions.iter().flat_map(|(_, c)| c))
            .any(is_write);
        if writes {
            return Err(VirtualError::ReadOnly);
        }
        let g = self.graph.clone();
        if !explain && discovery::is_discovery(&parsed) {
            let host = discovery::host()
                .map_err(|e| VirtualError::Source(format!("graph '{}': {e}", g.name)))?;
            let catalog = discovery::catalog(&g.mapping, &g.property_types);
            return brainwire_cypher::run_catalog_query(
                host.db(),
                catalog,
                text,
                params,
                self.visibility.clone(),
                QueryAccess {
                    write: false,
                    ..self.access
                },
                budget,
            )
            .map_err(|e| match e {
                ExecError::TimedOut
                | ExecError::MemoryLimit { .. }
                | ExecError::MemoryPoolExhausted { .. }
                | ExecError::ProcessMemoryLimit { .. } => exec(e),
                e => VirtualError::Procedure(e),
            });
        }
        let options = TranslateOptions {
            visibility_filter: self.visibility.is_some(),
            snapshot: self.txn.snapshot(),
            column_types: g.column_types.clone(),
            temporal: g.temporal.clone(),
        };
        let t = translate(&parsed, &g.mapping, params, &options).map_err(|e| match e {
            TranslateError::Unsupported { construct } => VirtualError::Unsupported {
                construct: construct.into(),
            },
            TranslateError::Semantic(m) => VirtualError::Semantic(m),
        })?;
        if explain {
            let kind = match g.mapping.source {
                SourceSpec::DuckDb { .. } => "duckdb",
                SourceSpec::DuckLake { .. } => "ducklake",
            };
            let snapshot = self
                .txn
                .snapshot()
                .map_or(Value::Null, |s| Value::Int(s as i64));
            return Ok(QueryOutput {
                fields: ["tier", "source", "snapshot", "sql"]
                    .map(String::from)
                    .to_vec(),
                rows: vec![vec![
                    Out::Value(Value::Str("pushdown".into())),
                    Out::Value(Value::Str(kind.into())),
                    Out::Value(snapshot),
                    Out::Value(Value::Str(t.sql)),
                ]],
            });
        }
        let raw = self
            .txn
            .query(&t.sql, &t.binds, &mut |bytes| {
                budget.charge(bytes).map_err(exec)
            })
            .map_err(|e| match e {
                VirtualError::Source(m)
                    if m.starts_with("Catalog Error:") || m.starts_with("Binder Error:") =>
                {
                    self.diagnose(m)
                }
                VirtualError::Source(m) => VirtualError::Source(format!("graph '{}': {m}", g.name)),
                // The deadline fires the interrupt: an expired deadline is a timeout, not a
                // client cancellation.
                VirtualError::Cancelled
                    if budget
                        .deadline()
                        .is_some_and(|d| std::time::Instant::now() >= d) =>
                {
                    VirtualError::TimedOut
                }
                e => e,
            })?;
        let mut ids = Interner::default();
        let mut rows = Vec::with_capacity(raw.len());
        for row in raw {
            rows.push(self.convert_row(&t.columns, row, &mut ids)?);
        }
        let fields = t.columns.iter().map(|c| c.name().to_string()).collect();
        Ok(QueryOutput { fields, rows })
    }

    /// A catalog or binder error caused by a missing table or column names graph, table and
    /// column (a transient source error: the source changed under the mapping). Any other binder
    /// error is the query's fault: a semantic error. Bind-time errors leave the transaction
    /// usable, so the columns can still be described.
    fn diagnose(&self, message: String) -> VirtualError {
        let m = &self.graph.mapping;
        let name = &self.graph.name;
        let mut tables: Vec<(&String, BTreeSet<&String>)> = vec![];
        for v in &m.nodes {
            let mut need: BTreeSet<&String> = v.key.iter().chain(v.properties.values()).collect();
            if let Some(a) = &v.acl {
                need.extend(
                    [Some(&a.allow), a.deny.as_ref(), a.connector_ids.as_ref()]
                        .into_iter()
                        .chain([
                            a.source_table.as_ref(),
                            a.sources.as_ref(),
                            a.document_id.as_ref(),
                        ])
                        .flatten(),
                );
            }
            tables.push((&v.table, need));
        }
        for e in &m.edges {
            let need = e
                .key
                .iter()
                .chain(&e.source.columns)
                .chain(&e.target.columns)
                .chain(e.properties.values())
                .collect();
            tables.push((&e.table, need));
        }
        for (table, need) in tables {
            match self.txn.columns(table) {
                Err(_) => {
                    return VirtualError::Source(format!(
                        "graph '{name}': table '{table}' is missing from the source: {message}"
                    ))
                }
                Ok(cols) => {
                    let have: BTreeSet<_> = cols.iter().map(|(c, _)| c).collect();
                    if let Some(c) = need.into_iter().find(|c| !have.contains(*c)) {
                        return VirtualError::Source(format!(
                            "graph '{name}': table '{table}' has no column '{c}': {message}"
                        ));
                    }
                }
            }
        }
        if message.starts_with("Binder Error:") {
            return VirtualError::Semantic(format!("graph '{name}': {message}"));
        }
        VirtualError::Source(format!("graph '{name}': {message}"))
    }

    fn convert_row(
        &self,
        columns: &[OutputColumn],
        row: Vec<Value>,
        ids: &mut Interner,
    ) -> Result<Vec<Out>, VirtualError> {
        let mut at = row.into_iter();
        columns
            .iter()
            .map(|c| self.convert(c, &mut at, ids))
            .collect()
    }

    /// One output column from the next values of `at`.
    fn convert(
        &self,
        c: &OutputColumn,
        at: &mut std::vec::IntoIter<Value>,
        ids: &mut Interner,
    ) -> Result<Out, VirtualError> {
        let m = &self.graph.mapping;
        let label_index = |label: &str| {
            m.nodes
                .iter()
                .position(|n| n.label == label)
                .ok_or_else(|| VirtualError::Mapping(format!("unknown label {label}")))
        };
        let mut take = |n: usize| -> Vec<Value> { at.by_ref().take(n).collect() };
        Ok(match c {
            OutputColumn::Scalar { .. } => Out::Value(take(1).remove(0)),
            // Label (type) and entity id, then one slice per table: only the row's own slice
            // has values, every other one reads as an absent variable.
            OutputColumn::Union { slices, .. } => {
                drop(take(2));
                let mut out = Out::Value(Value::Null);
                for s in slices {
                    let o = self.convert(s, at, ids)?;
                    if !matches!(o, Out::Value(Value::Null)) {
                        out = o;
                    }
                }
                out
            }
            OutputColumn::Node {
                label,
                key_width,
                props,
                acl,
                ..
            } => {
                let key = take(*key_width);
                let values = take(props.len());
                let acl_values = if *acl { take(6) } else { vec![] };
                if all_null(&key) {
                    return Ok(Out::Value(Value::Null));
                }
                let idx = label_index(label)?;
                // Every node a restricted reader gets is rechecked in Rust; a table without ACL
                // columns is a node without ACL metadata.
                if let Some(v) = &self.visibility {
                    let (node_acl, doc) = if *acl {
                        node_acl(&acl_values)
                    } else {
                        (None, false)
                    };
                    if !v.is_visible(node_acl.as_ref(), doc) {
                        return Err(VirtualError::AclRecheck);
                    }
                }
                let entity = entity_id(&key);
                let mut p: BTreeMap<String, Value> = props
                    .iter()
                    .cloned()
                    .zip(values)
                    .filter(|(_, v)| !matches!(v, Value::Null))
                    .collect();
                p.insert("entity_id".into(), Value::Str(entity.clone()));
                Out::Node(NodeOut {
                    id: ids.node(idx, &entity)?,
                    label: label.clone(),
                    props: p,
                    element_id: Some(format!("v:{label}:{entity}")),
                })
            }
            OutputColumn::Rel {
                rel_type,
                key_width,
                props,
                source_label,
                target_label,
                ..
            } => {
                let edge = m.edge(rel_type).ok_or_else(|| {
                    VirtualError::Mapping(format!("unknown relationship type {rel_type}"))
                })?;
                let key = take(*key_width);
                let source = take(edge.source.columns.len());
                let target = take(edge.target.columns.len());
                let values = take(props.len());
                if all_null(&key) {
                    return Ok(Out::Value(Value::Null));
                }
                let mut end =
                    |label: &str, key: &[Value]| -> Result<(NodeId, String), VirtualError> {
                        let entity = entity_id(key);
                        Ok((
                            ids.node(label_index(label)?, &entity)?,
                            format!("v:{label}:{entity}"),
                        ))
                    };
                let (start, start_element) = end(source_label, &source)?;
                let (end_id, end_element) = end(target_label, &target)?;
                let entity = entity_id(&key);
                let p = props
                    .iter()
                    .cloned()
                    .zip(values)
                    .filter(|(_, v)| !matches!(v, Value::Null))
                    .collect();
                Out::Relationship(RelationshipOut {
                    id: ids.rel(rel_type, &entity),
                    element_id: format!("v:{rel_type}:{entity}"),
                    start,
                    end: end_id,
                    start_element_id: Some(start_element),
                    end_element_id: Some(end_element),
                    rel_type: rel_type.clone(),
                    props: p,
                })
            }
        })
    }
}
