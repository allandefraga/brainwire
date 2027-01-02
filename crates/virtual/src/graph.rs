//! Runs a Cypher query on a virtual graph: translate, execute on the source, rebuild `Out`s.
use crate::cache::{Cache, Generation};
use crate::changes;
use crate::discovery;
use crate::duck::{row_bytes, ColumnType, DuckOptions, DuckSource, SourceTxn};
use crate::error::VirtualError;
use crate::mapping::{entity_id, AclColumns, SnapshotSpec, VirtualMapping};
use crate::translate::{
    translate, ColumnTypes, OutputColumn, StoredKeys, TranslateError, TranslateOptions, Translation,
};
use brainwire_core::acl::{NodeAcl, ReadVisibility};
use brainwire_core::ids::{NodeId, TypeId};
use brainwire_core::schema::ScalarType;
use brainwire_core::value::Value;
use brainwire_cypher::ast::Clause;
use brainwire_cypher::ast::Query;
use brainwire_cypher::exec::hybrid::FragmentControl;
use brainwire_cypher::exec::QueryOutputLease;
use brainwire_cypher::{
    ExecError, ExternalQueryBudget, NodeOut, Out, QueryAccess, QueryOutput, RelationshipOut,
};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

/// Virtual node ids use the highest partition whose ids still fit Bolt's signed 64-bit integer
/// (partition 1023 would set bit 63); stored graphs use partition 0.
const PARTITION: u16 = 511;

struct Inner {
    name: String,
    mapping: VirtualMapping,
    /// `"cache": true` and a cache directory given. Before `source`: its connection to the
    /// serving instance closes first.
    cache: Option<Cache>,
    source: DuckSource,
    types: Arc<Types>,
    /// `Types::temporal`, per cache table and limited to the columns that copy holds: a copy keeps only
    /// the mapped columns, so a temporal column the mapping does not use is not in it.
    temporal_cached: BTreeMap<String, BTreeSet<String>>,
    /// A warehouse source's tables: every reference to one is a scan (`pushdown`).
    warehouse: BTreeSet<String>,
    /// Per warehouse table, the columns an aggregate may be pushed over.
    aggregate_columns: BTreeMap<String, BTreeSet<String>>,
    array_columns: BTreeMap<String, BTreeSet<String>>,
    /// Per warehouse table, the float columns of double precision.
    double_columns: BTreeMap<String, BTreeSet<String>>,
    /// Per warehouse table, the scale of each `DECIMAL` column with one.
    decimal_columns: BTreeMap<String, BTreeMap<String, u32>>,
}

/// What the mapped tables' columns are at one snapshot.
#[derive(Default)]
pub(crate) struct Types {
    pub(crate) column_types: ColumnTypes,
    pub(crate) temporal: BTreeMap<String, BTreeSet<String>>,
    property_types: discovery::PropertyTypes,
}

impl Types {
    pub(crate) fn insert(&mut self, table: &str, cols: Vec<(String, ColumnType)>) {
        let dates: BTreeSet<String> = cols
            .iter()
            .filter(|(_, t)| *t == ColumnType::Temporal)
            .map(|(c, _)| c.clone())
            .collect();
        self.property_types.insert(
            table.into(),
            cols.iter()
                .filter_map(|(c, t)| Some((c.clone(), property_type(t)?)))
                .collect(),
        );
        self.temporal.insert(table.into(), dates);
        self.column_types.insert(
            table.into(),
            cols.into_iter()
                .filter_map(|(c, t)| t.scalar_kind().map(|k| (c, k)))
                .collect(),
        );
    }
}

#[derive(Clone)]
pub struct VirtualGraph {
    inner: Arc<Inner>,
}

const CANNOT_SETTLE: &str =
    "this virtual graph cannot apply the reader's denied_tables or property_scope";

impl VirtualGraph {
    /// Opens the source and describes every mapped table once, for Cypher comparison semantics.
    /// No local cache, whatever the mapping says.
    pub fn open(
        name: &str,
        mapping: VirtualMapping,
        options: &DuckOptions,
    ) -> Result<Self, VirtualError> {
        Self::open_with_cache(name, mapping, options, None)
    }

    /// As [`VirtualGraph::open`]; a mapping with `"cache": true` keeps its local cache under
    /// `cache_root/<name>` (emptied now) and starts building it in the background.
    pub fn open_with_cache(
        name: &str,
        mapping: VirtualMapping,
        options: &DuckOptions,
        cache_root: Option<&std::path::Path>,
    ) -> Result<Self, VirtualError> {
        mapping
            .validate()
            .map_err(|e| VirtualError::Mapping(format!("graph '{name}': {e}")))?;
        let source = DuckSource::open_with(
            &mapping.source,
            options,
            crate::warehouse::list_columns(&mapping),
            mapping.credentials.as_ref(),
        )?;
        let warehouse = source.warehouse_tables();
        let mut aggregate_columns = BTreeMap::new();
        let mut array_columns = BTreeMap::new();
        let mut double_columns = BTreeMap::new();
        let mut decimal_columns = BTreeMap::new();
        let mut types = Types::default();
        let mut cache = None;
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
                if let Some(r) = source.remote().filter(|_| warehouse.contains(table)) {
                    aggregate_columns.insert(table.clone(), r.exact_columns(table)?);
                    array_columns.insert(table.clone(), r.array_columns(table)?);
                    double_columns.insert(table.clone(), r.double_columns(table)?);
                    decimal_columns.insert(table.clone(), r.decimal_columns(table)?);
                }
                types.insert(table, cols);
            }
            if let (true, Some(root)) = (mapping.cache, cache_root) {
                let c = Cache::new(name, root, &mapping, options, &source)?;
                // The first build, at the snapshot read now.
                c.lookup(&txn);
                cache = Some(c);
            }
        }
        let temporal_cached = crate::cache::copies(&mapping)
            .into_iter()
            .map(|(copy, table, cols, ..)| {
                let kept = types.temporal.get(table).into_iter().flatten();
                let kept = kept.filter(|c| cols.contains(c)).cloned().collect();
                (copy, kept)
            })
            .collect();
        Ok(Self {
            inner: Arc::new(Inner {
                name: name.to_string(),
                mapping,
                source,
                types: Arc::new(types),
                temporal_cached,
                cache,
                warehouse,
                aggregate_columns,
                array_columns,
                double_columns,
                decimal_columns,
            }),
        })
    }

    pub fn name(&self) -> &str {
        &self.inner.name
    }

    pub fn mapping(&self) -> &VirtualMapping {
        &self.inner.mapping
    }

    /// The kind of a source column, as described when the graph opened.
    pub fn column_kind(&self, table: &str, column: &str) -> Option<crate::translate::ScalarKind> {
        self.inner
            .types
            .column_types
            .get(table)?
            .get(column)
            .copied()
    }

    /// The columns of a source table, at the current snapshot.
    pub fn describe(&self, table: &str) -> Result<Vec<(String, ColumnType)>, VirtualError> {
        self.inner.source.begin(None)?.columns(table)
    }

    pub fn begin(&self, visibility: Option<&ReadVisibility>) -> Result<VirtualTxn, VirtualError> {
        self.begin_at(visibility, SnapshotSpec::Latest)
    }

    /// As [`Self::begin`], on a DuckLake source as it was at a version or a date. A restricted
    /// reader then sees the nodes whose rows let them in both at that snapshot and now.
    pub fn begin_at(
        &self,
        visibility: Option<&ReadVisibility>,
        at: SnapshotSpec,
    ) -> Result<VirtualTxn, VirtualError> {
        let settled = visibility
            .filter(|v| v.needs_recorded_writers())
            .map(|v| self.inner.mapping.settled(v).ok_or(CANNOT_SETTLE))
            .transpose()
            .map_err(|why| VirtualError::Procedure(ExecError::Forbidden(why)))?;
        let visibility = settled.as_ref().or(visibility);
        let txn = self.inner.source.begin_at(visibility, at)?;
        let (mut cache, mut types) = (None, self.inner.types.clone());
        if at == SnapshotSpec::Latest {
            cache = self.inner.cache.as_ref().and_then(|c| c.lookup(&txn));
        } else {
            // Another snapshot than the cache's: neither read nor asked to be built. A table that
            // did not exist yet has no columns; a query that reads it says so (`diagnose`).
            let mut then = Types::default();
            for table in self.inner.types.column_types.keys() {
                match txn.columns(table) {
                    Ok(cols) => then.insert(table, cols),
                    Err(VirtualError::Source(m)) if m.starts_with("Catalog Error:") => {
                        txn.reopen()?;
                    }
                    Err(e) => return Err(e),
                }
            }
            types = Arc::new(then);
        }
        Ok(VirtualTxn {
            graph: self.inner.clone(),
            types,
            txn,
            cache,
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
    /// The columns at this transaction's snapshot.
    types: Arc<Types>,
    txn: SourceTxn,
    /// The cache generation built from this transaction's snapshot, held until it ends (after
    /// `txn`, by field order); `None` reads the source.
    cache: Option<Arc<Generation>>,
    visibility: Option<ReadVisibility>,
    /// What the caller may run among the catalog procedures (`db.memory` is for administrators).
    access: QueryAccess,
}

/// Tables a hybrid fragment reads besides the mapped ones (link tables): their column types,
/// temporal columns, and that the cache does not copy them.
#[derive(Debug, Clone, Default)]
pub struct FragmentExtra {
    column_types: ColumnTypes,
    temporal: BTreeMap<String, BTreeSet<String>>,
    uncached: BTreeSet<String>,
    /// A query run whole on the graph: aggregates are pushed to a warehouse as on the graph.
    whole: bool,
    /// Per link type: the SQL functions its stored-end column goes through (`stored_key`).
    normalize: BTreeMap<String, Vec<String>>,
}

impl FragmentExtra {
    /// For a query a hybrid graph runs whole on its attached graph.
    pub fn whole() -> Self {
        Self {
            whole: true,
            ..Self::default()
        }
    }

    pub fn column_kind(&self, table: &str, column: &str) -> Option<crate::translate::ScalarKind> {
        self.column_types.get(table)?.get(column).copied()
    }

    pub fn add_normalizer(&mut self, rel_type: &str, functions: Vec<String>) {
        self.normalize.insert(rel_type.to_string(), functions);
    }

    pub fn add_table(&mut self, table: &str, cols: &[(String, ColumnType)]) {
        self.column_types.insert(
            table.to_string(),
            cols.iter()
                .filter_map(|(c, t)| t.scalar_kind().map(|k| (c.clone(), k)))
                .collect(),
        );
        self.temporal.insert(
            table.to_string(),
            cols.iter()
                .filter(|(_, t)| *t == ColumnType::Temporal)
                .map(|(c, _)| c.clone())
                .collect(),
        );
        self.uncached.insert(table.to_string());
    }
}

fn virtual_of(e: ExecError) -> VirtualError {
    exec(e)
}

impl VirtualTxn {
    /// `EXPLAIN` shows this reader nothing of the source's state (its version, whether the
    /// cache has it): a write to what it may not read changes that too.
    fn state_hidden(&self) -> bool {
        self.visibility
            .as_ref()
            .is_some_and(|v| !v.sees_everything())
    }

    /// The source's version and the cache in use, as a query or its `EXPLAIN` has them.
    fn state(&self, explain: bool) -> (Option<u64>, Option<&Generation>) {
        if explain && self.state_hidden() {
            return (None, None);
        }
        (self.txn.snapshot(), self.cache.as_deref())
    }

    fn mapped_options(
        &self,
        (snapshot, cache): (Option<u64>, Option<&Generation>),
        extra: &FragmentExtra,
        keys: Option<StoredKeys>,
        key_values: Vec<Value>,
        stored_var: Option<&str>,
    ) -> TranslateOptions {
        let g = &self.graph;
        let mut column_types = self.types.column_types.clone();
        column_types.extend(extra.column_types.clone());
        let mut temporal = if cache.is_some() {
            g.temporal_cached.clone()
        } else {
            self.types.temporal.clone()
        };
        temporal.extend(extra.temporal.clone());
        let keyless = keys.is_none();
        TranslateOptions {
            visibility_filter: self.visibility.is_some(),
            visibility: self.visibility.clone(),
            snapshot,
            then_and_now: self.txn.now().is_some(),
            now: self.txn.now().filter(|_| snapshot.is_some()),
            column_types,
            temporal,
            cache: cache.map(|c| c.alias.clone()),
            uncached: extra.uncached.clone(),
            stored_keys: keys,
            stored_var: stored_var.map(str::to_string),
            warehouse: g.warehouse.clone(),
            key_values,
            // A hybrid fragment's aggregates stay local when its key lists come in batches; a
            // fragment read without keys, and a query run whole, push them as the graph does.
            aggregate_columns: if extra.whole || keyless {
                g.aggregate_columns.clone()
            } else {
                BTreeMap::new()
            },
            array_columns: g.array_columns.clone(),
            double_columns: g.double_columns.clone(),
            decimal_columns: g.decimal_columns.clone(),
            normalize: extra.normalize.clone(),
        }
    }

    fn source_kind(&self) -> &'static str {
        self.graph.mapping.source.kind()
    }

    /// A hybrid fragment's SQL, its source kind and pinned snapshot, without running it. Keys
    /// (of the stored endpoint `keyed` names) show as the key table, never as values;
    /// `integer`: the link's stored-key column is an integer (as for `run_mapped`).
    pub fn explain_mapped(
        &self,
        mapping: &VirtualMapping,
        extra: &FragmentExtra,
        query: &Query,
        params: &BTreeMap<String, Value>,
        keyed: Option<&str>,
        integer: bool,
    ) -> Result<(String, Option<u64>, String), VirtualError> {
        let keys = keyed.map(|_| StoredKeys::Table("temp.main.bw_keys".into()));
        // A warehouse scan shows its key list as one placeholder, of the column's kind (a list
        // that does not fit the column is not pushed).
        let values = match (keyed, integer) {
            (None, _) => vec![],
            (Some(_), true) => vec![Value::Int(0)],
            (Some(_), false) => vec![Value::Str("…".into())],
        };
        let state = self.state(true);
        let t = translate(
            query,
            mapping,
            params,
            &self.mapped_options(state, extra, keys, values, keyed),
        )
        .map_err(translate_error)?;
        let sql = t.sql.clone() + &self.txn.explain_scans(&t.scans, !self.state_hidden());
        Ok((self.source_kind().into(), state.0, sql))
    }

    /// Runs `query` translated over `mapping` (the graph's own, or a hybrid fragment mapping)
    /// and hands each converted row to `row` until it returns `false`. `keys` restricts the
    /// stored endpoint the variable names (every one when `None`): up to 64 as binds, more
    /// through a temporary key table; `true` converts them to integers (a key that is not an
    /// integer's text matches nothing). The deadline and
    /// the cancellation flag interrupt DuckDB; the source restarts on the same snapshot.
    /// `fields` gets the field names before the source is read (a lazy RUN answers with them);
    /// returning `false` reads nothing. Returns the field names.
    #[allow(clippy::too_many_arguments)]
    pub fn run_mapped(
        &mut self,
        mapping: &VirtualMapping,
        extra: &FragmentExtra,
        query: &Query,
        params: &BTreeMap<String, Value>,
        keys: Option<(&[String], bool, Option<&str>)>,
        control: &FragmentControl<'_>,
        fields_of: &mut dyn FnMut(&[String]) -> bool,
        row: &mut dyn FnMut(Vec<Out>) -> Result<bool, VirtualError>,
    ) -> Result<Vec<String>, VirtualError> {
        let mut key_values = vec![];
        let stored_var = keys.and_then(|(_, _, v)| v);
        let stored_keys = match keys {
            None => None,
            Some((keys, integer, _)) => {
                let values: Vec<Value> = keys
                    .iter()
                    .filter_map(|k| {
                        if integer {
                            k.parse::<i64>()
                                .ok()
                                .filter(|n| n.to_string() == *k)
                                .map(Value::Int)
                        } else {
                            Some(Value::Str(k.clone()))
                        }
                    })
                    .collect();
                if values.is_empty() {
                    let t = translate(
                        query,
                        mapping,
                        params,
                        &self.mapped_options(self.state(false), extra, None, vec![], None),
                    )
                    .map_err(translate_error)?;
                    return Ok(fields(&t));
                }
                if !self.graph.warehouse.is_empty() {
                    key_values = values.clone();
                }
                if values.len() <= brainwire_cypher::exec::hybrid::FIRST_BATCH {
                    Some(StoredKeys::Binds(values))
                } else {
                    Some(StoredKeys::Table(self.txn.load_keys(integer, &values)?))
                }
            }
        };
        let mut options = self.mapped_options(
            self.state(false),
            extra,
            stored_keys,
            key_values,
            stored_var,
        );
        let mut t = translate(query, mapping, params, &options).map_err(translate_error)?;
        if !fields_of(&fields(&t)) {
            return Ok(fields(&t));
        }
        if !t.scans.is_empty() {
            // A fresh control: no emit has paused its deadline yet.
            let deadline = control.deadline.get();
            let stop = crate::warehouse::Stop {
                deadline,
                cancel: control.cancel.as_deref(),
            };
            if let Err(e) = self
                .txn
                .redshift_reduction(&mut t, &stop, |table, col| {
                    options.array_columns.entry(table).or_default().insert(col);
                    translate(query, mapping, params, &options).map_err(translate_error)
                })
                .and_then(|_| self.txn.load_scans(&t, &stop, Some(control.lease)))
            {
                self.restart_source();
                return Err(self.source_error(e, deadline));
            }
        }
        let interrupt = self.txn.interrupt_handle();
        let done = AtomicBool::new(false);
        let fired = AtomicBool::new(false);
        let visibility = self.visibility.clone();
        let mut ids = Interner::default();
        let txn = &mut self.txn;
        let result = std::thread::scope(|scope| {
            if control.deadline.is_some() || control.cancel.is_some() {
                let (done, fired, interrupt) = (&done, &fired, &interrupt);
                let (deadline, cancel) = (control.deadline.clone(), control.cancel.clone());
                let watcher = brainwire_core::threads::spawn_scoped(scope, move || {
                    while !done.load(Ordering::Acquire) {
                        let late = deadline.get().is_some_and(|d| Instant::now() >= d);
                        let cancelled = cancel.as_ref().is_some_and(|c| c.load(Ordering::Acquire));
                        if late || cancelled {
                            fired.store(true, Ordering::Release);
                            interrupt.interrupt();
                        }
                        std::thread::sleep(Duration::from_millis(5));
                    }
                });
                // Without it nothing could end the query.
                watcher.map_err(|refused| VirtualError::Procedure(refused.into()))?;
            }
            let mut stopped = false;
            let r = txn.for_each(&t.sql, &t.binds, &mut |values: Vec<Value>| {
                (control.charge)(row_bytes(&values)).map_err(virtual_of)?;
                let out = convert_row(mapping, visibility.as_ref(), &t.columns, values, &mut ids)?;
                let grown = std::mem::take(&mut ids.grown);
                if grown > 0 {
                    (control.keep)(grown).map_err(virtual_of)?;
                }
                if !row(out)? {
                    stopped = true;
                    return Err(VirtualError::Cancelled);
                }
                Ok(())
            });
            done.store(true, Ordering::Release);
            match r {
                Err(VirtualError::Cancelled) if stopped => Ok(()),
                r => r,
            }
        });
        if fired.load(Ordering::Acquire) {
            self.restart_source();
            return Err(VirtualError::TimedOut);
        }
        result.map_err(|e| self.source_error(e, control.deadline.get()))?;
        Ok(fields(&t))
    }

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

pub(crate) fn exec(e: ExecError) -> VirtualError {
    match e {
        ExecError::TimedOut => VirtualError::TimedOut,
        e @ (ExecError::MemoryLimit { .. }
        | ExecError::MemoryPoolExhausted { .. }
        | ExecError::ListTooLarge { .. }
        | ExecError::ProcessMemoryLimit { .. }) => VirtualError::Memory(e),
        e @ ExecError::Statement { .. } => VirtualError::Procedure(e),
        e => VirtualError::Semantic(e.to_string()),
    }
}

/// Full-text indexes exist only on stored graphs (design §10).
fn is_fulltext(c: &Clause) -> bool {
    matches!(c, Clause::Call { name, .. }
        if name == "db.createFulltextIndex" || name.starts_with("db.index.fulltext."))
}

/// Vector indexes too.
fn is_vector(c: &Clause) -> bool {
    matches!(c, Clause::Call { name, .. }
        if name == "db.createVectorIndex"
            || name.starts_with("db.index.vector.")
            || name.starts_with("db.idx.vector."))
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

/// The five ACL columns (`allow`, `deny`, `connector_ids`, `source_table`, `sources`) as
/// `bw_visible` reads them: a NULL `allow`, or one that is exactly `['']` once NULL elements
/// drop, retains only explicit denies; NULL lists are empty and an empty `source_table` is none.
pub(crate) fn acl_of(a: &[Value]) -> Option<NodeAcl> {
    let allow = strings(&a[0]);
    if matches!(a[0], Value::Null) || allow == [""] {
        let deny = strings(&a[1]);
        return (!deny.is_empty()).then_some(NodeAcl {
            deny,
            ..Default::default()
        });
    }
    let source_table = match &a[3] {
        Value::Str(s) if !s.is_empty() => Some(s.clone()),
        _ => None,
    };
    Some(NodeAcl {
        allow,
        deny: strings(&a[1]),
        connector_ids: strings(&a[2]),
        source_table,
        sources: strings(&a[4]),
    })
}

/// [`acl_of`] over the five values a row read, with the mapping's constant fields in place of
/// theirs (a constant field reads as NULL in SQL output).
pub(crate) fn acl_with(a: &AclColumns, values: &[Value]) -> Option<NodeAcl> {
    let mut v = values[..5].to_vec();
    for (slot, k) in v.iter_mut().zip(a.constants()) {
        if let Some(k) = k {
            *slot = k;
        }
    }
    acl_of(&v)
}

/// Per-RUN identity: the same node (or relationship) returned twice is one id. It keeps one entry
/// per distinct entity of the result, so its growth is charged to the query budget.
#[derive(Default)]
struct Interner {
    nodes: HashMap<(usize, String), NodeId>,
    next_node: u64,
    rels: HashMap<(String, String), i64>,
    /// Bytes added since the last [`Interner::charge`].
    grown: usize,
}

/// What one interned entity costs besides its key text: the key, the id and the table slot.
const INTERNED_ENTRY_BYTES: usize = 64;

impl Interner {
    fn node(&mut self, label: usize, entity: &str) -> Result<NodeId, VirtualError> {
        if let Some(id) = self.nodes.get(&(label, entity.to_string())) {
            return Ok(*id);
        }
        let id = NodeId::new(PARTITION, TypeId(label as u16), self.next_node)
            .map_err(|e| VirtualError::Source(format!("virtual node id: {e:?}")))?;
        self.next_node += 1;
        self.nodes.insert((label, entity.to_string()), id);
        self.grown += INTERNED_ENTRY_BYTES + entity.len();
        Ok(id)
    }

    fn rel(&mut self, rel_type: &str, entity: &str) -> i64 {
        let next = self.rels.len() as i64;
        let key = (rel_type.to_string(), entity.to_string());
        if let Some(id) = self.rels.get(&key) {
            return *id;
        }
        self.grown += INTERNED_ENTRY_BYTES + rel_type.len() + entity.len();
        self.rels.insert(key, next);
        next
    }

    /// Charges the entries added since the last call: they live until the result ends.
    fn charge(&mut self, budget: &ExternalQueryBudget) -> Result<(), VirtualError> {
        let grown = std::mem::take(&mut self.grown);
        if grown > 0 {
            budget.charge(grown).map_err(exec)?;
        }
        Ok(())
    }
}

impl VirtualTxn {
    /// Restarts the source transaction on the same snapshot after a possible interrupt, which
    /// aborts it. A failure surfaces as the next query's source error.
    fn restart_source(&mut self) {
        if let Err(e) = self.txn.restart() {
            eprintln!(
                "virtual graph '{}': restarting the source transaction failed: {e}",
                self.graph.name
            );
        }
    }

    pub fn interrupt_handle(&self) -> Arc<duckdb::InterruptHandle> {
        self.txn.interrupt_handle()
    }

    pub fn run(
        &mut self,
        query: &str,
        params: &BTreeMap<String, Value>,
        budget: &mut ExternalQueryBudget,
    ) -> Result<QueryOutput, VirtualError> {
        let t = match self.plan(query, params, budget)? {
            Plan::Done(output) => return Ok(output),
            Plan::Sql(t) => t,
        };
        let raw = self
            .txn
            .query(&t.sql, &t.binds, &mut |bytes| {
                budget.charge(bytes).map_err(exec)
            })
            .map_err(|e| self.source_error(e, budget.deadline()))?;
        let mut ids = Interner::default();
        let mut rows = Vec::with_capacity(raw.len());
        for row in raw {
            rows.push(convert_row(
                &self.graph.mapping,
                self.visibility.as_ref(),
                &t.columns,
                row,
                &mut ids,
            )?);
            ids.charge(budget)?;
        }
        Ok(QueryOutput {
            fields: fields(&t),
            rows,
        })
    }

    /// Runs `query` as a stream of pages of at most `page_rows` rows. A producer thread owns the
    /// transaction while the source is read and gives it back on [`Streaming::stop`] or
    /// [`Streaming::finish`]. Each page holds its own lease from the query pool until the
    /// consumer drops it, so the whole result is never reserved at once. EXPLAIN, discovery and
    /// refusals take the complete path: one page, no thread.
    // The transaction comes back with the error, so the caller can keep using it.
    #[allow(clippy::result_large_err)]
    pub fn start(
        mut self,
        query: &str,
        params: &BTreeMap<String, Value>,
        mut budget: ExternalQueryBudget,
        page_rows: usize,
    ) -> Result<Streaming, (VirtualTxn, VirtualError)> {
        let t = match self.plan(query, params, &mut budget) {
            Err(e) => {
                // The caller's watch may have interrupted the source meanwhile: a deadline or a
                // cancellation leaves it ready for the next query, as `Streaming::stop` does.
                if matches!(e, VirtualError::Cancelled | VirtualError::TimedOut) {
                    self.restart_source();
                }
                return Err((self, e));
            }
            Ok(Plan::Sql(t)) => t,
            Ok(Plan::Done(output)) => {
                let page = match lease(&budget, output.rows, 0) {
                    Ok(page) => page,
                    Err(e) => return Err((self, e)),
                };
                let (tx, pages) = mpsc::sync_channel(1);
                let _ = tx.send(Ok(page));
                return Ok(Streaming {
                    fields: output.fields,
                    pages: Some(pages),
                    producer: Some(Producer::Done(Box::new(self))),
                    ended: false,
                    waited: Arc::new(Waited::new()),
                });
            }
        };
        let fields = fields(&t);
        // Rendezvous: the producer holds at most one finished page while the consumer holds
        // another, so two pages are in flight at most.
        let (tx, pages) = mpsc::sync_channel(0);
        let stop = Arc::new(AtomicBool::new(false));
        let interrupt = self.interrupt_handle();
        let stopped = Arc::clone(&stop);
        let waited = Arc::new(Waited::new());
        let blocked = Arc::clone(&waited);
        let thread = std::thread::spawn(move || {
            self.produce(&t, &mut budget, page_rows.max(1), &tx, &stopped, &blocked);
            self
        });
        Ok(Streaming {
            fields,
            pages: Some(pages),
            producer: Some(Producer::Running {
                thread,
                stop,
                interrupt,
            }),
            ended: false,
            waited,
        })
    }

    /// Streams `t` into pages; a failure is sent as the last item unless the consumer left.
    fn produce(
        &mut self,
        t: &Translation,
        budget: &mut ExternalQueryBudget,
        page_rows: usize,
        tx: &mpsc::SyncSender<Result<Page, VirtualError>>,
        stop: &AtomicBool,
        waited: &Waited,
    ) {
        let budget = &*budget;
        let send = |rows: Vec<Vec<Out>>, bytes: usize| -> Result<(), VirtualError> {
            let page = lease(budget, rows, bytes)?;
            let started = waited.block();
            // The consumer left: stop reading the source.
            let sent = tx.send(Ok(page)).map_err(|_| VirtualError::Cancelled);
            // Waiting for the client's next PULL is not execution time, as on a stored graph.
            budget.extend_deadline(waited.unblock(started));
            sent
        };
        let (graph, visibility) = (&self.graph, self.visibility.as_ref());
        let mut ids = Interner::default();
        let mut rows = Vec::with_capacity(page_rows);
        let mut bytes = 0;
        let result = self
            .txn
            .for_each(&t.sql, &t.binds, &mut |row: Vec<Value>| {
                if stop.load(Ordering::Acquire) {
                    return Err(VirtualError::Cancelled);
                }
                budget.check().map_err(exec)?;
                bytes += row_bytes(&row);
                rows.push(convert_row(
                    &graph.mapping,
                    visibility,
                    &t.columns,
                    row,
                    &mut ids,
                )?);
                ids.charge(budget)?;
                if rows.len() == page_rows {
                    send(std::mem::take(&mut rows), std::mem::take(&mut bytes))?;
                }
                Ok(())
            })
            .and_then(|()| {
                if rows.is_empty() {
                    Ok(())
                } else {
                    send(rows, bytes)
                }
            });
        if let Err(e) = result {
            if !stop.load(Ordering::Acquire) {
                let _ = tx.send(Err(self.source_error(e, budget.deadline())));
            }
        }
    }

    /// Everything before reading the source: refusals, EXPLAIN, discovery and translation.
    fn plan(
        &mut self,
        query: &str,
        params: &BTreeMap<String, Value>,
        budget: &mut ExternalQueryBudget,
    ) -> Result<Plan, VirtualError> {
        budget.check().map_err(exec)?;
        let (explain, text) = match explain_prefix(query) {
            Some(rest) => (true, rest),
            None => (false, query),
        };
        let parsed = budget.parse(text).map_err(|e| match e {
            ExecError::Syntax(e) => VirtualError::Syntax(e.to_string()),
            e => exec(e),
        })?;
        let parsed = &parsed.query;
        let clauses = || parsed.deep_clauses().into_iter();
        if clauses().any(is_fulltext) {
            return Err(VirtualError::FulltextUnavailable);
        }
        if clauses().any(is_vector) {
            return Err(VirtualError::VectorUnavailable);
        }
        let writes = clauses().any(Clause::writes);
        if writes {
            return Err(VirtualError::ReadOnly);
        }
        let g = &self.graph;
        if !explain && discovery::is_discovery(parsed) {
            let host = discovery::host()
                .map_err(|e| VirtualError::Source(format!("graph '{}': {e}", g.name)))?;
            let mut catalog = discovery::catalog(&g.mapping, &self.types.property_types);
            catalog.virtual_source = Some(g.mapping.source.kind().to_string());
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
            .map(Plan::Done)
            .map_err(|e| match e {
                ExecError::TimedOut
                | ExecError::MemoryLimit { .. }
                | ExecError::MemoryPoolExhausted { .. }
                | ExecError::ListTooLarge { .. }
                | ExecError::ProcessMemoryLimit { .. } => exec(e),
                e => VirtualError::Procedure(e),
            });
        }
        if !explain && clauses().any(changes::is_changes) {
            let request = changes::parse(parsed, params)?;
            let deadline = budget.deadline();
            let rows = changes::rows(
                &mut self.txn,
                &g.mapping,
                self.visibility.as_ref(),
                &request,
                budget,
            );
            let rows = match rows {
                Ok(rows) => rows,
                Err(e) => {
                    self.restart_source();
                    return Err(self.source_error(e, deadline));
                }
            };
            let host = discovery::host()
                .map_err(|e| VirtualError::Source(format!("graph '{}': {e}", g.name)))?;
            let mut params = params.clone();
            params.insert(changes::ROWS.into(), rows);
            return brainwire_cypher::run_without_graph(host.db(), &request.query, &params, budget)
                .map(Plan::Done)
                .map_err(exec);
        }
        let (snapshot, cache) = self.state(explain);
        let mut options = TranslateOptions {
            visibility_filter: self.visibility.is_some(),
            visibility: self.visibility.clone(),
            snapshot,
            then_and_now: self.txn.now().is_some(),
            now: self.txn.now().filter(|_| snapshot.is_some()),
            column_types: self.types.column_types.clone(),
            temporal: if cache.is_some() {
                g.temporal_cached.clone()
            } else {
                self.types.temporal.clone()
            },
            cache: cache.map(|c| c.alias.clone()),
            warehouse: g.warehouse.clone(),
            aggregate_columns: g.aggregate_columns.clone(),
            array_columns: g.array_columns.clone(),
            double_columns: g.double_columns.clone(),
            decimal_columns: g.decimal_columns.clone(),
            ..Default::default()
        };
        let mut t = translate(parsed, &g.mapping, params, &options).map_err(translate_error)?;
        if !explain {
            if !t.scans.is_empty() {
                let cancel = budget.cancellation();
                let lease = |bytes| budget.lease(bytes);
                let stop = crate::warehouse::Stop {
                    deadline: budget.deadline(),
                    cancel: Some(&cancel),
                };
                let deadline = budget.deadline();
                if let Err(e) = self
                    .txn
                    .redshift_reduction(&mut t, &stop, |table, col| {
                        options.array_columns.entry(table).or_default().insert(col);
                        translate(parsed, &g.mapping, params, &options).map_err(translate_error)
                    })
                    .and_then(|_| self.txn.load_scans(&t, &stop, Some(&lease)))
                {
                    self.restart_source();
                    return Err(self.source_error(e, deadline));
                }
            }
            return Ok(Plan::Sql(t));
        }
        let scans = self.txn.explain_scans(&t.scans, !self.state_hidden());
        let kind = g.mapping.source.kind();
        let snapshot = snapshot.map_or(Value::Null, |s| Value::Int(s as i64));
        let cached = match self.state_hidden() {
            true => Value::Null,
            false => Value::Bool(cache.is_some()),
        };
        Ok(Plan::Done(QueryOutput {
            fields: ["tier", "source", "snapshot", "sql", "cache"]
                .map(String::from)
                .to_vec(),
            rows: vec![vec![
                Out::Value(Value::Str("pushdown".into())),
                Out::Value(Value::Str(kind.into())),
                Out::Value(snapshot),
                Out::Value(Value::Str(t.sql + &scans)),
                Out::Value(cached),
            ]],
        }))
    }

    /// A source failure as the caller sees it: a missing table or column is diagnosed, other
    /// source errors name the graph, and an interrupt after the deadline is a timeout.
    fn source_error(&self, e: VirtualError, deadline: Option<Instant>) -> VirtualError {
        match e {
            VirtualError::Source(m)
                if m.starts_with("Catalog Error:") || m.starts_with("Binder Error:") =>
            {
                self.diagnose(m)
            }
            VirtualError::Source(m) => {
                VirtualError::Source(format!("graph '{}': {m}", self.graph.name))
            }
            // The deadline fires the interrupt: an expired deadline is a timeout, not a client
            // cancellation.
            VirtualError::Cancelled if deadline.is_some_and(|d| Instant::now() >= d) => {
                VirtualError::TimedOut
            }
            e => e,
        }
    }

    /// A catalog or binder error caused by a missing table or column names graph, table and
    /// column (a transient source error: the source changed under the mapping). Any other binder
    /// error is the query's fault: a semantic error. DuckDB 2.0 aborts the transaction on
    /// them, so it is reopened before the columns are described.
    fn diagnose(&self, message: String) -> VirtualError {
        // The error aborted the transaction (DuckDB 2.0): reopen it to describe the columns.
        // ponytail: scan charges of a warehouse source are released at the next restart.
        let _ = self.txn.reopen();
        let m = &self.graph.mapping;
        let name = &self.graph.name;
        let mut tables: Vec<(&String, &String, BTreeSet<&String>)> = vec![];
        for v in &m.nodes {
            let mut need: BTreeSet<&String> = v.key.iter().chain(v.properties.values()).collect();
            if let Some(a) = &v.acl {
                need.extend(a.columns());
            }
            tables.push((&v.label, &v.table, need));
        }
        for e in &m.edges {
            let need = e
                .key
                .iter()
                .chain(&e.source.columns)
                .chain(&e.target.columns)
                .chain(e.properties.values())
                .collect();
            tables.push((&e.rel_type, &e.table, need));
        }
        // Reading an earlier snapshot, the mapping fits the table as it is now: not a source
        // failure. Labels are the mapping's own names, which every reader has.
        let then = |of: &str, what: &str, detail: String| {
            let detail = if self.state_hidden() { "" } else { &detail };
            crate::duck::refuse(format!(
                "\"{of}\" {what} at the snapshot being read{detail}"
            ))
        };
        for (of, table, need) in tables {
            match self.txn.columns(table) {
                Err(_) if self.txn.now().is_some() => {
                    return then(of, "did not exist", format!(" (table '{table}')"));
                }
                Err(_) => {
                    return VirtualError::Source(format!(
                        "graph '{name}': table '{table}' is missing from the source: {message}"
                    ))
                }
                Ok(cols) => {
                    let have: BTreeSet<_> = cols.iter().map(|(c, _)| c).collect();
                    if let Some(c) = need.into_iter().find(|c| !have.contains(*c)) {
                        if self.txn.now().is_some() {
                            return then(
                                of,
                                "lacked a column the mapping names",
                                format!(" (table '{table}', column '{c}')"),
                            );
                        }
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
}

fn convert_row(
    m: &VirtualMapping,
    visibility: Option<&ReadVisibility>,
    columns: &[OutputColumn],
    row: Vec<Value>,
    ids: &mut Interner,
) -> Result<Vec<Out>, VirtualError> {
    let mut at = row.into_iter();
    columns
        .iter()
        .map(|c| convert(m, visibility, c, &mut at, ids))
        .collect()
}

/// One output column from the next values of `at`.
fn convert(
    m: &VirtualMapping,
    visibility: Option<&ReadVisibility>,
    c: &OutputColumn,
    at: &mut std::vec::IntoIter<Value>,
    ids: &mut Interner,
) -> Result<Out, VirtualError> {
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
                let o = convert(m, visibility, s, at, ids)?;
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
            let acl_values = if *acl { take(6) } else { vec![Value::Null; 6] };
            if all_null(&key) {
                return Ok(Out::Value(Value::Null));
            }
            let idx = label_index(label)?;
            // Every node a restricted reader gets is rechecked in Rust; a table without ACL
            // columns is a node without ACL metadata. Constant fields come from the mapping.
            if let Some(v) = visibility {
                let (node_acl, doc) = match m.nodes[idx].acl.as_ref() {
                    Some(a) => (
                        acl_with(a, &acl_values),
                        !matches!(acl_values[5], Value::Null),
                    ),
                    None => (None, false),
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
            let mut end = |label: &str, key: &[Value]| -> Result<(NodeId, String), VirtualError> {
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

pub(crate) fn translate_error(e: TranslateError) -> VirtualError {
    match e {
        TranslateError::Unsupported { construct } => VirtualError::Unsupported {
            construct: construct.into(),
        },
        TranslateError::Semantic(m) => VirtualError::Semantic(m),
        TranslateError::MissingParameter(p) => {
            VirtualError::Procedure(ExecError::ParameterMissing(p))
        }
    }
}

fn fields(t: &Translation) -> Vec<String> {
    t.columns.iter().map(|c| c.name().to_string()).collect()
}

/// A page of rows with its lease from the query pool (released when the page is dropped).
fn lease(
    budget: &ExternalQueryBudget,
    rows: Vec<Vec<Out>>,
    bytes: usize,
) -> Result<Page, VirtualError> {
    let output = QueryOutput {
        fields: vec![],
        rows,
    };
    let lease = budget
        .retain_output(&output)
        .map_err(VirtualError::Memory)?;
    Ok(Page {
        rows: output.rows,
        bytes,
        lease,
    })
}

enum Plan {
    /// Answered without reading the source rows (EXPLAIN, discovery).
    Done(QueryOutput),
    Sql(Translation),
}

/// Rows of a streamed result.
pub struct Page {
    pub rows: Vec<Vec<Out>>,
    /// Source bytes read for these rows (the measure `run` charges per row); 0 for a result
    /// answered without reading the source.
    pub bytes: usize,
    /// Keeps the page reserved from the query pool; drop it once the rows are written.
    pub lease: QueryOutputLease,
}

enum Producer {
    Done(Box<VirtualTxn>),
    Running {
        thread: JoinHandle<VirtualTxn>,
        stop: Arc<AtomicBool>,
        interrupt: Arc<duckdb::InterruptHandle>,
    },
}

/// A result being read page by page; see [`VirtualTxn::start`]. Dropping it stops the producer.
pub struct Streaming {
    fields: Vec<String>,
    pages: Option<mpsc::Receiver<Result<Page, VirtualError>>>,
    producer: Option<Producer>,
    /// `next` returned `None` or an error.
    ended: bool,
    waited: Arc<Waited>,
}

/// The time the producer spent blocked handing a page to the consumer, published so the
/// consumer can tell its own idle time from the producer's execution time.
struct Waited {
    base: Instant,
    /// Completed waits, in nanoseconds.
    total: AtomicU64,
    /// When the current wait started (nanoseconds after `base`, plus one), 0 when not waiting.
    since: AtomicU64,
}

impl Waited {
    fn new() -> Self {
        Self {
            base: Instant::now(),
            total: AtomicU64::new(0),
            since: AtomicU64::new(0),
        }
    }

    fn nanos(&self, at: Instant) -> u64 {
        u64::try_from(at.saturating_duration_since(self.base).as_nanos()).unwrap_or(u64::MAX)
    }

    fn block(&self) -> Instant {
        let now = Instant::now();
        self.since.store(self.nanos(now) + 1, Ordering::Release);
        now
    }

    fn unblock(&self, started: Instant) -> Duration {
        let waited = started.elapsed();
        let nanos = u64::try_from(waited.as_nanos()).unwrap_or(u64::MAX);
        self.total.fetch_add(nanos, Ordering::AcqRel);
        self.since.store(0, Ordering::Release);
        waited
    }

    /// Completed waits plus the one in progress.
    fn get(&self) -> Duration {
        let since = self.since.load(Ordering::Acquire);
        let current = match since {
            0 => 0,
            since => self.nanos(Instant::now()).saturating_sub(since - 1),
        };
        Duration::from_nanos(self.total.load(Ordering::Acquire).saturating_add(current))
    }
}

impl Streaming {
    pub fn fields(&self) -> &[String] {
        &self.fields
    }

    /// How long the producer has been blocked handing pages over: time spent waiting for the
    /// consumer, not executing. The query deadline is moved by exactly this.
    pub fn waited(&self) -> Duration {
        self.waited.get()
    }

    /// Blocks for the next page; `None` at the end. An error is the last item.
    // Not an `Iterator`: a page is fallible and the end hands the transaction back.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<Option<Page>, VirtualError> {
        let item = match self.pages.as_ref().map(mpsc::Receiver::recv) {
            Some(Ok(page)) => page.map(Some),
            _ => Ok(None),
        };
        self.ended = !matches!(item, Ok(Some(_)));
        item
    }

    /// Stops the producer (interrupting the source if it is still reading) and returns the
    /// transaction, still on the same snapshot; `None` if the producer panicked.
    pub fn stop(mut self) -> Option<VirtualTxn> {
        self.end(true).ok()
    }

    /// Returns the transaction once `next` has returned `None` or an error (call `stop` to end
    /// a result early).
    pub fn finish(mut self) -> Result<VirtualTxn, VirtualError> {
        debug_assert!(self.ended, "finish before the end of the result");
        self.end(false)
            .map_err(|_| VirtualError::Source("the result producer panicked".into()))
    }

    fn end(&mut self, interrupt: bool) -> std::thread::Result<VirtualTxn> {
        // A producer waiting to hand over a page sees the consumer gone and stops.
        self.pages = None;
        match self.producer.take().expect("a result ends once") {
            Producer::Done(mut txn) => {
                // No producer read the source, but the caller's watch may have interrupted it
                // while the result was planned.
                if interrupt {
                    txn.restart_source();
                }
                Ok(*txn)
            }
            Producer::Running {
                thread,
                stop,
                interrupt: handle,
            } => {
                if interrupt && !thread.is_finished() {
                    stop.store(true, Ordering::Release);
                    // Resent until the producer exits: DuckDB clears the flag when it prepares
                    // and when it starts a query, so one interrupt can be lost.
                    while !thread.is_finished() {
                        handle.interrupt();
                        std::thread::sleep(Duration::from_millis(1));
                    }
                }
                let mut txn = thread.join()?;
                // An interrupt aborts DuckDB's transaction, whoever sent it (this stop, or the
                // caller's watch on a deadline or a new command) and even after the producer
                // ended; restarting is harmless otherwise, so it always happens.
                txn.restart_source();
                Ok(txn)
            }
        }
    }
}

impl Drop for Streaming {
    fn drop(&mut self) {
        if self.producer.is_some() {
            let _ = self.end(true);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recheck_reads_null_and_empty_marker_allow_as_no_acl() {
        let jira = Value::List(vec![Value::Str("jira".into())]);
        let row = |allow: Value| [allow, Value::Null, jira.clone(), Value::Null, Value::Null];
        assert_eq!(acl_of(&row(Value::Null)), None);
        let marker = Value::List(vec![Value::Null, Value::Str(String::new())]);
        assert_eq!(acl_of(&row(marker)), None);
        let empty = acl_of(&row(Value::List(vec![]))).unwrap();
        assert_eq!(empty.connector_ids, ["jira"]);
    }
}
