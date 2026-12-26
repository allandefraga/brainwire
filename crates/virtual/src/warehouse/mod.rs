//! Warehouse sources read live (docs/design/2026-12-07-warehouse-sources.md): Redshift over the
//! PostgreSQL protocol, Databricks over the SQL Statement Execution API. A [`Scan`] is fetched
//! into a DuckDB temp table of the transaction's connection; DuckDB computes the rest.
pub(crate) mod databricks;
mod redshift;

use crate::duck::ColumnType;
use crate::error::VirtualError;
use crate::mapping::{SourceSpec, VirtualMapping};
use crate::pushdown::{
    agg_column, group_column, part_alias, part_column, split_part, AggFn, Pred, Scan,
};
use crate::sql::quote_ident;
use brainwire_core::value::Value;
use brainwire_cypher::exec::QueryOutputLease;
use duckdb::Connection;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

/// A Delta table's history, newest first: `(version, commit time, operation)`.
pub type History = Vec<(u64, String, String)>;

/// `server.virtual_warehouse_max_rows`: the most rows one scan may fetch.
static MAX_ROWS: AtomicU64 = AtomicU64::new(1_000_000);

pub fn set_max_rows(n: u64) {
    MAX_ROWS.store(n.max(1), Ordering::Relaxed);
}

pub fn max_rows() -> u64 {
    MAX_ROWS.load(Ordering::Relaxed)
}

/// Redshift connection pool settings (`server.virtual_warehouse_pool_*`): idle seconds, and the
/// most idle connections kept (0 turns the pool off).
pub use redshift::{close_idle as close_idle_connections, idle_connections, set_pool};

/// The most bytes one scan may read (the server sets it to `virtual_duckdb_memory_mib`): the row
/// cap alone does not bound a wide table.
static MAX_BYTES: AtomicU64 = AtomicU64::new(1 << 30);

pub fn set_max_scan_bytes(n: u64) {
    MAX_BYTES.store(n.max(1), Ordering::Relaxed);
}

pub(crate) fn max_scan_bytes() -> u64 {
    MAX_BYTES.load(Ordering::Relaxed)
}

/// The size of text rows: each value's length and 16 bytes per cell.
fn text_bytes(rows: &[Vec<Option<String>>]) -> u64 {
    rows.iter()
        .flatten()
        .map(|v| 16 + v.as_ref().map_or(0, |s| s.len() as u64))
        .sum()
}

/// The size of text rows when it exceeds `max` bytes.
fn over_bytes(rows: &[Vec<Option<String>>], max: u64) -> Option<u64> {
    let n = text_bytes(rows);
    (n > max).then_some(n)
}

pub(crate) fn too_many_bytes(table: &str, max: u64) -> VirtualError {
    VirtualError::TooLarge(format!(
        "a scan of warehouse table \"{table}\" read more than {max} bytes \
         (server.virtual_duckdb_memory_mib); add a selective filter, run large aggregates \
         as SQL in the warehouse, or lower server.virtual_warehouse_max_rows for a wide table"
    ))
}

/// IN-list values in the column's own kind, so `1` and `1.0` on an integer column are one value
/// (and fall in one part of a split list).
fn normalized(values: &[Value], kind: &ColumnType) -> Vec<Value> {
    values
        .iter()
        .map(|v| match (kind, v) {
            (ColumnType::Integer, Value::Float(f))
                if f.fract() == 0.0 && (i64::MIN as f64..i64::MAX as f64).contains(f) =>
            {
                Value::Int(*f as i64)
            }
            (ColumnType::Float, Value::Int(i)) => Value::Float(*i as f64),
            (_, v) => v.clone(),
        })
        .collect()
}

/// The `LIMIT` a scan sends: its pushed limit, at most one past the cap.
fn scan_limit(pushed: Option<u64>, cap: u64) -> u64 {
    // `LIMIT` is a BIGINT on both warehouses; an "unlimited" cap must not wrap to 0.
    let cap = cap.saturating_add(1).min(i64::MAX as u64 - 1);
    pushed.unwrap_or(cap).min(cap)
}

/// Above this many distinct values, a semi-join restriction is not pushed (the scan is read
/// without it and the join filters locally).
pub(crate) const SEMI_JOIN_MAX: usize = 10_000;

/// A remote column: its DuckDB type in the temp table and the type the translator sees.
#[derive(Debug, Clone)]
pub(crate) struct RemoteColumn {
    pub name: String,
    pub duck: String,
    /// The remote value is text holding a JSON array of strings (a list column).
    pub json_list: bool,
    pub kind: ColumnType,
    /// The warehouse compares it like DuckDB, or wider (a character or numeric column): a
    /// predicate on it may be pushed. `SUPER`, `json` or `uuid` compare by their own rules.
    pub pushable: bool,
    /// How an ACL prefilter ([`Pred::AclAny`]) searches this list column; `None`: it cannot.
    pub search: Option<ListSearch>,
}

/// How a warehouse finds a string in a list column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ListSearch {
    /// Character text holding a JSON array: a substring search for `"needle"`.
    JsonText,
    /// A native array of strings (Databricks `ARRAY<STRING>`): `array_contains`.
    Array,
}

/// The JSON spelling a text search looks for: `"needle"` (needles are `acl_needle_safe`).
pub(crate) fn json_needle(n: &str) -> String {
    format!("\"{n}\"")
}

/// When a fetch should stop: the query's deadline or its cancellation flag.
pub struct Stop<'a> {
    pub deadline: Option<Instant>,
    pub cancel: Option<&'a AtomicBool>,
}

/// Reserves bytes from the query's memory budget until the returned lease drops
/// (`ExternalQueryBudget::lease`). Not `Sync`: it belongs to the query's own thread.
pub type Lease<'a> = dyn Fn(usize) -> Result<QueryOutputLease, brainwire_cypher::ExecError> + 'a;

/// Reserves `bytes` through `lease`, or fails with the query's memory-limit error; `None` charges
/// nothing (a caller without a budget).
fn reserve(lease: Option<&Lease>, bytes: u64) -> Result<Option<QueryOutputLease>, VirtualError> {
    let n = usize::try_from(bytes).unwrap_or(usize::MAX);
    lease
        .map(|lease| lease(n).map_err(crate::graph::exec))
        .transpose()
}

impl Stop<'_> {
    /// Never stops (an offline run).
    pub fn none() -> Self {
        Stop {
            deadline: None,
            cancel: None,
        }
    }

    pub(crate) fn now(&self) -> Option<VirtualError> {
        if self.deadline.is_some_and(|d| Instant::now() >= d) {
            return Some(VirtualError::TimedOut);
        }
        if self.cancel.is_some_and(|c| c.load(Ordering::Acquire)) {
            return Some(VirtualError::Cancelled);
        }
        None
    }
}

pub(crate) fn wh_err(m: impl Into<String>) -> VirtualError {
    VirtualError::Warehouse(m.into())
}

pub(crate) fn src(m: impl std::fmt::Display) -> VirtualError {
    VirtualError::Source(m.to_string())
}

/// The DuckDB type and Cypher-facing kind of a remote column. `text` is a string type (its
/// values may be JSON arrays when `list`).
fn column(name: &str, duck: String, text: bool, pushable: bool, list: bool) -> RemoteColumn {
    if list && text {
        return RemoteColumn {
            name: name.into(),
            duck: "VARCHAR[]".into(),
            json_list: true,
            kind: ColumnType::StringList,
            pushable: false,
            // Character text only: SUPER or json is not searched as text.
            search: pushable.then_some(ListSearch::JsonText),
        };
    }
    let kind = crate::duck::parse_column_type(&duck);
    RemoteColumn {
        name: name.into(),
        search: (list && duck == "VARCHAR[]").then_some(ListSearch::Array),
        duck,
        json_list: false,
        kind,
        pushable,
    }
}

/// The ACL list columns of each table: they hold JSON arrays of strings in a text column.
pub fn list_columns(m: &VirtualMapping) -> BTreeMap<String, BTreeSet<String>> {
    let mut out: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for n in &m.nodes {
        if let Some(a) = &n.acl {
            let lists = a.list_columns().cloned();
            out.entry(n.table.clone()).or_default().extend(lists);
        }
    }
    out
}

enum Backend {
    Redshift(redshift::Redshift),
    Databricks(databricks::Databricks),
}

/// A warehouse source: connection settings, the described tables, the list columns.
pub struct Remote {
    backend: Backend,
    tables: BTreeMap<String, String>,
    lists: BTreeMap<String, BTreeSet<String>>,
    described: Mutex<HashMap<String, Arc<Vec<RemoteColumn>>>>,
}

impl Remote {
    pub fn open(
        spec: &SourceSpec,
        lists: BTreeMap<String, BTreeSet<String>>,
        credentials: Option<&crate::credentials::Credentials>,
    ) -> Result<Option<Self>, VirtualError> {
        let backend = match spec {
            SourceSpec::Redshift { .. } => {
                Backend::Redshift(redshift::Redshift::new(spec, credentials)?)
            }
            SourceSpec::Databricks { .. } => {
                Backend::Databricks(databricks::Databricks::new(spec, credentials)?)
            }
            _ => return Ok(None),
        };
        Ok(Some(Self {
            backend,
            tables: spec.warehouse_tables().cloned().unwrap_or_default(),
            lists,
            described: Mutex::new(HashMap::new()),
        }))
    }

    pub fn tables(&self) -> BTreeSet<String> {
        self.tables.keys().cloned().collect()
    }

    pub fn kind(&self) -> &'static str {
        match self.backend {
            Backend::Redshift(_) => "redshift",
            Backend::Databricks(_) => "databricks",
        }
    }

    fn remote_name(&self, table: &str) -> Result<&str, VirtualError> {
        self.tables.get(table).map(String::as_str).ok_or_else(|| {
            VirtualError::Mapping(format!(
                "table \"{table}\" is not declared in source.tables"
            ))
        })
    }

    /// The remote table's columns (read once per process).
    pub(crate) fn describe(&self, table: &str) -> Result<Arc<Vec<RemoteColumn>>, VirtualError> {
        if let Some(c) = self.described.lock().map_err(src)?.get(table) {
            return Ok(c.clone());
        }
        let remote = self.remote_name(table)?;
        let lists = self.lists.get(table).cloned().unwrap_or_default();
        let raw = match &self.backend {
            Backend::Redshift(r) => r.describe(remote)?,
            Backend::Databricks(d) => d.describe(remote)?,
        };
        if raw.is_empty() {
            return Err(src(format!(
                "table \"{table}\" ({remote}) does not exist in the warehouse or has no columns"
            )));
        }
        let cols: Vec<RemoteColumn> = raw
            .into_iter()
            .map(|(name, duck, text, pushable)| {
                let list = lists.contains(&name);
                column(&name, duck, text, pushable, list)
            })
            .collect();
        let cols = Arc::new(cols);
        self.described
            .lock()
            .map_err(src)?
            .insert(table.into(), cols.clone());
        Ok(cols)
    }

    /// Columns the warehouse compares and aggregates like DuckDB: not `SUPER`, `json` or `uuid`
    /// (Redshift), and not a list held as JSON text.
    pub fn exact_columns(&self, table: &str) -> Result<BTreeSet<String>, VirtualError> {
        Ok(self
            .describe(table)?
            .iter()
            .filter(|c| c.pushable && !c.json_list)
            .map(|c| c.name.clone())
            .collect())
    }

    /// List columns the warehouse holds as native string arrays (Databricks `ARRAY<STRING>`):
    /// an ACL over one is evaluated exactly by the warehouse ([`Pred::AclExact`]).
    pub fn array_columns(&self, table: &str) -> Result<BTreeSet<String>, VirtualError> {
        Ok(self
            .describe(table)?
            .iter()
            .filter(|c| c.search == Some(ListSearch::Array))
            .map(|c| c.name.clone())
            .collect())
    }

    /// Float columns of double precision (Redshift `double precision`, Databricks `DOUBLE`),
    /// as opposed to `REAL` / `FLOAT`. A decimal with a scale compares with a float in double
    /// precision, in the warehouse as in DuckDB.
    pub fn double_columns(&self, table: &str) -> Result<BTreeSet<String>, VirtualError> {
        Ok(self
            .describe(table)?
            .iter()
            .filter(|c| {
                c.duck == "DOUBLE" || (c.duck.starts_with("DECIMAL") && c.kind == ColumnType::Float)
            })
            .map(|c| c.name.clone())
            .collect())
    }

    /// The columns a scan reads: its table's, or every joined part's under its qualified name.
    fn scan_columns(&self, scan: &Scan) -> Result<Arc<Vec<RemoteColumn>>, VirtualError> {
        let Some(j) = &scan.join else {
            return self.describe(&scan.table);
        };
        let mut out = vec![];
        for (p, t) in j.tables.iter().enumerate() {
            for c in self.describe(t)?.iter() {
                let mut c = c.clone();
                c.name = part_column(p, &c.name);
                out.push(c);
            }
        }
        Ok(Arc::new(out))
    }

    /// `DECIMAL(p,s)` columns with a scale (read as floats), and their scale `s`.
    pub fn decimal_columns(&self, table: &str) -> Result<BTreeMap<String, u32>, VirtualError> {
        Ok(self
            .describe(table)?
            .iter()
            .filter(|c| c.kind == ColumnType::Float)
            .filter_map(|c| {
                let inner = c.duck.strip_prefix("DECIMAL(")?.strip_suffix(')')?;
                let scale: u32 = inner.split_once(',')?.1.trim().parse().ok()?;
                Some((c.name.clone(), scale))
            })
            .collect())
    }

    pub fn remote_columns(&self, table: &str) -> Result<Vec<(String, ColumnType)>, VirtualError> {
        Ok(self
            .describe(table)?
            .iter()
            .map(|c| (c.name.clone(), c.kind.clone()))
            .collect())
    }

    pub fn session(self: &Arc<Self>) -> Session {
        Session {
            remote: self.clone(),
            state: match &self.backend {
                Backend::Redshift(_) => State::Redshift(None),
                Backend::Databricks(_) => State::Databricks(HashMap::new()),
            },
            broken: None,
            held: Vec::new(),
        }
    }

    /// The statement a scan sends, values as placeholders (`EXPLAIN`); `pin` is the table's
    /// Delta version when the transaction has read it (`Some(None)`: no history, latest).
    fn explain(&self, scan: &Scan, pin: Option<Option<u64>>) -> String {
        let Ok(remote) = self.remote_name(&scan.table) else {
            return String::new();
        };
        let limit = scan_limit(scan.limit, max_rows());
        match &self.backend {
            Backend::Redshift(_) => {
                let widen = self
                    .scan_columns(scan)
                    .map(|c| widened(&c))
                    .unwrap_or_default();
                redshift::select(remote, scan, &scan.preds, limit, true, &widen).0
            }
            Backend::Databricks(_) => {
                let sql =
                    databricks::select(remote, pin.flatten(), scan, &scan.preds, limit, true).0;
                match pin {
                    Some(None) => sql + " /* no Delta history: latest state */",
                    _ => sql,
                }
            }
        }
    }

    /// A statement returning one count, in the warehouse dialect (`vgraph create` checks).
    pub fn count_sql(&self, sql: &str) -> Result<u64, VirtualError> {
        match &self.backend {
            Backend::Redshift(r) => r.count(sql),
            Backend::Databricks(d) => d.count(sql),
        }
    }

    /// An identifier quoted in the warehouse dialect.
    pub fn quote(&self, ident: &str) -> String {
        match &self.backend {
            Backend::Redshift(_) => quote_ident(ident),
            Backend::Databricks(_) => databricks::quote(ident),
        }
    }

    pub fn qualified(&self, table: &str) -> Result<String, VirtualError> {
        let remote = self.remote_name(table)?;
        Ok(remote
            .split('.')
            .map(|p| self.quote(p))
            .collect::<Vec<_>>()
            .join("."))
    }
}

enum State {
    /// The session opened on the first scan, holding the transaction's snapshot.
    Redshift(Option<Box<redshift::Session>>),
    /// Each table's Delta version, read on its first scan.
    Databricks(HashMap<String, Option<u64>>),
}

/// One Brainwire transaction's view of the warehouse.
pub struct Session {
    remote: Arc<Remote>,
    state: State,
    /// Why later reads must fail: a cancelled or failed remote transaction cannot keep its
    /// snapshot, and silently taking a new one would break one snapshot per transaction.
    broken: Option<String>,
    /// What the scans' temp tables cost the query's memory budget, until they are dropped (the
    /// next statement or bind batch loads) or the transaction ends.
    held: Vec<QueryOutputLease>,
}

/// Rows a fetch delivers: text (Redshift) or Arrow batches (Databricks).
pub(crate) enum Rows {
    Text(Vec<Vec<Option<String>>>),
    /// The batches, and the bytes downloaded for them.
    Arrow(Vec<duckdb::arrow::record_batch::RecordBatch>, u64),
}

/// Redshift REAL columns, read as FLOAT8 (see `redshift::select`).
fn widened(cols: &[RemoteColumn]) -> Vec<String> {
    cols.iter()
        .filter(|c| c.duck == "FLOAT")
        .map(|c| c.name.clone())
        .collect()
}

/// A scan's select list, and its ` GROUP BY ...` (empty for a plain scan); `col` renders a
/// column the scan reads, `quote` an output name.
pub(crate) fn items(
    scan: &Scan,
    col: &dyn Fn(&str) -> String,
    quote: &dyn Fn(&str) -> String,
) -> (Vec<String>, String) {
    let Some(a) = &scan.aggregate else {
        let cols = scan
            .columns
            .iter()
            .map(|c| match col(c) {
                read if read == quote(c) => read,
                read => format!("{read} AS {}", quote(c)),
            })
            .collect();
        return (cols, String::new());
    };
    let mut groups: Vec<String> = a.groups.iter().map(|g| col(g)).collect();
    let mut cols = match &scan.join {
        // A joined scan names its groups: two parts may have columns of one name.
        Some(_) => groups
            .iter()
            .enumerate()
            .map(|(i, g)| format!("{g} AS {}", quote(&group_column(i))))
            .collect(),
        None => groups.clone(),
    };
    for (i, x) in a.aggs.iter().enumerate() {
        cols.push(format!("{} AS {}", x.sql(col), quote(&agg_column(i))));
    }
    // A string group also groups by its bytes' hash: a collation that calls two strings equal
    // (padding, case) cannot merge them.
    if let Some(j) = &scan.join {
        groups.extend(j.hashed.iter().map(|h| format!("md5({})", col(h))));
    }
    let group = match groups.is_empty() {
        true => String::new(),
        false => format!(" GROUP BY {}", groups.join(", ")),
    };
    (cols, group)
}

/// A column a scan reads: a joined scan's is qualified by its part's alias.
pub(crate) fn column_ref(c: &str, quote: &dyn Fn(&str) -> String) -> String {
    match split_part(c) {
        Some((p, c)) => format!("{}.{}", quote(&part_alias(p)), quote(c)),
        None => quote(c),
    }
}

/// A scan's `FROM` list (`own`: its table, as the dialect writes it) and the join's equalities;
/// `table` writes a joined part's remote name at its pinned version.
pub(crate) fn from_clause(
    scan: &Scan,
    own: String,
    table: &dyn Fn(&str, Option<u64>) -> String,
    quote: &dyn Fn(&str) -> String,
) -> (String, Vec<String>) {
    let Some(j) = &scan.join else {
        return (own, vec![]);
    };
    let from = j
        .remotes
        .iter()
        .enumerate()
        .map(|(p, (r, v))| format!("{} AS {}", table(r, *v), quote(&part_alias(p))))
        .collect::<Vec<_>>()
        .join(", ");
    let on =
        j.on.iter()
            .map(|(a, b)| format!("{} = {}", column_ref(a, quote), column_ref(b, quote)))
            .collect();
    (from, on)
}

/// The columns an aggregate scan fetches: each group column as described, then each aggregate
/// in the type DuckDB's own aggregate of that column has (a sum of an integer is a `HUGEINT`,
/// of a `DECIMAL(p,0)` a `DECIMAL(38,0)`; `min` and `max` keep the column's type).
fn agg_outputs(scan: &Scan, cols: &[RemoteColumn]) -> Result<Vec<RemoteColumn>, VirtualError> {
    let find = |c: &str| {
        cols.iter()
            .find(|r| r.name == c)
            .cloned()
            .ok_or_else(|| src(format!("table \"{}\" has no column \"{c}\"", scan.table)))
    };
    let Some(a) = &scan.aggregate else {
        return scan.columns.iter().map(|c| find(c)).collect();
    };
    let mut out = a
        .groups
        .iter()
        .enumerate()
        .map(|(i, g)| {
            let mut c = find(g)?;
            if scan.join.is_some() {
                c.name = group_column(i);
            }
            Ok(c)
        })
        .collect::<Result<Vec<_>, VirtualError>>()?;
    for (i, x) in a.aggs.iter().enumerate() {
        let source = x.column.as_deref().map(find).transpose()?;
        let duck = match (x.func, &source) {
            (AggFn::Count, _) => "BIGINT".to_string(),
            (AggFn::Sum, Some(c)) if c.duck.starts_with("DECIMAL") => "DECIMAL(38,0)".into(),
            (AggFn::Sum, _) => "HUGEINT".into(),
            (AggFn::SumScaled(s), _) => format!("DECIMAL(38,{s})"),
            (AggFn::Min | AggFn::Max, Some(c)) => c.duck.clone(),
            (AggFn::Min | AggFn::Max, None) => return Err(src("min or max of no column")),
        };
        out.push(column(&agg_column(i), duck, false, false, false));
    }
    Ok(out)
}

/// The source columns a scan reads (for an aggregate: its group and argument columns).
fn read_columns(scan: &Scan) -> Vec<&str> {
    match &scan.aggregate {
        None => scan.columns.iter().map(String::as_str).collect(),
        Some(a) => a
            .groups
            .iter()
            .chain(a.aggs.iter().filter_map(|x| x.column.as_ref()))
            .map(String::as_str)
            .collect(),
    }
}

/// The longest IN list split into statements of at most `size` values, each value in one
/// statement only (a value in two would fetch its rows twice); another IN list longer than
/// `size` is dropped (filtered locally).
fn chunks(preds: &[Pred], size: usize) -> Vec<Vec<Pred>> {
    let preds: Vec<Pred> = preds
        .iter()
        .map(|p| match in_list(p) {
            Some(v) => {
                let mut seen = std::collections::HashSet::new();
                let unique = v
                    .iter()
                    .filter(|x| seen.insert(format!("{x:?}")))
                    .cloned()
                    .collect();
                with_list(p, unique)
            }
            None => p.clone(),
        })
        .collect();
    let big = preds
        .iter()
        .enumerate()
        .filter_map(|(i, p)| in_list(p).map(|v| (i, v.len())))
        .max_by_key(|(_, n)| *n)
        .filter(|(_, n)| *n > size)
        .map(|(i, _)| i);
    let rest: Vec<Pred> = preds
        .iter()
        .enumerate()
        .filter(|(i, p)| Some(*i) != big && in_list(p).is_none_or(|v| v.len() <= size))
        .map(|(_, p)| p.clone())
        .collect();
    match big.map(|i| &preds[i]) {
        Some(p) => in_list(p)
            .expect("an IN list")
            .chunks(size)
            .map(|part| {
                let mut ps = rest.clone();
                ps.push(with_list(p, part.to_vec()));
                ps
            })
            .collect(),
        None => vec![rest],
    }
}

/// `column` (quoted) through `functions`, innermost first: `lower(trim("email"))`. Both
/// warehouses spell `lower` and `trim` (spaces at both ends) as DuckDB does.
pub(crate) fn wrapped(functions: &[String], column: &str) -> String {
    functions.iter().fold(column.to_string(), |e, f| {
        format!("{}({e})", f.to_uppercase())
    })
}

/// The values of an `IN` predicate, plain or normalized.
fn in_list(p: &Pred) -> Option<&Vec<Value>> {
    match p {
        Pred::In(_, v) | Pred::InNorm(_, _, v) => Some(v),
        _ => None,
    }
}

/// `p`, an `IN` predicate, with `values` instead.
fn with_list(p: &Pred, values: Vec<Value>) -> Pred {
    match p {
        Pred::InNorm(c, f, _) => Pred::InNorm(c.clone(), f.clone(), values),
        Pred::In(c, _) => Pred::In(c.clone(), values),
        p => p.clone(),
    }
}

impl Session {
    pub fn remote(&self) -> &Remote {
        &self.remote
    }

    /// Decide whether an allow-only JSON column can be treated as an
    /// exact list for this statement. Never cache the proof across snapshots.
    pub(crate) fn exact_json(
        &mut self,
        table: &str,
        column: &str,
        principals: &[String],
        stop: &Stop,
    ) -> Result<bool, VirtualError> {
        if principals.is_empty()
            || !principals.iter().all(|p| redshift::simple_token(p))
            || !self
                .remote
                .describe(table)?
                .iter()
                .any(|c| c.name == column && c.search == Some(ListSearch::JsonText))
        {
            return Ok(false);
        }
        let sql = redshift::check_list(self.remote.remote_name(table)?, column);
        let (Backend::Redshift(r), State::Redshift(session)) =
            (&self.remote.backend, &mut self.state)
        else {
            return Ok(false);
        };
        if let Some(reason) = &self.broken {
            return Err(src(reason.clone()));
        }
        if session.is_none() {
            *session = Some(Box::new(r.begin(stop)?));
        }
        let rows = session
            .as_mut()
            .expect("opened above")
            .query(&sql, stop)
            .inspect_err(|_| {
                self.broken = Some("warehouse ACL validation failed".into());
            })?;
        Ok(matches!(rows,Rows::Text(r) if r.is_empty()))
    }

    /// The scans' temp tables are gone: gives their memory back to the query's budget.
    pub(crate) fn release_scans(&mut self) {
        self.held.clear();
    }

    pub fn explain(&self, scan: &Scan, pins: bool) -> String {
        let pin = |table: &str| match &self.state {
            State::Databricks(versions) if pins => self
                .remote
                .remote_name(table)
                .ok()
                .and_then(|n| versions.get(n).copied()),
            _ => None,
        };
        let mut scan = scan.clone();
        if let Some(j) = &mut scan.join {
            j.remotes = j
                .tables
                .iter()
                .map(|t| {
                    let name = self.remote.remote_name(t).unwrap_or(t).to_string();
                    (name, pin(t).flatten())
                })
                .collect();
        }
        self.remote.explain(&scan, pin(&scan.table))
    }

    /// Databricks: pins the tables of all `scans` to their Delta versions at once, one
    /// `DESCRIBE HISTORY` per unpinned table, in parallel. A table is still pinned once per
    /// transaction; Redshift pins nothing here.
    pub(crate) fn pin_all(&mut self, scans: &[Scan], stop: &Stop) -> Result<(), VirtualError> {
        let (Backend::Databricks(d), State::Databricks(versions)) =
            (&self.remote.backend, &mut self.state)
        else {
            return Ok(());
        };
        // A query already stopped (a reset, a spent deadline) sends nothing, as a scan would not.
        if let Some(e) = stop.now() {
            return Err(e);
        }
        let mut names = BTreeSet::new();
        // A scan that reads nothing (`LIMIT 0`) is not sent, so it pins nothing.
        for s in scans
            .iter()
            .filter(|s| s.limit != Some(0) || s.aggregate.is_some())
        {
            let parts = s
                .join
                .as_ref()
                .map(|j| j.tables.as_slice())
                .unwrap_or_default();
            for t in std::iter::once(&s.table).chain(parts) {
                let n = self.remote.remote_name(t)?;
                if !versions.contains_key(n) {
                    names.insert(n.to_string());
                }
            }
        }
        // In chunks of 8 concurrent statements; a chunk with a failure ends the pinning.
        let names: Vec<String> = names.into_iter().collect();
        for chunk in names.chunks(8) {
            let found: Vec<(String, Result<Option<u64>, VirtualError>)> =
                std::thread::scope(|sc| {
                    let ask = move |n: &String| (n.clone(), d.version(n, stop));
                    let jobs: Vec<_> = chunk
                        .iter()
                        .map(|n| (n, brainwire_core::threads::spawn_scoped(sc, move || ask(n))))
                        .collect();
                    jobs.into_iter()
                        .map(|(n, job)| match job {
                            Ok(j) => j.join().unwrap_or_else(|p| std::panic::resume_unwind(p)),
                            // The system gave no thread: one after the other.
                            Err(_) => ask(n),
                        })
                        .collect()
                });
            for (n, r) in found {
                versions.insert(n, r?);
            }
        }
        Ok(())
    }

    /// Creates the scan's temp table empty, reading nothing.
    pub(crate) fn empty(&mut self, conn: &Connection, scan: &Scan) -> Result<(), VirtualError> {
        // Only a reader who sees nothing reads empty scans, and its aggregates stay local; an
        // empty grouped table would turn a count of 0 into no row.
        if scan.aggregate.is_some() {
            return Err(wh_err(format!(
                "internal: the aggregate over warehouse table \"{}\" has no empty form",
                scan.table
            )));
        }
        let cols = self.remote.describe(&scan.table)?;
        let defs: Vec<String> = scan
            .columns
            .iter()
            .filter_map(|c| cols.iter().find(|r| &r.name == c))
            .map(|c| format!("{} {}", quote_ident(&c.name), c.duck))
            .collect();
        conn.execute_batch(&format!(
            "DROP TABLE IF EXISTS temp.main.{t}; CREATE TEMP TABLE {t} ({});",
            defs.join(", "),
            t = quote_ident(&scan.temp)
        ))
        .map_err(|e| src(e.to_string()))
    }

    /// `scan` with each joined part's remote name and version (Databricks pins a table once
    /// per transaction).
    fn joined_remotes(&mut self, scan: &Scan, stop: &Stop) -> Result<Scan, VirtualError> {
        let mut scan = scan.clone();
        let Some(j) = &mut scan.join else {
            return Ok(scan);
        };
        j.remotes.clear();
        for t in &j.tables {
            let name = self.remote.remote_name(t)?.to_string();
            let version = match (&self.remote.backend, &mut self.state) {
                (Backend::Databricks(d), State::Databricks(versions)) => {
                    match versions.get(&name) {
                        Some(v) => *v,
                        None => {
                            let v = d.version(&name, stop)?;
                            versions.insert(name.clone(), v);
                            v
                        }
                    }
                }
                _ => None,
            };
            j.remotes.push((name, version));
        }
        Ok(scan)
    }

    /// Fetches `scan` (plus `extra`, a semi-join restriction) into its temp table on `conn`.
    /// Returns the rows fetched.
    pub(crate) fn fetch(
        &mut self,
        conn: &Connection,
        scan: &Scan,
        extra: Option<Pred>,
        stop: &Stop,
        lease: Option<&Lease>,
        reduce: bool,
    ) -> Result<u64, VirtualError> {
        if let Some(why) = &self.broken {
            return Err(src(why.clone()));
        }
        // `LIMIT 0` (or a join with no rows): nothing to ask the warehouse.
        if scan.limit == Some(0) && scan.aggregate.is_none() {
            self.empty(conn, scan)?;
            return Ok(0);
        }
        let remote = self.remote.clone();
        let resolved;
        let scan = match &scan.join {
            Some(_) => {
                resolved = self.joined_remotes(scan, stop)?;
                &resolved
            }
            None => scan,
        };
        let cols = remote.scan_columns(scan)?;
        let wanted = agg_outputs(scan, &cols)?;
        if let Some(c) = read_columns(scan)
            .into_iter()
            .filter_map(|n| cols.iter().find(|c| c.name == n))
            .find(|c| matches!(&c.kind, ColumnType::Other(t) if !t.starts_with("DECIMAL")))
        {
            return Err(wh_err(format!(
                "table \"{}\": column \"{}\" has a warehouse type Brainwire does not read ({:?})",
                scan.table, c.name, c.kind
            )));
        }
        let defs: Vec<String> = wanted
            .iter()
            .map(|c| format!("{} {}", quote_ident(&c.name), c.duck))
            .collect();
        conn.execute_batch(&format!(
            "DROP TABLE IF EXISTS temp.main.{t}; CREATE TEMP TABLE {t} ({});",
            defs.join(", "),
            t = quote_ident(&scan.temp)
        ))
        .map_err(|e| src(e.to_string()))?;
        let mut preds = scan.preds.clone();
        preds.extend(extra);
        // A column the warehouse compares by other rules (SUPER, json, uuid) is filtered locally.
        let pushable = |c: &str| cols.iter().any(|w| w.name == c && w.pushable);
        let before = preds.len();
        preds.retain(|p| match p {
            Pred::Cmp(c, ..)
            | Pred::In(c, _)
            | Pred::InNorm(c, ..)
            | Pred::Null(c, _)
            | Pred::NotNan(c) => pushable(c),
            Pred::AclAny(terms) => terms.iter().all(|t| {
                cols.iter()
                    .any(|w| w.name == t.column && w.search.is_some())
            }),
            Pred::AclExact { column, .. } => cols.iter().any(|w| {
                &w.name == column
                    && (w.search == Some(ListSearch::Array)
                        || (remote.kind() == "redshift" && w.search == Some(ListSearch::JsonText)))
            }),
        });
        for p in &mut preds {
            if let Pred::AclAny(terms) = p {
                for t in terms {
                    t.array = cols
                        .iter()
                        .any(|w| w.name == t.column && w.search == Some(ListSearch::Array));
                }
            }
        }
        for p in &mut preds {
            if let Pred::In(c, values) = p {
                if let Some(w) = cols.iter().find(|w| &w.name == c) {
                    *values = normalized(values, &w.kind);
                }
            }
        }
        let mut dropped = preds.len() < before;
        // An empty IN list (a semi-join partner without rows) matches nothing: nothing to send.
        // (An aggregate's filter never has one: it would still return a row of counts.)
        if scan.aggregate.is_none()
            && preds
                .iter()
                .any(|p| in_list(p).is_some_and(|v| v.is_empty()))
        {
            return Ok(0);
        }
        let cap = max_rows();
        let name = remote.remote_name(&scan.table)?.to_string();
        let mut total = 0u64;
        let size = match remote.backend {
            Backend::Redshift(_) => redshift::IN_CHUNK,
            Backend::Databricks(_) => databricks::IN_CHUNK,
        };
        if let Backend::Redshift(_) = remote.backend {
            // A value Redshift could read differently (a backslash) cannot be written: its
            // predicate, a whole IN list included, stays local rather than split around it.
            let before = preds.len();
            preds.retain(|p| {
                redshift::select(&name, scan, std::slice::from_ref(p), 1, false, &[]).1 == 0
            });
            dropped |= preds.len() < before;
        }
        let parts = chunks(&preds, size);
        // A pushed LIMIT is exact only when every predicate went with it: a dropped one (an
        // oversized IN list, a value that cannot be written) leaves rows the local filter drops.
        dropped |= parts.iter().any(|p| p.len() < preds.len());
        // The planner pushes an aggregate only with a filter that goes whole, in one statement:
        // anything else would be a wrong count, never a slower one.
        if scan.aggregate.is_some() && (dropped || parts.len() != 1) {
            return Err(wh_err(format!(
                "internal: the aggregate over warehouse table \"{}\" cannot be sent whole",
                scan.table
            )));
        }
        // Several statements: each keeps only the rows whose value is in its own chunk by
        // DuckDB's comparison, so a row a warehouse matches through two chunks (`'a'` and
        // `'A'` under a case-insensitive collation) enters once.
        let split = parts.len() > 1;
        // A join's first batch is all or nothing: split, each statement would bound its own
        // rows, and the batch would neither be whole nor say it was cut.
        let pushed_limit = scan
            .limit
            .filter(|_| !dropped && !(split && scan.probe.is_some()));
        let limit = scan_limit(pushed_limit, cap);
        let mut read = 0u64;
        for part in parts {
            if let Some(e) = stop.now() {
                return Err(e);
            }
            // The warehouse snapshot lives in the session. Committing DuckDB
            // between pages frees each dropped staging table and lets its
            // buffer manager spill the accumulated destination. Pages also serve a reader's
            // filter the warehouse was not sent: only the rows it keeps are loaded, and only
            // they count against the cap.
            let visible = scan.visible.as_deref();
            if (reduce || visible.is_some()) && pushed_limit.is_none_or(|n| n > cap) {
                let (sql, params) = match (&remote.backend, &mut self.state) {
                    (Backend::Redshift(_), _) => (
                        redshift::select(&name, scan, &part, limit, false, &widened(&cols)).0,
                        vec![],
                    ),
                    (Backend::Databricks(d), State::Databricks(versions)) => {
                        let version = match versions.get(&name) {
                            Some(v) => *v,
                            None => {
                                let v = d.version(&name, stop)?;
                                versions.insert(name.clone(), v);
                                v
                            }
                        };
                        databricks::select(&name, version, scan, &part, limit, false)
                    }
                    _ => unreachable!("backend matches session"),
                };
                let sql = match pushed_limit {
                    Some(n) => format!("{} LIMIT {n}", unlimited(sql)),
                    None => unlimited(sql),
                };
                let dest = format!("temp.main.{}", quote_ident(&scan.temp));
                let stage = format!("{}_stage", scan.temp);
                let only = match (split, part.last()) {
                    (true, Some(Pred::In(c, values))) => {
                        Some((c.as_str(), &[][..], values.as_slice()))
                    }
                    (true, Some(Pred::InNorm(c, f, values))) => {
                        Some((c.as_str(), f.as_slice(), values.as_slice()))
                    }
                    _ => None,
                };
                self.stream(&scan.table, &sql, params, stop, &mut |page| {
                    if let Some(e) = stop.now() {
                        return Err(e);
                    }
                    let bytes = match &page {
                        Rows::Text(r) => over_bytes(r, 0).unwrap_or(0),
                        Rows::Arrow(batches, _) => batches
                            .iter()
                            .map(|b| b.get_array_memory_size() as u64)
                            .sum(),
                    };
                    let _page = reserve(lease, bytes.saturating_mul(3))?;
                    let names = (&*scan.table, &*dest, &*stage);
                    total += load(conn, names, &wanted, page, only, visible)?;
                    if !reduce && total > cap {
                        return Err(too_many_rows(&scan.table, cap));
                    }
                    conn.execute_batch("COMMIT; BEGIN TRANSACTION;")
                        .map_err(|e| src(e.to_string()))?;
                    Ok(())
                })?;
                continue;
            }
            let rows = match (&remote.backend, &mut self.state) {
                (Backend::Redshift(r), State::Redshift(session)) => {
                    if session.is_none() {
                        *session = Some(Box::new(r.begin(stop).inspect_err(|e| {
                            self.broken = Some(format!("the warehouse session failed: {e}"));
                        })?));
                    }
                    let s = session.as_mut().expect("opened above");
                    let widen = widened(&cols);
                    let (sql, _) = redshift::select(&name, scan, &part, limit, false, &widen);
                    s.query(&sql, stop).inspect_err(|e| {
                        self.broken = Some(format!(
                            "the warehouse transaction ended ({e}); start a new transaction"
                        ));
                    })?
                }
                (Backend::Databricks(d), State::Databricks(versions)) => {
                    let version = match versions.get(&name) {
                        Some(v) => *v,
                        None => {
                            let v = d.version(&name, stop)?;
                            versions.insert(name.clone(), v);
                            v
                        }
                    };
                    let (sql, params) =
                        databricks::select(&name, version, scan, &part, limit, false);
                    d.fetch(&sql, params, stop, max_scan_bytes().saturating_sub(read))
                        .map_err(|e| match e {
                            VirtualError::Warehouse(m) if m.starts_with("bytes:") => {
                                too_many_bytes(&scan.table, max_scan_bytes())
                            }
                            e => e,
                        })?
                }
                _ => unreachable!("session state matches its backend"),
            };
            // Bytes read, against the per-scan limit: Databricks stops while reading its
            // Arrow chunks; a Redshift result arrives whole (the client buffers it), so the
            // check only saves the two DuckDB copies.
            read += match &rows {
                Rows::Text(r) => over_bytes(r, 0).unwrap_or(0),
                Rows::Arrow(_, bytes) => *bytes,
            };
            if read > max_scan_bytes() {
                return Err(too_many_bytes(&scan.table, max_scan_bytes()));
            }
            // Three copies of the batch exist while it loads: the buffered rows (freed after the
            // load), the staging table and the temp table. DuckDB keeps a table dropped inside
            // an open transaction until it commits, so the staging table is held with the temp
            // table until the next load's COMMIT. Charged before DuckDB copies anything, so a
            // refusal leaves the transaction with only what it already held.
            let bytes = match &rows {
                Rows::Text(r) => over_bytes(r, 0).unwrap_or(0),
                Rows::Arrow(_, bytes) => *bytes,
            };
            let buffer = reserve(lease, bytes)?;
            let stage_hold = reserve(lease, bytes)?;
            let table_hold = reserve(lease, bytes)?;
            let only = match (split, part.last()) {
                (true, Some(Pred::In(c, values))) => Some((c.as_str(), &[][..], values.as_slice())),
                (true, Some(Pred::InNorm(c, f, values))) => {
                    Some((c.as_str(), f.as_slice(), values.as_slice()))
                }
                _ => None,
            };
            let dest = format!("temp.main.{}", quote_ident(&scan.temp));
            let stage = format!("{}_stage", scan.temp);
            total += load(
                conn,
                (&scan.table, &dest, &stage),
                &wanted,
                rows,
                only,
                None,
            )?;
            drop(buffer);
            self.held.extend(stage_hold);
            self.held.extend(table_hold);
            if total > cap && pushed_limit.is_none_or(|l| l > cap) {
                return Err(too_many_rows(&scan.table, cap));
            }
        }
        Ok(total)
    }
}

fn too_many_rows(table: &str, cap: u64) -> VirtualError {
    VirtualError::TooLarge(format!(
        "a scan of warehouse table \"{table}\" returned more than \
         server.virtual_warehouse_max_rows ({cap}) rows; add a selective filter \
         (an indexed key, a value), run large aggregates as SQL in the warehouse, or copy the table (UNLOAD to Parquet, Delta files) \
         and map it as a files source, which supports the cache and vgraph materialize"
    ))
}

/// The bytes a Redshift cursor page aims for: large enough that a remote client is not bound by
/// round trips, small next to the memory a query may hold (a page is charged three times over
/// while it loads).
const PAGE_BYTES: u64 = 4 << 20;

/// `sql` without the `LIMIT` the scan builders always append.
fn unlimited(sql: String) -> String {
    match sql.rsplit_once(" LIMIT ") {
        Some((head, _)) => head.to_string(),
        None => sql,
    }
}

/// For `vgraph materialize`: whole tables and change feeds, read at the session's snapshot,
/// in pages, without the row cap (copying a large table is the point).
impl Session {
    /// Databricks: pins each of `tables` (logical names) to its latest Delta version and returns
    /// `(version, commit time)` per table (`None`: no Delta history, read at its latest state).
    /// Redshift returns nothing: its snapshot is taken at the first read.
    pub(crate) fn pin_marks(
        &mut self,
        tables: &[String],
        stop: &Stop,
    ) -> Result<BTreeMap<String, Option<(u64, String)>>, VirtualError> {
        let (Backend::Databricks(d), State::Databricks(versions)) =
            (&self.remote.backend, &mut self.state)
        else {
            return Ok(BTreeMap::new());
        };
        let mut out = BTreeMap::new();
        for t in tables {
            let name = self.remote.remote_name(t)?;
            let head = d
                .history(name, Some(1), stop)?
                .and_then(|h| h.into_iter().next())
                .map(|(v, at, _)| (v, at));
            versions.insert(name.to_string(), head.as_ref().map(|h| h.0));
            out.insert(t.clone(), head);
        }
        Ok(out)
    }

    /// Databricks: the table's history, newest first (`version, timestamp, operation`); `None`
    /// without Delta history or on Redshift.
    pub(crate) fn history(
        &self,
        table: &str,
        stop: &Stop,
    ) -> Result<Option<crate::warehouse::History>, VirtualError> {
        match &self.remote.backend {
            Backend::Databricks(d) => d.history(self.remote.remote_name(table)?, None, stop),
            Backend::Redshift(_) => Ok(None),
        }
    }

    /// `columns` of `table` as described, refusing a type Brainwire does not read.
    fn copy_columns(
        &self,
        table: &str,
        columns: &[String],
    ) -> Result<Vec<RemoteColumn>, VirtualError> {
        let all = self.remote.describe(table)?;
        columns
            .iter()
            .map(|c| {
                let col = all.iter().find(|r| &r.name == c).ok_or_else(|| {
                    src(format!("warehouse table \"{table}\" has no column \"{c}\""))
                })?;
                if matches!(&col.kind, ColumnType::Other(t) if !t.starts_with("DECIMAL")) {
                    return Err(wh_err(format!(
                        "table \"{table}\": column \"{c}\" has a warehouse type Brainwire does \
                         not read ({:?})",
                        col.kind
                    )));
                }
                Ok(col.clone())
            })
            .collect()
    }

    /// Streams `sql` (Databricks: with `params`) at the session's snapshot to `each`, one page
    /// at a time; Redshift opens the snapshot transaction on first use, and a failure there
    /// breaks the session, as a failed scan does.
    fn stream(
        &mut self,
        table: &str,
        sql: &str,
        params: Vec<serde_json::Value>,
        stop: &Stop,
        each: &mut dyn FnMut(Rows) -> Result<(), VirtualError>,
    ) -> Result<(), VirtualError> {
        if let Some(why) = &self.broken {
            return Err(src(why.clone()));
        }
        let remote = self.remote.clone();
        let r = match (&remote.backend, &mut self.state) {
            (Backend::Redshift(r), State::Redshift(session)) => (|| {
                if session.is_none() {
                    *session = Some(Box::new(r.begin(stop)?));
                }
                let s = session.as_mut().expect("opened above");
                // An eighth of the byte limit at most, so rows that widen from one page to the next
                // do not reach it only because the page was large.
                let target = PAGE_BYTES.min(max_scan_bytes() / 8);
                s.pages(sql, target, stop, &mut |rows| {
                    if over_bytes(&rows, max_scan_bytes()).is_some() {
                        return Err(too_many_bytes(table, max_scan_bytes()));
                    }
                    each(Rows::Text(rows))
                })
                .map(drop)
            })(),
            (Backend::Databricks(d), _) => d
                .fetch_each(sql, params, stop, (max_scan_bytes(), true), &mut |b| {
                    each(Rows::Arrow(b, 0))
                })
                .map(drop),
            _ => unreachable!("session state matches its backend"),
        };
        let r = r.map_err(|e| match e {
            VirtualError::Warehouse(m) if m.starts_with("bytes:") => {
                too_many_bytes(table, max_scan_bytes())
            }
            e => e,
        });
        // A Redshift failure ends the transaction and its snapshot; a Databricks table keeps
        // its pinned version, so a failed change feed read leaves the session usable.
        if let (Err(e), Backend::Redshift(_)) = (&r, &remote.backend) {
            if !matches!(e, VirtualError::Memory(_) | VirtualError::TooLarge(_)) {
                self.broken = Some(format!(
                    "the warehouse read failed ({e}); start a new transaction"
                ));
            }
        }
        r
    }

    /// Copies `columns` of every row of `table`, at the session's snapshot (Databricks: the
    /// version `pin_marks` pinned), into `dest` (a relation, rendered; created here), in pages:
    /// Redshift cursor pages of about `PAGE_BYTES`, a Databricks result chunk. Each page goes
    /// through a staging table that the caller's autocommit frees. Returns the rows copied.
    pub(crate) fn copy(
        &mut self,
        conn: &Connection,
        table: &str,
        columns: &[String],
        dest: &str,
        stop: &Stop,
    ) -> Result<u64, VirtualError> {
        let cols = self.copy_columns(table, columns)?;
        let defs: Vec<String> = cols
            .iter()
            .map(|c| format!("{} {}", quote_ident(&c.name), c.duck))
            .collect();
        conn.execute_batch(&format!(
            "DROP TABLE IF EXISTS {dest}; CREATE TABLE {dest} ({});",
            defs.join(", ")
        ))
        .map_err(|e| src(e.to_string()))?;
        let scan = Scan {
            table: table.into(),
            temp: String::new(),
            columns: columns.to_vec(),
            preds: vec![],
            limit: None,
            joins: vec![],
            aggregate: None,
            join: None,
            probe: None,
            visible: None,
        };
        let name = self.remote.remote_name(table)?.to_string();
        let (sql, params) = match (&self.remote.backend, &self.state) {
            (Backend::Redshift(_), _) => {
                let widen = widened(&self.remote.describe(table)?);
                (
                    redshift::select(&name, &scan, &[], 1, false, &widen).0,
                    vec![],
                )
            }
            (Backend::Databricks(_), State::Databricks(versions)) => {
                let version = versions.get(&name).copied().flatten();
                databricks::select(&name, version, &scan, &[], 1, false)
            }
            _ => unreachable!("session state matches its backend"),
        };
        let mut total = 0;
        self.stream(table, &unlimited(sql), params, stop, &mut |rows| {
            total += load(
                conn,
                (table, dest, "bw_copy_stage"),
                &cols,
                rows,
                None,
                None,
            )?;
            Ok(())
        })?;
        Ok(total)
    }

    /// Databricks: the change data feed of `table` from version `from` to `to` (both included),
    /// its `columns`, into temp table `dest` (created here) with `snapshot_id` (the commit
    /// version), `rowid` (the row's position in the feed) and `change_type` first, as DuckLake's
    /// feed has them. Fails when the feed is not available (not enabled for the whole range,
    /// vacuumed).
    pub(crate) fn changes(
        &mut self,
        conn: &Connection,
        table: &str,
        columns: &[String],
        (from, to): (u64, u64),
        dest: &str,
        stop: &Stop,
    ) -> Result<u64, VirtualError> {
        if !matches!(self.remote.backend, Backend::Databricks(_)) {
            return Err(src("only Databricks has a change data feed"));
        }
        let mut cols = self.copy_columns(table, columns)?;
        cols.push(column("_change_type", "VARCHAR".into(), true, false, false));
        cols.push(column(
            "_commit_version",
            "BIGINT".into(),
            false,
            false,
            false,
        ));
        let name = self.remote.remote_name(table)?.to_string();
        let list: Vec<String> = cols.iter().map(|c| databricks::quote(&c.name)).collect();
        let sql = format!(
            "SELECT {} FROM table_changes(:p0, :p1, :p2)",
            list.join(", ")
        );
        let params = vec![
            serde_json::json!({"name": "p0", "value": databricks::qualified(&name), "type": "STRING"}),
            serde_json::json!({"name": "p1", "value": from.to_string(), "type": "BIGINT"}),
            serde_json::json!({"name": "p2", "value": to.to_string(), "type": "BIGINT"}),
        ];
        let raw = format!("temp.main.{}", quote_ident(&format!("{dest}_raw")));
        let defs: Vec<String> = cols
            .iter()
            .map(|c| format!("{} {}", quote_ident(&c.name), c.duck))
            .collect();
        conn.execute_batch(&format!(
            "CREATE OR REPLACE TEMP TABLE {raw} ({});",
            defs.join(", ")
        ))
        .map_err(|e| src(e.to_string()))?;
        let mut total = 0;
        self.stream(table, &sql, params, stop, &mut |rows| {
            total += load(
                conn,
                (table, &raw, "bw_copy_stage"),
                &cols,
                rows,
                None,
                None,
            )?;
            Ok(())
        })?;
        conn.execute_batch(&format!(
            "CREATE OR REPLACE TEMP TABLE {d} AS SELECT \"_commit_version\" AS snapshot_id, \
             row_number() OVER () AS rowid, \"_change_type\" AS change_type, \
             * EXCLUDE (\"_change_type\", \"_commit_version\") FROM {raw}; DROP TABLE {raw};",
            d = quote_ident(dest)
        ))
        .map_err(|e| src(e.to_string()))?;
        Ok(total)
    }
}

/// Appends fetched rows of warehouse table `table` to `dest` (a relation, rendered) through
/// temp table `stage` and DuckDB casts; `only` keeps the rows whose column value, through the
/// functions (a normalizer), is among the given values (a chunk of an IN list). Returns the
/// rows received.
fn load(
    conn: &Connection,
    (table, dest, stage): (&str, &str, &str),
    cols: &[RemoteColumn],
    rows: Rows,
    only: Option<(&str, &[String], &[Value])>,
    visible: Option<&str>,
) -> Result<u64, VirtualError> {
    let db = |e: duckdb::Error| src(e.to_string());
    match rows {
        Rows::Text(rows) => {
            if rows.is_empty() {
                return Ok(0);
            }
            let defs: Vec<String> = cols
                .iter()
                .map(|c| format!("{} VARCHAR", quote_ident(&c.name)))
                .collect();
            conn.execute_batch(&format!(
                "CREATE OR REPLACE TEMP TABLE {} ({});",
                quote_ident(stage),
                defs.join(", ")
            ))
            .map_err(db)?;
            let mut app = conn
                .appender_to_catalog_and_db(stage, "temp", "main")
                .map_err(db)?;
            for row in rows {
                app.append_row(duckdb::appender_params_from_iter(row))
                    .map_err(db)?;
            }
            app.flush().map_err(db)?;
        }
        Rows::Arrow(batches, _) => {
            let Some(first) = batches.first() else {
                return Ok(0);
            };
            let defs = first
                .schema()
                .fields()
                .iter()
                .map(|f| {
                    Ok(format!(
                        "{} {}",
                        quote_ident(f.name()),
                        arrow_type(f.data_type())?
                    ))
                })
                .collect::<Result<Vec<_>, VirtualError>>()?;
            conn.execute_batch(&format!(
                "CREATE OR REPLACE TEMP TABLE {} ({});",
                quote_ident(stage),
                defs.join(", ")
            ))
            .map_err(db)?;
            let mut app = conn
                .appender_to_catalog_and_db(stage, "temp", "main")
                .map_err(db)?;
            for b in batches {
                app.append_record_batch(b).map_err(db)?;
            }
            app.flush().map_err(db)?;
        }
    }
    let cast = |c: &RemoteColumn| {
        let q = quote_ident(&c.name);
        if c.json_list {
            format!("CAST(CAST({q} AS JSON) AS VARCHAR[])")
        } else {
            format!("CAST({q} AS {})", c.duck)
        }
    };
    let select: Vec<String> = cols.iter().map(&cast).collect();
    let mut filter = String::new();
    if let Some((col, functions, values)) = only {
        let c = cols
            .iter()
            .find(|c| c.name == col)
            .ok_or_else(|| src(format!("no column {col}")))?;
        conn.execute_batch(&format!(
            "CREATE OR REPLACE TEMP TABLE bw_chunk (v {});",
            c.duck
        ))
        .map_err(db)?;
        let mut app = conn
            .appender_to_catalog_and_db("bw_chunk", "temp", "main")
            .map_err(db)?;
        for v in values {
            match v {
                Value::Int(i) => app.append_row([i]),
                Value::Str(s) => app.append_row([s]),
                Value::Float(f) => app.append_row([f]),
                Value::Bool(b) => app.append_row([b]),
                _ => Ok(()),
            }
            .map_err(db)?;
        }
        app.flush().map_err(db)?;
        let key = functions.iter().fold(cast(c), |e, f| format!("{f}({e})"));
        filter = format!(" WHERE {key} IN (SELECT v FROM temp.main.bw_chunk)");
    }
    let mut from = format!("temp.main.{}", quote_ident(stage));
    if let Some(visible) = visible {
        // The lists of a text result are JSON until they are cast.
        let lists: Vec<String> = cols
            .iter()
            .filter(|c| c.json_list && visible.contains(&quote_ident(&c.name)))
            .map(|c| format!("{} AS {}", cast(c), quote_ident(&c.name)))
            .collect();
        if !lists.is_empty() {
            from = format!("(SELECT * REPLACE ({}) FROM {from})", lists.join(", "));
        }
        filter += if filter.is_empty() {
            " WHERE "
        } else {
            " AND "
        };
        filter += visible;
    }
    let select = select.join(", ");
    let n = conn
        .execute(
            &format!("INSERT INTO {dest} SELECT {select} FROM {from}{filter}"),
            [],
        )
        .map_err(|e| match crate::duck::classify_text(e.to_string()) {
            // DuckDB quotes the value; it may belong to a row the reader cannot see.
            VirtualError::TypeMismatch(_) => VirtualError::TypeMismatch(format!(
                "a value of warehouse table \"{table}\" does not convert to its column's type \
                 (the value is not shown)"
            )),
            e => e,
        })?;
    conn.execute_batch(&format!("DROP TABLE temp.main.{};", quote_ident(stage)))
        .map_err(db)?;
    Ok(n as u64)
}

/// The DuckDB type of an Arrow column a warehouse sends.
fn arrow_type(t: &duckdb::arrow::datatypes::DataType) -> Result<String, VirtualError> {
    use duckdb::arrow::datatypes::{DataType as D, TimeUnit as U};
    Ok(match t {
        D::Boolean => "BOOLEAN".into(),
        D::Int8 => "TINYINT".into(),
        D::Int16 => "SMALLINT".into(),
        D::Int32 => "INTEGER".into(),
        D::Int64 => "BIGINT".into(),
        D::Float32 => "FLOAT".into(),
        D::Float64 => "DOUBLE".into(),
        D::Utf8 | D::LargeUtf8 => "VARCHAR".into(),
        D::Date32 => "DATE".into(),
        D::Timestamp(_, Some(_)) => "TIMESTAMPTZ".into(),
        D::Timestamp(U::Second, None) => "TIMESTAMP_S".into(),
        D::Timestamp(U::Millisecond, None) => "TIMESTAMP_MS".into(),
        D::Timestamp(U::Microsecond, None) => "TIMESTAMP".into(),
        D::Timestamp(U::Nanosecond, None) => "TIMESTAMP_NS".into(),
        D::Decimal128(p, s) => format!("DECIMAL({p},{s})"),
        D::List(f) | D::LargeList(f) if matches!(f.data_type(), D::Utf8 | D::LargeUtf8) => {
            "VARCHAR[]".into()
        }
        other => return Err(wh_err(format!("unsupported Arrow column type {other:?}"))),
    })
}

/// The DuckDB column type of a warehouse type with no mapping: text, with the warehouse's own
/// type name in a comment. Every `*` and `/` goes, so no name can close the comment early
/// (removing `*/` once leaves one behind in `**//`).
pub(crate) fn unmapped_type(name: &str) -> String {
    format!("VARCHAR /* {} */", name.replace(['*', '/'], ""))
}

/// A value as a SQL literal both dialects read the same way; `None` when it cannot be written
/// safely (the predicate then stays local).
pub(crate) fn literal(v: &Value) -> Option<String> {
    match v {
        Value::Int(i) => Some(i.to_string()),
        Value::Float(f) if f.is_finite() => Some(format!("{f:?}")),
        Value::Bool(b) => Some(if *b { "TRUE" } else { "FALSE" }.into()),
        // A backslash is an escape in Redshift (and Databricks) string literals.
        Value::Str(s) if !s.chars().any(|c| c == '\\' || c.is_control()) => {
            Some(format!("'{}'", s.replace('\'', "''")))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_unmapped_type_name_cannot_close_its_comment() {
        for name in ["a**//b; DROP TABLE x; --", "*/", "**//", "/**/"] {
            let t = unmapped_type(name);
            assert!(t.starts_with("VARCHAR /* ") && t.ends_with(" */"), "{t}");
            let inner = &t["VARCHAR /* ".len()..t.len() - " */".len()];
            assert!(!inner.contains("*/") && !inner.contains("/*"), "{t}");
        }
    }

    /// A text result (Redshift) keeps its lists as JSON until the load casts them; the reader's
    /// filter reads the lists, and only the rows it keeps are loaded and counted.
    #[test]
    fn a_page_keeps_and_counts_only_the_rows_the_reader_sees() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TEMP MACRO bw_visible(a,b,c,d,e,f) AS coalesce(list_contains(a, 'me'), false);
             CREATE TEMP TABLE kept (n BIGINT, acl VARCHAR[]);",
        )
        .unwrap();
        let column = |name: &str, duck: &str, json_list| RemoteColumn {
            name: name.into(),
            duck: duck.into(),
            json_list,
            kind: ColumnType::String,
            pushable: false,
            search: None,
        };
        let cols = [
            column("n", "BIGINT", false),
            column("acl", "VARCHAR[]", true),
        ];
        let row = |n: &str, acl: Option<&str>| vec![Some(n.to_string()), acl.map(String::from)];
        let page = Rows::Text(vec![
            row("1", Some(r#"["me","you"]"#)),
            row("no number", Some(r#"["you"]"#)),
            row("no number", None),
            row("2", Some(r#"["me"]"#)),
        ]);
        let visible = r#"bw_visible("acl", NULL, NULL, NULL, NULL, false)"#;
        let names = ("t", "temp.main.kept", "stage");
        assert_eq!(
            load(&conn, names, &cols, page, None, Some(visible)).unwrap(),
            2
        );
        let sum: i64 = conn
            .query_row("SELECT sum(n)::BIGINT FROM kept", [], |r| r.get(0))
            .unwrap();
        assert_eq!(sum, 3);
    }

    #[test]
    fn literals_refuse_what_a_dialect_could_read_differently() {
        assert_eq!(literal(&Value::Str("o'k".into())).unwrap(), "'o''k'");
        assert_eq!(literal(&Value::Str("a\\b".into())), None);
        assert_eq!(literal(&Value::Str("a\nb".into())), None);
        assert_eq!(literal(&Value::Float(f64::NAN)), None);
        assert_eq!(literal(&Value::Int(-3)).unwrap(), "-3");
    }

    #[test]
    fn the_longest_in_list_is_chunked_and_an_oversized_second_one_dropped() {
        let ints = |n: i64| (0..n).map(Value::Int).collect::<Vec<_>>();
        let preds = vec![
            Pred::In("a".into(), ints(5)),
            Pred::In("b".into(), ints(3)),
            Pred::Null("c".into(), true),
        ];
        let parts = chunks(&preds, 2);
        assert_eq!(parts.len(), 3);
        assert!(parts
            .iter()
            .all(|p| p.len() == 2 && matches!(&p[0], Pred::Null(..))));
        assert_eq!(chunks(&preds, 10), vec![preds.clone()]);
    }

    #[test]
    fn a_chunked_list_holds_each_value_once() {
        // 1 twice: across two chunks it would fetch the same row twice (review C1).
        let mut values: Vec<Value> = (0..5).map(Value::Int).collect();
        values.push(Value::Int(1));
        let parts = chunks(&[Pred::In("a".into(), values)], 3);
        let all: Vec<Value> = parts
            .iter()
            .flat_map(|p| match &p[0] {
                Pred::In(_, v) => v.clone(),
                _ => vec![],
            })
            .collect();
        assert_eq!(all, (0..5).map(Value::Int).collect::<Vec<_>>());
    }

    #[test]
    fn values_are_normalized_to_the_column_kind_before_deduplication() {
        // `1` and `1.0` are one value on an integer column (N2).
        let v = vec![
            Value::Int(1),
            Value::Float(1.0),
            Value::Float(1.5),
            Value::Int(2),
        ];
        assert_eq!(
            normalized(&v, &ColumnType::Integer),
            vec![
                Value::Int(1),
                Value::Int(1),
                Value::Float(1.5),
                Value::Int(2)
            ]
        );
        assert_eq!(
            normalized(&v, &ColumnType::Float),
            vec![
                Value::Float(1.0),
                Value::Float(1.0),
                Value::Float(1.5),
                Value::Float(2.0)
            ]
        );
    }

    #[test]
    fn text_rows_are_bounded_in_bytes() {
        assert!(over_bytes(&[vec![Some("abc".into()), None]], 1).is_some());
        assert!(over_bytes(&[vec![Some("abc".into()), None]], 1 << 20).is_none());
    }

    #[test]
    fn the_row_cap_saturates() {
        assert_eq!(scan_limit(None, u64::MAX), i64::MAX as u64 - 1);
        assert_eq!(scan_limit(Some(7), 100), 7);
        assert_eq!(scan_limit(None, 100), 101);
        assert_eq!(scan_limit(Some(500), 100), 101);
    }

    #[test]
    fn timestamptz_is_a_temporal_column() {
        // Redshift timestamptz and Databricks TIMESTAMP are read, as ISO text in UTC (review I3).
        assert_eq!(
            crate::duck::parse_column_type("TIMESTAMPTZ"),
            ColumnType::Temporal
        );
    }
}
