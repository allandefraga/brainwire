//! Warehouse sources read live (docs/design/2026-12-07-warehouse-sources.md): Redshift over the
//! PostgreSQL protocol, Databricks over the SQL Statement Execution API. A [`Scan`] is fetched
//! into a DuckDB temp table of the transaction's connection; DuckDB computes the rest.
mod databricks;
mod redshift;

use crate::duck::ColumnType;
use crate::error::VirtualError;
use crate::mapping::{SourceSpec, VirtualMapping};
use crate::pushdown::{Pred, Scan};
use crate::sql::quote_ident;
use brainwire_core::value::Value;
use duckdb::Connection;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

/// `server.virtual_warehouse_max_rows`: the most rows one scan may fetch.
static MAX_ROWS: AtomicU64 = AtomicU64::new(1_000_000);

pub fn set_max_rows(n: u64) {
    MAX_ROWS.store(n.max(1), Ordering::Relaxed);
}

pub fn max_rows() -> u64 {
    MAX_ROWS.load(Ordering::Relaxed)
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
}

/// When a fetch should stop: the query's deadline or its cancellation flag.
pub struct Stop<'a> {
    pub deadline: Option<Instant>,
    pub cancel: Option<&'a AtomicBool>,
}

impl Stop<'_> {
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
fn column(name: &str, duck: String, text: bool, list: bool) -> RemoteColumn {
    if list && text {
        return RemoteColumn {
            name: name.into(),
            duck: "VARCHAR[]".into(),
            json_list: true,
            kind: ColumnType::StringList,
        };
    }
    let kind = crate::duck::parse_column_type(&duck);
    RemoteColumn {
        name: name.into(),
        duck,
        json_list: false,
        kind,
    }
}

/// The ACL list columns of each table: they hold JSON arrays of strings in a text column.
pub fn list_columns(m: &VirtualMapping) -> BTreeMap<String, BTreeSet<String>> {
    let mut out: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for n in &m.nodes {
        if let Some(a) = &n.acl {
            let lists = [Some(&a.allow), a.deny.as_ref(), a.connector_ids.as_ref()]
                .into_iter()
                .chain([a.sources.as_ref()])
                .flatten()
                .cloned();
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
    ) -> Result<Option<Self>, VirtualError> {
        let backend = match spec {
            SourceSpec::Redshift { .. } => Backend::Redshift(redshift::Redshift::new(spec)?),
            SourceSpec::Databricks { .. } => {
                Backend::Databricks(databricks::Databricks::new(spec)?)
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
            .map(|(name, duck, text)| {
                let list = lists.contains(&name);
                column(&name, duck, text, list)
            })
            .collect();
        let cols = Arc::new(cols);
        self.described
            .lock()
            .map_err(src)?
            .insert(table.into(), cols.clone());
        Ok(cols)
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
        }
    }

    /// The statement a scan sends, values as placeholders (`EXPLAIN`).
    pub fn explain(&self, scan: &Scan) -> String {
        let Ok(remote) = self.remote_name(&scan.table) else {
            return String::new();
        };
        let limit = scan.limit.unwrap_or(max_rows() + 1).min(max_rows() + 1);
        match &self.backend {
            Backend::Redshift(_) => redshift::select(remote, scan, &scan.preds, limit, true).0,
            Backend::Databricks(_) => {
                databricks::select(remote, None, scan, &scan.preds, limit, true).0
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
}

/// Rows a fetch delivers: text (Redshift) or Arrow batches (Databricks).
pub(crate) enum Rows {
    Text(Vec<Vec<Option<String>>>),
    Arrow(Vec<duckdb::arrow::record_batch::RecordBatch>),
}

fn chunks(preds: &[Pred], size: usize) -> Vec<Vec<Pred>> {
    // The longest IN list is split; another IN list longer than a chunk is dropped (local).
    let big = preds
        .iter()
        .enumerate()
        .filter_map(|(i, p)| match p {
            Pred::In(_, v) => Some((i, v.len())),
            _ => None,
        })
        .max_by_key(|(_, n)| *n)
        .filter(|(_, n)| *n > size)
        .map(|(i, _)| i);
    let rest: Vec<Pred> = preds
        .iter()
        .enumerate()
        .filter(|(i, p)| Some(*i) != big && !matches!(p, Pred::In(_, v) if v.len() > size))
        .map(|(_, p)| p.clone())
        .collect();
    match big.map(|i| &preds[i]) {
        Some(Pred::In(c, values)) => values
            .chunks(size)
            .map(|part| {
                let mut p = rest.clone();
                p.push(Pred::In(c.clone(), part.to_vec()));
                p
            })
            .collect(),
        _ => vec![rest],
    }
}

impl Session {
    pub fn remote(&self) -> &Remote {
        &self.remote
    }

    pub fn explain(&self, scan: &Scan) -> String {
        self.remote.explain(scan)
    }

    pub fn snapshot_note(&self) -> Option<String> {
        match &self.state {
            State::Databricks(v) if !v.is_empty() => Some(
                v.iter()
                    .map(|(t, n)| format!("{t}@{}", n.map_or("latest".into(), |n| n.to_string())))
                    .collect::<Vec<_>>()
                    .join(","),
            ),
            _ => None,
        }
    }

    /// Fetches `scan` (plus `extra`, a semi-join restriction) into its temp table on `conn`.
    /// Returns the rows fetched.
    pub(crate) fn fetch(
        &mut self,
        conn: &Connection,
        scan: &Scan,
        extra: Option<Pred>,
        stop: &Stop,
    ) -> Result<u64, VirtualError> {
        if let Some(why) = &self.broken {
            return Err(src(why.clone()));
        }
        let remote = self.remote.clone();
        let cols = remote.describe(&scan.table)?;
        let wanted: Vec<&RemoteColumn> = scan
            .columns
            .iter()
            .map(|c| {
                cols.iter()
                    .find(|r| &r.name == c)
                    .ok_or_else(|| src(format!("table \"{}\" has no column \"{c}\"", scan.table)))
            })
            .collect::<Result<_, _>>()?;
        if let Some(c) = wanted
            .iter()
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
        // An empty IN list (a semi-join partner without rows) matches nothing: nothing to send.
        if preds
            .iter()
            .any(|p| matches!(p, Pred::In(_, v) if v.is_empty()))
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
        let parts = chunks(&preds, size);
        // A pushed LIMIT is exact only when every predicate went with it: a dropped one (an
        // oversized IN list, a value that cannot be written) leaves rows the local filter drops.
        let mut dropped = parts.iter().any(|p| p.len() < preds.len());
        if let Backend::Redshift(_) = remote.backend {
            dropped |= parts
                .iter()
                .any(|p| redshift::select(&name, scan, p, 1, false).1 > 0);
        }
        let pushed_limit = scan.limit.filter(|_| !dropped);
        let limit = pushed_limit.unwrap_or(cap + 1).min(cap + 1);
        for part in parts {
            if let Some(e) = stop.now() {
                return Err(e);
            }
            let rows = match (&remote.backend, &mut self.state) {
                (Backend::Redshift(r), State::Redshift(session)) => {
                    if session.is_none() {
                        *session = Some(Box::new(r.begin().inspect_err(|e| {
                            self.broken = Some(format!("the warehouse session failed: {e}"));
                        })?));
                    }
                    let s = session.as_mut().expect("opened above");
                    let (sql, _) = redshift::select(&name, scan, &part, limit, false);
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
                    d.fetch(&sql, params, stop)?
                }
                _ => unreachable!("session state matches its backend"),
            };
            total += load(conn, &scan.temp, &wanted, rows)?;
            if total > cap && pushed_limit.is_none_or(|l| l > cap) {
                return Err(wh_err(format!(
                    "a scan of warehouse table \"{}\" returned more than \
                     server.virtual_warehouse_max_rows ({cap}) rows; add a selective filter \
                     (an indexed key, a value), or copy the table (UNLOAD to Parquet, Delta files) \
                     and map it as a files source, which supports the cache and vgraph materialize",
                    scan.table
                )));
            }
        }
        Ok(total)
    }
}

/// Appends fetched rows to `temp` through a staging table and DuckDB casts.
fn load(
    conn: &Connection,
    temp: &str,
    cols: &[&RemoteColumn],
    rows: Rows,
) -> Result<u64, VirtualError> {
    let db = |e: duckdb::Error| src(e.to_string());
    let stage = format!("{temp}_stage");
    let n;
    match rows {
        Rows::Text(rows) => {
            n = rows.len() as u64;
            if rows.is_empty() {
                return Ok(0);
            }
            let defs: Vec<String> = cols
                .iter()
                .map(|c| format!("{} VARCHAR", quote_ident(&c.name)))
                .collect();
            conn.execute_batch(&format!(
                "CREATE OR REPLACE TEMP TABLE {} ({});",
                quote_ident(&stage),
                defs.join(", ")
            ))
            .map_err(db)?;
            let mut app = conn
                .appender_to_catalog_and_db(&stage, "temp", "main")
                .map_err(db)?;
            for row in rows {
                app.append_row(duckdb::appender_params_from_iter(row))
                    .map_err(db)?;
            }
            app.flush().map_err(db)?;
        }
        Rows::Arrow(batches) => {
            n = batches.iter().map(|b| b.num_rows() as u64).sum();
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
                quote_ident(&stage),
                defs.join(", ")
            ))
            .map_err(db)?;
            let mut app = conn
                .appender_to_catalog_and_db(&stage, "temp", "main")
                .map_err(db)?;
            for b in batches {
                app.append_record_batch(b).map_err(db)?;
            }
            app.flush().map_err(db)?;
        }
    }
    let select: Vec<String> = cols
        .iter()
        .map(|c| {
            let q = quote_ident(&c.name);
            if c.json_list {
                format!("CAST(CAST({q} AS JSON) AS VARCHAR[])")
            } else {
                format!("CAST({q} AS {})", c.duck)
            }
        })
        .collect();
    conn.execute_batch(&format!(
        "INSERT INTO temp.main.{t} SELECT {} FROM temp.main.{s}; DROP TABLE temp.main.{s};",
        select.join(", "),
        t = quote_ident(temp),
        s = quote_ident(&stage)
    ))
    .map_err(|e| match crate::duck::classify_text(e.to_string()) {
        VirtualError::TypeMismatch(m) => VirtualError::TypeMismatch(format!(
            "a warehouse value does not convert to its column type: {m}"
        )),
        e => e,
    })?;
    Ok(n)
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
}
