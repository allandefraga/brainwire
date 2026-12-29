//! DuckDB and DuckLake source: read-only, snapshot-pinned, ACL by the Rust visibility rule.
use crate::credentials::Credentials;
use crate::error::VirtualError;
use crate::mapping::{
    check_prefix, is_s3, url_scheme, FileFormat, FileTable, S3Spec, SnapshotSpec, SourceSpec,
    UrlStyle,
};
use crate::translate::ScalarKind;
use brainwire_core::acl::{NodeAcl, ReadVisibility};
use brainwire_core::value::Value;
use duckdb::arrow::datatypes::DataType;
use duckdb::core::{DataChunkHandle, Inserter, LogicalTypeHandle, LogicalTypeId};
use duckdb::ffi::duckdb_string_t;
use duckdb::types::{DuckString, TimeUnit, Value as DValue};
use duckdb::vscalar::{ScalarFunctionSignature, VScalar};
use duckdb::vtab::arrow::WritableVector;
use duckdb::{params_from_iter, AccessMode, Config, Connection, InterruptHandle};
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Instant;

const LAKE: &str = "lake";

#[derive(Clone)]
pub struct DuckOptions {
    pub memory_limit_mib: u64,
    pub threads: u16,
    pub extension_dir: Option<PathBuf>,
    /// Where a join, sort or aggregate larger than `memory_limit_mib` spills, and at most how
    /// many MiB. Each source spills in its own fresh subdirectory, removed when it closes.
    /// `None` (or 0 MiB) turns spilling off: such an operation fails with the memory error.
    pub spill: Option<(PathBuf, u64)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ColumnType {
    Boolean,
    Integer,
    Float,
    String,
    StringList,
    /// DATE, TIMESTAMP (any precision) or TIMESTAMPTZ: an ISO-8601 string in Cypher, read
    /// through `bw_iso`.
    Temporal,
    Other(String),
}

/// The column type of a DuckDB type name.
pub(crate) fn parse_column_type(ty: &str) -> ColumnType {
    ColumnType::parse(ty)
}

impl ColumnType {
    pub fn scalar_kind(&self) -> Option<ScalarKind> {
        Some(match self {
            Self::Boolean => ScalarKind::Boolean,
            Self::Integer => ScalarKind::Integer,
            Self::Float => ScalarKind::Float,
            Self::String | Self::Temporal => ScalarKind::String,
            Self::StringList => ScalarKind::StringList,
            Self::Other(_) => return None,
        })
    }

    fn parse(ty: &str) -> Self {
        let t = ty.trim().to_ascii_uppercase();
        match t.as_str() {
            "BOOLEAN" => Self::Boolean,
            "TINYINT" | "SMALLINT" | "INTEGER" | "BIGINT" | "UTINYINT" | "USMALLINT"
            | "UINTEGER" | "UBIGINT" => Self::Integer,
            "FLOAT" | "DOUBLE" => Self::Float,
            "VARCHAR" => Self::String,
            "DATE"
            | "TIMESTAMP"
            | "TIMESTAMP WITH TIME ZONE"
            | "TIMESTAMPTZ"
            | "TIMESTAMP_S"
            | "TIMESTAMP_MS"
            | "TIMESTAMP_NS" => Self::Temporal,
            "VARCHAR[]" => Self::StringList,
            // DECIMAL(p,0) is an integer; with a scale, a float: the stored engine has no
            // decimal type.
            _ => match t.strip_prefix("DECIMAL(").and_then(|r| r.strip_suffix(')')) {
                Some(args) if args.rsplit(',').next().map(str::trim) == Some("0") => Self::Integer,
                Some(_) => Self::Float,
                _ => Self::Other(ty.to_string()),
            },
        }
    }
}

type Registry = Arc<RwLock<HashMap<u64, Option<Arc<ReadVisibility>>>>>;

/// `bw_visible_with(txn, allow, deny, connector_ids, source_table, sources, has_document_id)`:
/// the transaction's `ReadVisibility` applied through `ReadVisibility::is_visible`.
struct VisibleWith;

fn strings(input: &DataChunkHandle, col: usize, row: usize) -> Option<Vec<String>> {
    let list = input.list_vector(col);
    if list.row_is_null(row as u64) {
        return None;
    }
    let (offset, len) = list.get_entry(row);
    let child = list.child(list.len());
    // SAFETY: the child holds `list.len()` VARCHAR entries and `offset + len` is within it.
    let slice = unsafe { child.as_slice_with_len::<duckdb_string_t>(list.len()) };
    Some(
        (offset..offset + len)
            .filter(|i| !child.row_is_null(*i as u64))
            .map(|i| {
                let mut v = slice[i];
                DuckString::new(&mut v).as_str().into_owned()
            })
            .collect(),
    )
}

impl VScalar for VisibleWith {
    type State = Registry;

    fn invoke(
        state: &Self::State,
        input: &mut DataChunkHandle,
        output: &mut dyn WritableVector,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let n = input.len();
        let ids = input.flat_vector(0);
        let source_table = input.flat_vector(4);
        let doc = input.flat_vector(6);
        // SAFETY: each slice covers the `n` rows of its column and has the declared type.
        let (ids, tables, docs) = unsafe {
            (
                ids.as_slice_with_len::<i64>(n).to_vec(),
                source_table
                    .as_slice_with_len::<duckdb_string_t>(n)
                    .to_vec(),
                doc.as_slice_with_len::<bool>(n).to_vec(),
            )
        };
        let registry = state.read().map_err(|_| "visibility registry poisoned")?;
        let mut out = output.flat_vector();
        // SAFETY: the output has `n` BOOLEAN rows.
        let out = unsafe { out.as_mut_slice_with_len::<bool>(n) };
        for row in 0..n {
            let visibility = registry
                .get(&(ids[row] as u64))
                .ok_or("unknown visibility transaction")?;
            out[row] = match visibility {
                None => true,
                Some(v) => match strings(input, 1, row) {
                    // A missing allow list cannot grant connector access, but its
                    // explicit denies still apply to readers with allow_all.
                    allow if allow.as_deref().is_none_or(|a| a == [""]) => v.is_visible(
                        Some(&NodeAcl {
                            deny: strings(input, 2, row).unwrap_or_default(),
                            ..Default::default()
                        }),
                        docs[row],
                    ),
                    None => unreachable!("missing allow handled above"),
                    Some(allow) => {
                        let mut t = tables[row];
                        let table = Some(DuckString::new(&mut t).as_str().into_owned())
                            .filter(|t| !t.is_empty());
                        let acl = NodeAcl {
                            allow,
                            deny: strings(input, 2, row).unwrap_or_default(),
                            connector_ids: strings(input, 3, row).unwrap_or_default(),
                            source_table: table,
                            sources: strings(input, 5, row).unwrap_or_default(),
                        };
                        v.is_visible(Some(&acl), docs[row])
                    }
                },
            };
        }
        Ok(())
    }

    fn signatures() -> Vec<ScalarFunctionSignature> {
        let list = || LogicalTypeHandle::list(&LogicalTypeId::Varchar.into());
        vec![ScalarFunctionSignature::exact(
            vec![
                LogicalTypeId::Bigint.into(),
                list(),
                list(),
                list(),
                LogicalTypeId::Varchar.into(),
                list(),
                LogicalTypeId::Boolean.into(),
            ],
            LogicalTypeId::Boolean.into(),
        )]
    }
}

/// `bw_iso(DATE | TIMESTAMP[_S|_MS|_NS] | TIMESTAMPTZ)`: the ISO-8601 text `convert` returns for
/// the same value (`Z`-suffixed UTC for TIMESTAMPTZ), so a temporal column compares, keys and
/// prints as the string a stored graph holds.
struct IsoText;

impl VScalar for IsoText {
    type State = ();

    fn invoke(
        _: &Self::State,
        input: &mut DataChunkHandle,
        output: &mut dyn WritableVector,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let n = input.len();
        let column = input.flat_vector(0);
        let id = column.logical_type().id();
        let mut out = output.flat_vector();
        for row in 0..n {
            if column.row_is_null(row as u64) {
                out.set_null(row);
                continue;
            }
            // SAFETY: DATE is 32-bit days, every TIMESTAMP 64-bit; the slice covers `n` rows.
            let (date, ts) = unsafe {
                if id == LogicalTypeId::Date {
                    (column.as_slice_with_len::<i32>(n)[row], 0)
                } else {
                    (0, column.as_slice_with_len::<i64>(n)[row])
                }
            };
            let text = match id {
                LogicalTypeId::Date => iso_date(date.into()),
                LogicalTypeId::Timestamp => iso_timestamp(TimeUnit::Microsecond, ts, false),
                LogicalTypeId::TimestampS => iso_timestamp(TimeUnit::Second, ts, false),
                LogicalTypeId::TimestampMs => iso_timestamp(TimeUnit::Millisecond, ts, false),
                LogicalTypeId::TimestampNs => iso_timestamp(TimeUnit::Nanosecond, ts, false),
                LogicalTypeId::TimestampTZ => iso_timestamp(TimeUnit::Microsecond, ts, true),
                other => return Err(format!("bw_iso: unexpected type {other:?}").into()),
            };
            out.insert(row, text.as_str());
        }
        Ok(())
    }

    fn signatures() -> Vec<ScalarFunctionSignature> {
        [
            LogicalTypeId::Date,
            LogicalTypeId::Timestamp,
            LogicalTypeId::TimestampS,
            LogicalTypeId::TimestampMs,
            LogicalTypeId::TimestampNs,
            LogicalTypeId::TimestampTZ,
        ]
        .into_iter()
        .map(|t| ScalarFunctionSignature::exact(vec![t.into()], LogicalTypeId::Varchar.into()))
        .collect()
    }
}

/// `bw_utc(VARCHAR | BIGINT | DOUBLE | DATE | TIMESTAMP[_S|_MS|_NS] | TIMESTAMPTZ)`: a link's
/// `datetime_utc` property ([`crate::instant`]); NULL when the value is not an instant.
struct UtcText;

impl VScalar for UtcText {
    type State = ();

    fn invoke(
        _: &Self::State,
        input: &mut DataChunkHandle,
        output: &mut dyn WritableVector,
    ) -> Result<(), Box<dyn std::error::Error>> {
        use crate::instant;
        let n = input.len();
        let column = input.flat_vector(0);
        let id = column.logical_type().id();
        let mut out = output.flat_vector();
        for row in 0..n {
            if column.row_is_null(row as u64) {
                out.set_null(row);
                continue;
            }
            let micros = |unit: i128| {
                // SAFETY: every TIMESTAMP is 64-bit; the slice covers `n` rows.
                let v = unsafe { column.as_slice_with_len::<i64>(n)[row] };
                instant::from_micros(i128::from(v) * unit / 1_000)
            };
            // SAFETY (each arm): the slice has the column's type and covers `n` rows.
            let text = match id {
                LogicalTypeId::Varchar => {
                    let mut v = unsafe { column.as_slice_with_len::<duckdb_string_t>(n)[row] };
                    instant::from_text(&DuckString::new(&mut v).as_str())
                }
                LogicalTypeId::Bigint => {
                    instant::from_epoch(unsafe { column.as_slice_with_len::<i64>(n)[row] }.into())
                }
                LogicalTypeId::Double => {
                    instant::from_float(unsafe { column.as_slice_with_len::<f64>(n)[row] })
                }
                LogicalTypeId::Date => {
                    let days = unsafe { column.as_slice_with_len::<i32>(n)[row] };
                    instant::from_micros(i128::from(days) * 86_400_000_000)
                }
                LogicalTypeId::Timestamp | LogicalTypeId::TimestampTZ => micros(1_000),
                LogicalTypeId::TimestampS => micros(1_000_000_000),
                LogicalTypeId::TimestampMs => micros(1_000_000),
                LogicalTypeId::TimestampNs => micros(1),
                other => return Err(format!("bw_utc: unexpected type {other:?}").into()),
            };
            match text {
                Some(t) => out.insert(row, t.as_str()),
                None => out.set_null(row),
            }
        }
        Ok(())
    }

    fn signatures() -> Vec<ScalarFunctionSignature> {
        [
            LogicalTypeId::Varchar,
            LogicalTypeId::Bigint,
            LogicalTypeId::Double,
            LogicalTypeId::Date,
            LogicalTypeId::Timestamp,
            LogicalTypeId::TimestampS,
            LogicalTypeId::TimestampMs,
            LogicalTypeId::TimestampNs,
            LogicalTypeId::TimestampTZ,
        ]
        .into_iter()
        .map(|t| ScalarFunctionSignature::exact(vec![t.into()], LogicalTypeId::Varchar.into()))
        .collect()
    }
}

/// `bw_float_text(x)`: a double as the stored engine's `toString` writes it (Java's
/// `Double.toString`), where DuckDB writes `1e+20`, `nan` and `inf`.
struct FloatText;

impl VScalar for FloatText {
    type State = ();

    fn invoke(
        _: &Self::State,
        input: &mut DataChunkHandle,
        output: &mut dyn WritableVector,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let n = input.len();
        let column = input.flat_vector(0);
        // SAFETY: the signature is DOUBLE; the slice covers `n` rows.
        let values = unsafe { column.as_slice_with_len::<f64>(n) };
        let mut out = output.flat_vector();
        for (row, v) in values.iter().enumerate() {
            if column.row_is_null(row as u64) {
                out.set_null(row);
            } else {
                out.insert(row, brainwire_cypher::float_text(*v).as_str());
            }
        }
        Ok(())
    }

    fn signatures() -> Vec<ScalarFunctionSignature> {
        vec![ScalarFunctionSignature::exact(
            vec![LogicalTypeId::Double.into()],
            LogicalTypeId::Varchar.into(),
        )]
    }
}

/// `bw_lower(text)` and `bw_upper(text)`: the stored engine's case mapping (`ß` to `SS`), where
/// DuckDB maps one character to one character.
struct CaseText<const UPPER: bool>;

impl<const UPPER: bool> VScalar for CaseText<UPPER> {
    type State = ();

    fn invoke(
        _: &Self::State,
        input: &mut DataChunkHandle,
        output: &mut dyn WritableVector,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let n = input.len();
        let column = input.flat_vector(0);
        // SAFETY: the signature is VARCHAR; the slice covers `n` rows.
        let values = unsafe { column.as_slice_with_len::<duckdb_string_t>(n) };
        let mut out = output.flat_vector();
        for (row, v) in values.iter().enumerate() {
            if column.row_is_null(row as u64) {
                out.set_null(row);
                continue;
            }
            let mut v = *v;
            let mut text = DuckString::new(&mut v);
            let text = text.as_str();
            let mapped = if UPPER {
                text.to_uppercase()
            } else {
                text.to_lowercase()
            };
            out.insert(row, mapped.as_str());
        }
        Ok(())
    }

    fn signatures() -> Vec<ScalarFunctionSignature> {
        vec![ScalarFunctionSignature::exact(
            vec![LogicalTypeId::Varchar.into()],
            LogicalTypeId::Varchar.into(),
        )]
    }
}

/// `bw_round(x, precision)`: the stored engine's `round`, where DuckDB rounds the binary value
/// (0.15 to 0.1). NULL when either argument is.
struct Round;

impl VScalar for Round {
    type State = ();

    fn invoke(
        _: &Self::State,
        input: &mut DataChunkHandle,
        output: &mut dyn WritableVector,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let n = input.len();
        let (x, precision) = (input.flat_vector(0), input.flat_vector(1));
        // SAFETY: the signature is (DOUBLE, BIGINT) -> DOUBLE; each slice covers `n` rows.
        let (xs, ps) = unsafe {
            (
                x.as_slice_with_len::<f64>(n),
                precision.as_slice_with_len::<i64>(n),
            )
        };
        let mut out = output.flat_vector();
        for row in 0..n {
            if x.row_is_null(row as u64) || precision.row_is_null(row as u64) {
                out.set_null(row);
                continue;
            }
            let p = i32::try_from(ps[row])
                .ok()
                .and_then(|p| u32::try_from(p).ok())
                .ok_or("round precision must be between 0 and 2147483647")?;
            // SAFETY: as above.
            unsafe {
                out.as_mut_slice_with_len::<f64>(n)[row] =
                    brainwire_cypher::round_number(xs[row], p)
            };
        }
        Ok(())
    }

    fn signatures() -> Vec<ScalarFunctionSignature> {
        vec![ScalarFunctionSignature::exact(
            vec![LogicalTypeId::Double.into(), LogicalTypeId::Bigint.into()],
            LogicalTypeId::Double.into(),
        )]
    }
}

pub struct DuckSource {
    base: Mutex<Connection>,
    registry: Registry,
    next: AtomicU64,
    lake: bool,
    /// The version a DuckLake graph is fixed at by its definition.
    snapshot: Option<u64>,
    /// Parquet and Delta tables of a `files` source, pinned per transaction as temp views.
    files: BTreeMap<String, FileTable>,
    /// A warehouse source (Redshift, Databricks): its tables are fetched per scan.
    remote: Option<Arc<crate::warehouse::Remote>>,
    /// A `unity` or `fabric` source: its secrets, refreshed before each transaction's pins,
    /// and the extension loads its tables need.
    vended: Option<(crate::vend::Vended, String)>,
    /// The Delta versions attached on this instance, and per table the newest one (kept
    /// attached between transactions).
    delta: Arc<DeltaPins>,
    current: Mutex<HashMap<String, (u64, Arc<DeltaPin>)>>,
    /// Dropped after `base`'s instance closes (field order), which removes the spill files.
    _spill: Option<SpillDir>,
    /// This instance's part of the shared DuckDB memory, given back when it closes.
    _share: Share,
}

/// The DuckDB memory all virtual graphs share (`memory.virtual`) and how much of it open
/// instances hold, in MiB. A total of 0 shares nothing: each instance gets its own limit.
static SHARED_MIB: Mutex<(u64, u64)> = Mutex::new((0, 0));

/// The least memory an instance runs with; an open that would get less fails.
const MIN_SHARE_MIB: u64 = 64;

/// Sets the DuckDB memory every virtual graph instance (serving or cache build) is carved from,
/// in MiB; 0 turns the shared total off. Instances already open keep their part.
pub fn set_memory_total_mib(total: u64) {
    SHARED_MIB.lock().unwrap_or_else(|p| p.into_inner()).0 = total;
}

/// One instance's part of the shared DuckDB memory, in MiB, given back on drop.
pub(crate) struct Share(&'static Mutex<(u64, u64)>, u64);

impl Drop for Share {
    fn drop(&mut self) {
        let mut shared = self.0.lock().unwrap_or_else(|p| p.into_inner());
        shared.1 = shared.1.saturating_sub(self.1);
    }
}

fn reserve(want: u64) -> Result<(Share, u64), VirtualError> {
    reserve_in(&SHARED_MIB, want)
}

/// Reserves an instance's memory limit from `shared`: `want` MiB, or what is left of the total
/// when less. Returns the reservation and the limit to set.
fn reserve_in(
    shared_mib: &'static Mutex<(u64, u64)>,
    want: u64,
) -> Result<(Share, u64), VirtualError> {
    let want = want.max(1);
    let mut shared = shared_mib.lock().unwrap_or_else(|p| p.into_inner());
    let (total, held) = *shared;
    if total == 0 {
        return Ok((Share(shared_mib, 0), want));
    }
    let mib = want.min(total.saturating_sub(held));
    if mib < want.min(MIN_SHARE_MIB) {
        return Err(src(format!(
            "virtual graph memory exhausted: {held} of {total} MiB (memory.virtual) are held by \
             open virtual graphs and cache builds; raise memory.virtual, lower \
             server.virtual_duckdb_memory_mib, or drop a virtual graph"
        )));
    }
    shared.1 += mib;
    Ok((Share(shared_mib, mib), mib))
}

fn src(e: impl std::fmt::Display) -> VirtualError {
    VirtualError::Source(e.to_string())
}

/// The error of statements that carry credentials (`CREATE SECRET`): its kind alone, since a
/// parser or binder message can quote the statement (M6).
pub(crate) fn secret_free(e: impl std::fmt::Display) -> VirtualError {
    let text = e.to_string();
    let kind = text.split(':').next().unwrap_or_default();
    VirtualError::Source(format!(
        "cannot open the source ({kind}); statement withheld"
    ))
}

/// Classifies a DuckDB error by the type it leads with (`"Binder Error: …"`); the rest of the
/// message can quote identifiers and values, so it never decides. Catalog and binder errors stay
/// `Source`: the graph layer tells a dropped table or column from a bad query.
fn classify(e: duckdb::Error) -> VirtualError {
    classify_text(e.to_string())
}

pub(crate) fn classify_text(m: String) -> VirtualError {
    let is = |kind: &str| m.starts_with(kind);
    if is("INTERRUPT Error:") {
        VirtualError::Cancelled
    } else if is("Out of Memory Error:") {
        // DuckDB reports the limit, not what the query needed; its first line says enough.
        VirtualError::SourceMemory(m.lines().next().unwrap_or_default().to_string())
    } else if is("Conversion Error:") {
        VirtualError::TypeMismatch(m)
    } else if is("Out of Range Error:")
        || is("Divide by Zero Error:")
        // `error('/ by zero')`, written by the translator for an integer division.
        || is("Invalid Input Error: / by zero")
        || is("Invalid Input Error: integer overflow in sum")
    {
        VirtualError::Arithmetic(m)
    } else if let Some(r) = m
        .strip_prefix("Invalid Input Error: ")
        .filter(|r| r.ends_with(" must be nonnegative"))
    {
        // `error(...)`, written by the translator for a negative substring/left/right bound.
        VirtualError::Procedure(brainwire_cypher::ExecError::Statement {
            code: "Neo.ClientError.Statement.ArgumentError",
            message: r.to_string(),
        })
    } else if is("Invalid Input Error: Cannot execute statement of type")
        && m.contains("read-only mode")
    {
        VirtualError::ReadOnly
    } else {
        VirtualError::Source(m)
    }
}

pub(crate) fn quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// `ReadVisibility::is_visible` as a plain SQL expression over the `bw_visible` macro arguments
/// (`a` allow, `b` deny, `c` connector ids, `d` source table, `e` sources, `f` document row),
/// so DuckDB evaluates it vectorized, pushes it into the scan and, for a remote source, into
/// the remote query. `None` keeps the Rust function: empty strings, which validated lists never
/// hold.
fn visible_sql(v: &ReadVisibility) -> Option<String> {
    let lists = [&v.principals, &v.open_connectors];
    if lists.iter().any(|l| l.iter().any(String::is_empty))
        || v.allowed_connectors.iter().flatten().any(String::is_empty)
        || v.knowledge_grants.iter().flatten().any(String::is_empty)
    {
        return None;
    }
    if v.deny_all {
        return Some("false".into());
    }
    let lit = |l: &[String]| {
        let items: Vec<String> = l.iter().map(|s| quote(s)).collect();
        format!("[{}]::VARCHAR[]", items.join(","))
    };
    // A NULL `allow`, or exactly `['']` once NULL elements drop, retains only denies. No other field
    // of it applies (the connector branch, its tables, its document sources), as
    // `bw_visible_with` and the recheck read it.
    let has_acl = "(a IS NOT NULL AND list_filter(a, lambda x: x IS NOT NULL) <> ['']::VARCHAR[])";
    // The table axis: ANY of the row's tables (`e`, `sources`) is readable, never `*`, both
    // sides in `canonical_table` form.
    let tables = match &v.table_scope {
        Some(scope) if scope.engaged() => {
            let names: Vec<String> = scope
                .names
                .iter()
                .map(|n| brainwire_core::acl::canonical_table(n))
                .collect();
            let test = if scope.allow { "" } else { "NOT " };
            let canon = "lower(replace(replace(replace(trim(x), '\"', ''), '`', ''), '/', '.'))";
            format!(
                "coalesce(len(list_filter(e, lambda x: x IS NOT NULL \
                 AND {canon} <> '*' AND {test}list_contains({}, {canon}))) > 0, false) AND ",
                lit(&names)
            )
        }
        _ => String::new(),
    };
    let with_deny = |positive: String| {
        if v.principals.is_empty() {
            positive
        } else {
            format!(
                "(NOT coalesce(list_has_any(b, {}), false) AND ({positive}))",
                lit(&v.principals)
            )
        }
    };
    let ordinary = if v.allow_all {
        if tables.is_empty() {
            "true".to_string()
        } else {
            format!("({has_acl} AND {tables}true)")
        }
    } else if v.principals.is_empty() {
        "false".to_string()
    } else {
        let p = lit(&v.principals);
        // NULL lists and NULL elements count as absent, as `strings` reads them.
        let row = format!("coalesce(list_has_any(a, {p}), false)");
        match &v.allowed_connectors {
            None => format!("({has_acl} AND {tables}{row})"),
            Some(allowed) => {
                let ids = "coalesce(list_filter(c, lambda x: x IS NOT NULL), []::VARCHAR[])";
                let empty = if v.entry_strict { "false" } else { &row };
                let open = if v.open_connectors.is_empty() {
                    String::new()
                } else {
                    format!(
                        "WHEN list_has_all({}, {ids}) THEN true ",
                        lit(&v.open_connectors)
                    )
                };
                format!(
                    "({has_acl} AND {tables}CASE WHEN len({ids}) = 0 THEN {empty} \
                     WHEN NOT coalesce(list_has_any(c, {}), false) THEN false \
                     {open}ELSE {row} END)",
                    lit(allowed)
                )
            }
        }
    };
    let Some(grants) = &v.knowledge_grants else {
        return Some(with_deny(ordinary));
    };
    // Document grants are exclusive for a document row: a grant token in `allow`, a document
    // source table or source, or a document id.
    let doc_source = |x: &str| {
        format!("(starts_with({x}, 'doc_props__') OR starts_with({x}, 'clean/doc_props__'))")
    };
    let doc = format!(
        "(({has_acl} AND (coalesce(len(list_filter(a, lambda x: starts_with(x, 'knowledge-doc:'))) > 0, false) \
         OR coalesce({}, false) \
         OR coalesce(len(list_filter(e, lambda x: {})) > 0, false))) OR coalesce(f, false))",
        doc_source("d"),
        doc_source("x")
    );
    let valid = grants
        .iter()
        .all(|g| brainwire_core::acl::is_knowledge_grant(g));
    let granted = if valid && !grants.is_empty() {
        // `has_acl` is implied by an overlap with a grant (an empty-ACL row has none).
        format!(
            "({tables}coalesce(list_has_any(a, {}), false))",
            lit(grants)
        )
    } else {
        "false".into()
    };
    Some(with_deny(format!(
        "(CASE WHEN {doc} THEN {granted} ELSE {ordinary} END)"
    )))
}

/// Every `*.duckdb` file of `dir`, attached read-only under its file stem (a database name the
/// mapping's `database.schema.table` names). The set of files is the one present at open.
/// `ATTACH <file> AS "<stem>" (READ_ONLY);`: DuckDB names the catalog of a file it opens
/// after its stem, so a directory source, the serving instance of one file and a cache build all
/// resolve `file.schema.table` the same way.
fn attach_file(file: &Path) -> String {
    let stem = file.file_stem().unwrap_or_default().to_string_lossy();
    format!(
        " ATTACH {} AS {} (READ_ONLY);",
        quote(&file.to_string_lossy()),
        crate::sql::quote_ident(&stem)
    )
}

fn attach_dir(dir: &Path) -> Result<String, VirtualError> {
    let entries = std::fs::read_dir(dir).map_err(|e| src(format!("{}: {e}", dir.display())))?;
    let mut files: Vec<PathBuf> = entries
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.is_file() && p.extension().is_some_and(|x| x == "duckdb"))
        .collect();
    files.sort();
    if files.is_empty() {
        return Err(VirtualError::Mapping(format!(
            "{} contains no .duckdb files",
            dir.display()
        )));
    }
    Ok(files.iter().map(|f| attach_file(f)).collect())
}

/// The refusal for a source that needs DuckDB extensions when no directory is configured.
/// `names` are the `LOAD` names; `sqlite` and `postgres` are the files `sqlite_scanner` and
/// `postgres_scanner`.
fn need_extension_dir(what: &str, names: &[&str]) -> VirtualError {
    let files: Vec<String> = names
        .iter()
        .map(|n| match *n {
            "sqlite" => "sqlite_scanner.duckdb_extension".to_string(),
            "postgres" => "postgres_scanner.duckdb_extension".to_string(),
            n => format!("{n}.duckdb_extension"),
        })
        .collect();
    // SAFETY: returns a static NUL-terminated string.
    let version = unsafe { std::ffi::CStr::from_ptr(duckdb::ffi::duckdb_library_version()) }
        .to_string_lossy();
    VirtualError::Mapping(format!(
        "{what} needs DuckDB extensions, and no directory is configured: set \
         server.virtual_duckdb_extension_dir (environment variable \
         BRAINWIRE_SERVER_VIRTUAL_DUCKDB_EXTENSION_DIR) to a directory holding {} for DuckDB \
         {version} (see docs/virtual-graphs.md, Extensions)",
        files.join(", ")
    ))
}

/// The S3 credential-chain secret, pointed at an S3-compatible endpoint when one is given.
#[cfg(test)]
fn s3_secret(region: Option<&str>, s3: Option<&S3Spec>) -> String {
    s3_secret_with(region, s3, None)
}

/// The S3 secret: the host's credential chain, or the keys set online
/// (`dbms.vgraph.setCredentials`) when `keys` is given: `(key id, secret, session token)`.
fn s3_secret_with(
    region: Option<&str>,
    s3: Option<&S3Spec>,
    keys: Option<(&str, &str, Option<&str>)>,
) -> String {
    let mut sql = match keys {
        None => String::from(
            "CREATE SECRET (TYPE s3, PROVIDER credential_chain, REFRESH auto, VALIDATION none",
        ),
        Some((id, secret, token)) => {
            let mut sql = format!(
                "CREATE SECRET (TYPE s3, KEY_ID {}, SECRET {}",
                quote(id),
                quote(secret)
            );
            if let Some(t) = token {
                sql += &format!(", SESSION_TOKEN {}", quote(t));
            }
            sql
        }
    };
    if let Some(r) = s3.and_then(|s| s.region.as_deref()).or(region) {
        sql += &format!(", REGION {}", quote(r));
    }
    if let Some(s3) = s3 {
        if let Some(e) = &s3.endpoint {
            sql += &format!(", ENDPOINT {}", quote(e));
        }
        if let Some(u) = s3.url_style {
            sql += &format!(
                ", URL_STYLE '{}'",
                if u == UrlStyle::Path { "path" } else { "vhost" }
            );
        }
        if let Some(ssl) = s3.use_ssl {
            sql += &format!(", USE_SSL {ssl}");
        }
    }
    sql + ");"
}

/// Extensions and credential-chain secrets a `files` source needs, loaded from the configured
/// directory only: nothing is downloaded or autoloaded.
fn files_setup(
    tables: &BTreeMap<String, FileTable>,
    region: Option<&str>,
    s3: Option<&S3Spec>,
    options: &DuckOptions,
    secrets_from: Secrets,
) -> Result<String, VirtualError> {
    let schemes: Vec<&str> = tables
        .values()
        .filter_map(|t| url_scheme(&t.path))
        .collect();
    let mut ext = Vec::new();
    let mut secrets = Vec::new();
    let any = |names: &[&str]| schemes.iter().any(|s| names.contains(s));
    if tables.values().any(|t| t.format == FileFormat::Delta) {
        ext.push("delta");
    }
    if !schemes.is_empty() {
        ext.push("httpfs");
    }
    let chain = !matches!(secrets_from, Secrets::Vended);
    if any(&["s3", "s3a"]) {
        ext.push("aws");
        if let Secrets::Chain(keys) = secrets_from {
            secrets.push(s3_secret_with(region, s3, keys));
        }
    }
    if chain && any(&["gs", "gcs"]) {
        secrets.push(
            "CREATE SECRET (TYPE gcs, PROVIDER credential_chain, REFRESH auto, VALIDATION none);"
                .into(),
        );
    }
    if any(&["az", "azure", "abfss"]) {
        ext.push("azure");
        if chain {
            secrets.push("CREATE SECRET (TYPE azure, PROVIDER credential_chain);".into());
        }
    }
    if ext.is_empty() {
        return Ok(String::new());
    }
    let dir = options
        .extension_dir
        .as_ref()
        .ok_or_else(|| need_extension_dir("files source", &ext))?;
    let loads: String = ext.iter().map(|e| format!(" LOAD {e};")).collect();
    Ok(format!(
        "SET extension_directory={};{loads} {}",
        quote(&dir.to_string_lossy()),
        secrets.concat()
    ))
}

/// Where a `files` table's object-store secrets come from.
#[derive(Clone, Copy)]
enum Secrets<'a> {
    /// The host's credential chain, or S3 keys set online.
    Chain(Option<(&'a str, &'a str, Option<&'a str>)>),
    /// Vended per table at each transaction (`unity`, `fabric`): none at setup.
    Vended,
}

/// Paths matching `pattern`, sorted: a listing is not guaranteed to come back in a stable order.
fn glob(conn: &Connection, pattern: &str) -> Result<Vec<String>, VirtualError> {
    let mut stmt = conn.prepare("SELECT file FROM glob(?)").map_err(classify)?;
    let mut files = stmt
        .query_map([pattern], |r| r.get::<_, String>(0))
        .map_err(classify)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(classify)?;
    files.sort();
    Ok(files)
}

/// Paths matching `pattern` with their size and modification time (microseconds), sorted by path.
/// `read_blob` with `content` left out reads file metadata only (the listing, or a stat), never
/// the bytes.
fn stat_glob(conn: &Connection, pattern: &str) -> Result<Vec<(String, i64, i64)>, VirtualError> {
    let mut stmt = conn
        .prepare("SELECT filename, size, epoch_us(last_modified) FROM read_blob(?) ORDER BY 1")
        .map_err(classify)?;
    stmt.query_map([pattern], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .map_err(classify)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(classify)
}

/// `CREATE TEMP VIEW` pinning one table to what exists now: a Delta version, or the Parquet
/// files a listing matched. One listing per table per transaction (one LIST call when remote).
/// The second value names what the view reads for the cache token: each local or object-store
/// Parquet file's size and modification time, so a file overwritten under the same name is a
/// different token (a Delta version is immutable and the view names it already).
/// A pinned table's view statement, cache-token stamp, and for a Delta table its version, the
/// catalog it is attached as and the statement that attaches it.
type PinnedView = (String, String, Option<(u64, String, String)>);

fn pin_view(conn: &Connection, name: &str, t: &FileTable) -> Result<PinnedView, VirtualError> {
    let view = name.replace('"', "\"\"");
    let base = t.path.trim_end_matches('/');
    let mut stamp = String::new();
    let body = match t.format {
        FileFormat::Delta => {
            check_prefix(name, &t.path).map_err(|e| VirtualError::Mapping(e.0))?;
            let version = glob(conn, &format!("{base}/_delta_log/*.json"))?
                .iter()
                .filter_map(|f| {
                    let n = f.rsplit('/').next()?.strip_suffix(".json")?;
                    n.parse::<u64>().ok()
                })
                .max()
                .ok_or_else(|| src(format!("table \"{name}\": no Delta log at {}", t.path)))?;
            // Attached once per version with its snapshot pinned: the Delta log is replayed
            // when the version first appears, not again by every scan of every transaction (a
            // `delta_scan` replays it at each bind and scan, one GET per commit file). Filters
            // are not pushed into the Delta reader, which would replay the log again for each
            // filtered scan to skip files by their log statistics; Parquet row-group statistics
            // still prune.
            let alias = delta_alias(name, version);
            let attach = format!(
                "ATTACH IF NOT EXISTS {} AS {alias} \
                 (TYPE delta, PIN_SNAPSHOT, VERSION {version}, PUSHDOWN_FILTERS 'none');",
                quote(&t.path)
            );
            return Ok((
                format!("{attach}CREATE OR REPLACE TEMP VIEW \"{view}\" AS SELECT * FROM {alias};"),
                stamp,
                Some((version, alias, attach)),
            ));
        }
        FileFormat::Parquet => {
            let dir = t.path.ends_with('/')
                || (url_scheme(&t.path).is_none() && Path::new(&t.path).is_dir());
            let files = if url_scheme(&t.path) == Some("https") {
                // Not listable: the one file the mapping names. A server need not send
                // `Last-Modified`, so a graph reading https files is never cached (mapping).
                vec![t.path.clone()]
            } else {
                let pattern = if dir {
                    check_prefix(name, &t.path).map_err(|e| VirtualError::Mapping(e.0))?;
                    format!("{base}/**/*.parquet")
                } else {
                    t.path.clone()
                };
                let stats = stat_glob(conn, &pattern)?;
                stamp = stats
                    .iter()
                    .map(|(_, size, mtime)| format!("{size}@{mtime};"))
                    .collect();
                stats.into_iter().map(|(f, ..)| f).collect()
            };
            if files.is_empty() {
                return Err(src(format!(
                    "table \"{name}\": no Parquet files at {}",
                    t.path
                )));
            }
            let list: Vec<String> = files.iter().map(|f| quote(f)).collect();
            format!(
                "SELECT * FROM read_parquet([{}], hive_partitioning = {dir})",
                list.join(", ")
            )
        }
    };
    Ok((
        format!("CREATE OR REPLACE TEMP VIEW \"{view}\" AS {body};"),
        stamp,
        None,
    ))
}

/// `BRAINWIRE_VIRTUAL_TRACE=1`: each transaction of a file-backed source logs to stderr how
/// long its credentials, listings and pins took.
pub(crate) fn trace() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| std::env::var_os("BRAINWIRE_VIRTUAL_TRACE").is_some_and(|v| v == "1"))
}

/// The catalog a Delta table's `version` is attached as.
fn delta_alias(name: &str, version: u64) -> String {
    crate::sql::quote_ident(&format!("bw_delta_{name}_v{version}"))
}

/// A Delta version attached on the serving instance, detached when the last transaction that
/// reads it ends and a newer version has replaced it.
pub(crate) struct DeltaPin {
    alias: String,
    pins: Arc<DeltaPins>,
}

/// The attached Delta versions by alias, and a connection to detach them through.
struct DeltaPins {
    live: Mutex<HashMap<String, std::sync::Weak<DeltaPin>>>,
    conn: Mutex<Connection>,
}

impl DeltaPins {
    /// The pin of `alias`, shared with the transactions already reading it, or attached now.
    ///
    /// The attachment is shared only once its file list is complete. The extension lists a
    /// pinned snapshot's files on the first scan and keeps the list: when that scan fails
    /// partway through the log (storage, credentials), it reports the failure once and every
    /// later scan reads the files listed so far, possibly none, without an error. `EXPLAIN`
    /// lists them all for its row estimate and reads no data file. A failure here detaches the
    /// snapshot, and the next transaction starts over.
    fn get(
        self: &Arc<Self>,
        conn: &Connection,
        alias: String,
        attach: &str,
    ) -> Result<Arc<DeltaPin>, VirtualError> {
        // Held while listing: no other transaction may see the attachment before it is complete.
        let mut live = self.live.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(pin) = live.get(&alias).and_then(|w| w.upgrade()) {
            return Ok(pin);
        }
        let detach = format!("DETACH DATABASE IF EXISTS {alias};");
        // Nobody reads it: what is still attached under this name is a pin being dropped, or
        // one whose detach failed.
        conn.execute_batch(&format!("{detach}{attach}"))
            .map_err(classify)?;
        let listed = conn
            .prepare(&format!("EXPLAIN SELECT * FROM {alias}"))
            .and_then(|mut s| s.query([])?.next().map(|_| ()));
        if let Err(e) = listed {
            let _ = conn.execute_batch(&detach);
            return Err(classify(e));
        }
        let pin = Arc::new(DeltaPin {
            alias: alias.clone(),
            pins: Arc::clone(self),
        });
        live.insert(alias, Arc::downgrade(&pin));
        Ok(pin)
    }
}

impl Drop for DeltaPin {
    fn drop(&mut self) {
        // Under the lock: a transaction that took this alias again meanwhile keeps it.
        let mut live = self.pins.live.lock().unwrap_or_else(|p| p.into_inner());
        if live.get(&self.alias).is_some_and(|w| w.strong_count() > 0) {
            return;
        }
        live.remove(&self.alias);
        if let Ok(conn) = self.pins.conn.lock() {
            let _ = conn.execute_batch(&format!("DETACH DATABASE IF EXISTS {};", self.alias));
        }
    }
}

/// The spill directories open sources use now, so housekeeping can tell them from leftovers.
static LIVE_SPILL: std::sync::Mutex<Vec<PathBuf>> = std::sync::Mutex::new(Vec::new());

/// A source's private spill directory, removed (and forgotten) when the source closes.
pub(crate) struct SpillDir(tempfile::TempDir);

impl SpillDir {
    fn new(base: &Path) -> std::io::Result<Self> {
        // Created under the lock, so a sweep never sees it before it is registered.
        let mut live = LIVE_SPILL.lock().unwrap_or_else(|e| e.into_inner());
        let dir = tempfile::Builder::new().prefix("spill-").tempdir_in(base)?;
        live.push(dir.path().to_path_buf());
        Ok(Self(dir))
    }

    fn path(&self) -> &Path {
        self.0.path()
    }
}

impl Drop for SpillDir {
    fn drop(&mut self) {
        let mut live = LIVE_SPILL.lock().unwrap_or_else(|e| e.into_inner());
        live.retain(|p| p != self.0.path());
    }
}

/// Housekeeping of a spill base (docs/guides/housekeeping.md): removes every entry no open
/// source of this process spills to. Only the server's own base is swept (`.spill/serve`); a
/// CLI command's base belongs to that process. Returns the entries and bytes removed.
pub fn sweep_spill(base: &Path) -> (u64, u64) {
    let live = LIVE_SPILL.lock().unwrap_or_else(|e| e.into_inner());
    let (mut removed, mut bytes) = (0, 0);
    for entry in std::fs::read_dir(base).into_iter().flatten().flatten() {
        let path = entry.path();
        if live.contains(&path) {
            continue;
        }
        let size = crate::cache::tree_bytes(&path);
        let gone = if path.is_dir() {
            std::fs::remove_dir_all(&path)
        } else {
            std::fs::remove_file(&path)
        };
        if gone.is_ok() {
            removed += 1;
            bytes += size;
        }
    }
    (removed, bytes)
}

/// A source's DuckDB instance before any query: what serving (`DuckSource::open`) and a cache
/// build share. `setup` sets limits and spill and attaches the source read-only.
struct Prepared {
    conn: Connection,
    setup: String,
    lake: bool,
    /// The definition's pin, and the statements that attach the lake again at a version.
    pin: Option<(SnapshotSpec, String)>,
    files: BTreeMap<String, FileTable>,
    /// With the extension loads its tables need, which a cache build repeats.
    vended: Option<(crate::vend::Vended, String)>,
    spill: Option<SpillDir>,
    share: Share,
}

/// `build` prepares a cache build: always in memory (a single DuckDB file is attached read-only
/// and used as the default catalog), and a DuckLake source attached at `pin` when given.
fn prepare(
    spec: &SourceSpec,
    options: &DuckOptions,
    build: bool,
    pin: Option<u64>,
    credentials: Option<&Credentials>,
) -> Result<Prepared, VirtualError> {
    let (conn, lake) = match spec {
        SourceSpec::DuckDb { path } if !build && !path.is_dir() => {
            let config = Config::default()
                .access_mode(AccessMode::ReadOnly)
                .map_err(src)?;
            (
                Connection::open_with_flags(path, config).map_err(src)?,
                false,
            )
        }
        SourceSpec::DuckLake { .. } => (Connection::open_in_memory().map_err(src)?, true),
        _ => (Connection::open_in_memory().map_err(src)?, false),
    };
    // An empty temp_directory turns spilling off: an operation that would offload to disk
    // fails with the memory error. Otherwise it spills, capped, in a private directory.
    let spill = match &options.spill {
        Some((base, mib)) if *mib > 0 => {
            std::fs::create_dir_all(base).map_err(src)?;
            Some((SpillDir::new(base).map_err(src)?, *mib))
        }
        _ => None,
    };
    let temp = match &spill {
        Some((dir, mib)) => format!(
            "SET temp_directory={}; SET max_temp_directory_size='{mib}MiB';",
            quote(&dir.path().to_string_lossy())
        ),
        None => "SET temp_directory='';".into(),
    };
    let (share, memory_mib) = reserve(options.memory_limit_mib)?;
    let mut setup = format!(
        "SET autoinstall_known_extensions=false; SET autoload_known_extensions=false; SET memory_limit='{memory_mib}MiB'; SET threads={}; {temp}",
        options.threads.max(1)
    );
    if let SourceSpec::DuckDb { path } = spec {
        if path.is_dir() {
            setup += &attach_dir(path)?;
        } else if build {
            // Under the name the serving instance gives it, so a three-part mapped name
            // (`file.schema.table`) resolves in the build as it does when serving.
            let stem = path.file_stem().unwrap_or_default().to_string_lossy();
            setup += &attach_file(path);
            setup += &format!(" USE {};", crate::sql::quote_ident(&stem));
        }
    }
    let mut lake_pin = None;
    if let SourceSpec::DuckLake {
        catalog,
        data_path,
        snapshot: spec_pin,
        s3,
    } = spec
    {
        let remote = data_path.as_deref().is_some_and(is_s3);
        let dir = options.extension_dir.as_ref().ok_or_else(|| {
            let catalog = catalog.strip_prefix("ducklake:").unwrap_or(catalog);
            let mut need = vec!["ducklake"];
            match catalog.split_once(':') {
                Some(("sqlite", _)) => need.push("sqlite"),
                Some(("postgres", _)) => need.push("postgres"),
                _ => {}
            }
            if remote {
                need.extend(["httpfs", "aws"]);
            }
            need_extension_dir("DuckLake source", &need)
        })?;
        let mut attach = String::from("READ_ONLY");
        if let Some(d) = data_path {
            attach += &format!(", DATA_PATH {}", quote(d));
        }
        let target = if catalog.starts_with("ducklake:") {
            catalog.clone()
        } else {
            format!("ducklake:{catalog}")
        };
        // The metadata catalog's own extension (`sqlite:`, `postgres:`) is loaded too; nothing
        // is ever downloaded or autoloaded.
        let backend = target.strip_prefix("ducklake:").unwrap_or(&target);
        let backend = ["sqlite", "postgres"]
            .into_iter()
            .find(|b| backend.starts_with(&format!("{b}:")))
            .map_or(String::new(), |b| format!(" LOAD {b};"));
        let (pg_password, keys) = match credentials {
            Some(Credentials::DuckLake { pg_password, s3 }) => {
                (pg_password.as_deref(), s3.as_ref())
            }
            Some(_) => return Err(src("these credentials are not for a ducklake source")),
            None => (None, None),
        };
        // Object-storage data files: the same S3 reader and secret a `files` source uses.
        let remote = if remote {
            let keys = keys.map(|(id, secret)| (id.as_str(), secret.as_str(), None));
            format!(
                " LOAD httpfs; LOAD aws; {}",
                s3_secret_with(None, s3.as_ref(), keys)
            )
        } else {
            String::new()
        };
        // The catalog's password set online: the default Postgres secret, which the catalog's
        // connection string (never holding a password) is completed with. Never in an error.
        let backend = match pg_password {
            Some(p) if !backend.is_empty() => {
                format!(
                    "{backend} CREATE SECRET (TYPE postgres, PASSWORD {});",
                    quote(p)
                )
            }
            _ => backend,
        };
        if *spec_pin != SnapshotSpec::Latest {
            // Attached at the latest snapshot first, which finds the version of a date and says
            // what is wrong with one that is gone (`open_with`).
            lake_pin = Some((
                *spec_pin,
                format!(
                    "DETACH {LAKE}; ATTACH {} AS {LAKE} ({attach}, SNAPSHOT_VERSION ",
                    quote(&target)
                ),
            ));
        }
        if let Some(v) = pin {
            attach += &format!(", SNAPSHOT_VERSION {v}");
        }
        setup += &format!(
            "SET extension_directory={}; LOAD ducklake;{backend}{remote} ATTACH {} AS {LAKE} ({attach});",
            quote(&dir.to_string_lossy()),
            quote(&target)
        );
        if build {
            setup += &format!(" USE {LAKE};");
        }
    }
    let mut files = BTreeMap::new();
    let mut vended = None;
    if let SourceSpec::Files { tables, region, s3 } = spec {
        let keys = match credentials {
            Some(Credentials::S3 {
                access_key_id,
                secret_access_key,
                session_token,
            }) => Some((
                access_key_id.as_str(),
                secret_access_key.as_str(),
                session_token.as_deref(),
            )),
            Some(_) => return Err(src("these credentials are not for a files source")),
            None => None,
        };
        setup += &files_setup(
            tables,
            region.as_deref(),
            s3.as_ref(),
            options,
            Secrets::Chain(keys),
        )?;
        files = tables.clone();
    }
    // A cache build gets the serving instance's vended secrets with its request instead.
    if !build {
        if let Some((v, tables)) = crate::vend::Vended::open(spec, credentials)? {
            let loads = files_setup(&tables, None, None, options, Secrets::Vended)?;
            setup += &loads;
            files = tables;
            vended = Some((v, loads));
        }
    }
    Ok(Prepared {
        conn,
        setup,
        lake,
        pin: lake_pin,
        files,
        vended,
        spill: spill.map(|(dir, _)| dir),
        share,
    })
}

/// A cache build's instance: in memory, the source's limits, spill and extensions, the source
/// attached read-only (a DuckLake source at `snapshot`) and used as the default catalog. The
/// returned directory holds its spill files and the share its memory; drop them after the
/// connection.
pub(crate) fn open_build(
    spec: &SourceSpec,
    options: &DuckOptions,
    snapshot: Option<u64>,
    vended: &str,
    credentials: Option<&Credentials>,
) -> Result<(Connection, (Option<SpillDir>, Share)), VirtualError> {
    let p = prepare(spec, options, true, snapshot, credentials)?;
    p.conn.execute_batch(&p.setup).map_err(classify)?;
    // Never in an error: the statements hold credentials.
    p.conn
        .execute_batch(vended)
        .map_err(|_| src("cannot set the vended credentials in the cache build"))?;
    Ok((p.conn, (p.spill, p.share)))
}

/// A storage error that says the credentials are no longer accepted (expired or revoked).
fn refused(e: &VirtualError) -> bool {
    let m = e.to_string();
    [
        "ExpiredToken",
        "TokenRefreshRequired",
        "InvalidAccessKeyId",
        "InvalidToken",
        "AuthenticationFailed",
        "Access token validation failed",
        "expired",
        "401",
        "403",
    ]
    .iter()
    .any(|k| m.contains(k))
}

impl DuckSource {
    /// Pins every table of a `files` source for `txn` (a retry starts over).
    fn pin_all(&self, txn: &mut SourceTxn) -> Result<(), VirtualError> {
        txn.pins.clear();
        txn.delta.clear();
        txn.stamps.clear();
        for (name, t) in &self.files {
            let (view, stamp, delta) = pin_view(&txn.conn, name, t)?;
            if let Some((version, alias, attach)) = delta {
                let pin = self.delta.get(&txn.conn, alias, &attach)?;
                let mut current = self.current.lock().unwrap_or_else(|p| p.into_inner());
                if current.get(name).is_none_or(|(v, _)| *v <= version) {
                    current.insert(name.clone(), (version, Arc::clone(&pin)));
                }
                txn.delta.push(pin);
            }
            txn.pins.push(view);
            txn.stamps += &stamp;
        }
        Ok(())
    }

    pub fn open(spec: &SourceSpec, options: &DuckOptions) -> Result<Self, VirtualError> {
        Self::open_with_lists(spec, options, BTreeMap::new())
    }

    /// As [`DuckSource::open`]; `lists` names each warehouse table's list columns (ACL lists,
    /// JSON arrays of strings in a text column).
    pub fn open_with_lists(
        spec: &SourceSpec,
        options: &DuckOptions,
        lists: BTreeMap<String, std::collections::BTreeSet<String>>,
    ) -> Result<Self, VirtualError> {
        Self::open_with(spec, options, lists, None)
    }

    /// As [`DuckSource::open_with_lists`], with the graph's credentials set online (`None`: the
    /// server's environment, `~/.pgpass` or the host's credential chain).
    pub fn open_with(
        spec: &SourceSpec,
        options: &DuckOptions,
        lists: BTreeMap<String, std::collections::BTreeSet<String>>,
        credentials: Option<&Credentials>,
    ) -> Result<Self, VirtualError> {
        let remote = crate::warehouse::Remote::open(spec, lists, credentials)?.map(Arc::new);
        let Prepared {
            conn,
            mut setup,
            lake,
            pin,
            files,
            vended,
            spill,
            share,
        } = prepare(spec, options, false, None, credentials)?;
        // Locked last: a query can no longer change limits, extensions or paths. Attaching a
        // cache file (`ATTACH … (READ_ONLY)`) still works.
        setup += "SET lock_configuration=true;";
        let registry = Registry::default();
        conn.execute_batch(&setup).map_err(secret_free)?;
        let snapshot = match pin {
            Some((spec, attach)) => {
                let v = resolve(&conn, spec)?.map_err(|e| VirtualError::Mapping(e.message))?;
                conn.execute_batch(&format!("{attach}{v});"))
                    .map_err(secret_free)?;
                Some(v)
            }
            None => None,
        };
        conn.register_scalar_function_with_state::<VisibleWith>("bw_visible_with", &registry)
            .map_err(src)?;
        conn.register_scalar_function::<IsoText>("bw_iso")
            .map_err(src)?;
        conn.register_scalar_function::<FloatText>("bw_float_text")
            .map_err(src)?;
        conn.register_scalar_function::<CaseText<false>>("bw_lower")
            .map_err(src)?;
        conn.register_scalar_function::<CaseText<true>>("bw_upper")
            .map_err(src)?;
        conn.register_scalar_function::<Round>("bw_round")
            .map_err(src)?;
        conn.register_scalar_function::<UtcText>("bw_utc")
            .map_err(src)?;
        let delta = Arc::new(DeltaPins {
            live: Mutex::default(),
            conn: Mutex::new(conn.try_clone().map_err(src)?),
        });
        Ok(Self {
            delta,
            current: Mutex::default(),
            base: Mutex::new(conn),
            registry,
            next: AtomicU64::new(1),
            lake,
            snapshot,
            files,
            remote,
            vended,
            _spill: spill,
            _share: share,
        })
    }

    pub(crate) fn remote(&self) -> Option<&Arc<crate::warehouse::Remote>> {
        self.remote.as_ref()
    }

    /// The warehouse's tables when this is a warehouse source.
    pub fn warehouse_tables(&self) -> std::collections::BTreeSet<String> {
        self.remote.as_ref().map(|r| r.tables()).unwrap_or_default()
    }

    /// Another connection to the serving instance (a cache attaches and detaches through it).
    pub(crate) fn connection(&self) -> Result<Connection, VirtualError> {
        self.base
            .lock()
            .map_err(|_| src("source connection poisoned"))?
            .try_clone()
            .map_err(src)
    }

    /// A fresh connection in its own transaction; `bw_visible` carries this transaction's rule.
    pub fn begin(&self, visibility: Option<&ReadVisibility>) -> Result<SourceTxn, VirtualError> {
        self.begin_at(visibility, SnapshotSpec::Latest)
    }

    /// As [`Self::begin`], reading a DuckLake source as it was `at` a version or a date.
    pub fn begin_at(
        &self,
        visibility: Option<&ReadVisibility>,
        at: SnapshotSpec,
    ) -> Result<SourceTxn, VirtualError> {
        if at != SnapshotSpec::Latest {
            if !self.lake {
                return Err(refuse(
                    "this graph's source keeps no snapshots: only a ducklake source can be read \
                     at an earlier version or date",
                ));
            }
            if self.snapshot.is_some() {
                return Err(refuse(
                    "this graph is fixed at one snapshot by its definition: it cannot be read at \
                     another",
                ));
            }
        }
        let conn = self
            .base
            .lock()
            .map_err(|_| src("source connection poisoned"))?
            .try_clone()
            .map_err(src)?;
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        self.registry
            .write()
            .map_err(|_| src("visibility registry poisoned"))?
            .insert(id, visibility.cloned().map(Arc::new));
        // Registered first so `Drop` releases the entry on every early return below.
        let mut txn = SourceTxn {
            conn,
            id,
            registry: self.registry.clone(),
            snapshot: self.snapshot,
            now: None,
            pins: vec![],
            vended: String::new(),
            delta: vec![],
            stamps: String::new(),
            remote: self.remote.as_ref().map(|r| r.session()),
            deny_all: visibility.is_some_and(|v| v.deny_all),
            restricted: visibility.is_some_and(|v| !v.sees_everything()),
        };
        let body = visibility.and_then(visible_sql).unwrap_or_else(|| {
            format!(
                "bw_visible_with({id}::BIGINT, \
                 coalesce(a, ['']::VARCHAR[]), coalesce(b, []::VARCHAR[]), coalesce(c, []::VARCHAR[]), \
                 coalesce(d, ''), coalesce(e, []::VARCHAR[]), coalesce(f, false))"
            )
        });
        let mut sql = format!("CREATE TEMP MACRO bw_visible(a,b,c,d,e,f) AS {body};");
        let started = Instant::now();
        if let Some((v, loads)) = &self.vended {
            txn.vended = loads.clone() + &v.refresh(&txn.conn)?;
        }
        let refreshed = started.elapsed();
        // Pinned before the transaction opens: a view holds its version or file list, and a
        // `ROLLBACK` in `restart` leaves it in place.
        let mut pinned = self.pin_all(&mut txn);
        if let (Err(e), Some((v, loads))) = (&pinned, &self.vended) {
            // Storage refused credentials vended for longer (the host slept past their expiry,
            // a revocation): vend them all again and pin once more.
            if refused(e) {
                v.invalidate();
                txn.vended = loads.clone() + &v.refresh(&txn.conn)?;
                pinned = self.pin_all(&mut txn);
            }
        }
        pinned?;
        let listed = started.elapsed();
        sql += &txn.pins.concat();
        if self.lake {
            sql += &format!("USE {LAKE};");
        }
        sql += "BEGIN TRANSACTION;";
        // A graph fixed at a snapshot that was expired after it opened.
        let gone = |e: VirtualError| match e {
            VirtualError::Source(m) if self.lake && m.contains("No snapshot found at version") => {
                refuse("the snapshot this graph is fixed at was expired from the lake")
            }
            e => e,
        };
        txn.conn
            .execute_batch(&sql)
            .map_err(|e| gone(classify(e)))?;
        if trace() && !self.files.is_empty() {
            eprintln!(
                "virtual source begin: credentials {} ms, listings {} ms, pins {} ms ({} tables)",
                refreshed.as_millis(),
                (listed - refreshed).as_millis(),
                (started.elapsed() - listed).as_millis(),
                self.files.len()
            );
        }
        if at != SnapshotSpec::Latest {
            txn.snapshot = Some(txn.resolve(at)?);
        }
        if txn.snapshot.is_some() {
            txn.now = Some(latest_snapshot(&txn.conn).map_err(gone)?);
        }
        if self.lake && txn.snapshot.is_none() {
            // Reading the catalog inside the transaction pins what the transaction sees.
            let id: i64 = txn
                .conn
                .query_row(
                    &format!("SELECT id FROM {LAKE}.current_snapshot()"),
                    [],
                    |r| r.get(0),
                )
                .map_err(classify)?;
            txn.snapshot = Some(id as u64);
        }
        Ok(txn)
    }
}

/// Why a snapshot cannot be read; `public` tells a restricted reader no version number.
struct NoSnapshot {
    message: String,
    public: &'static str,
}

fn latest_snapshot(conn: &Connection) -> Result<u64, VirtualError> {
    conn.query_row(
        &format!("SELECT max(snapshot_id) FROM {LAKE}.snapshots()"),
        [],
        |r| r.get(0),
    )
    .map_err(classify)
}

/// The version `at` names in the attached lake: one the catalog still has. A date takes the
/// last snapshot committed at or before it.
fn resolve(conn: &Connection, at: SnapshotSpec) -> Result<Result<u64, NoSnapshot>, VirtualError> {
    let one = |filter: String| -> Result<(Option<u64>, Option<i64>), VirtualError> {
        conn.query_row(
            &format!("SELECT {filter}, min(epoch_us(snapshot_time)) FROM {LAKE}.snapshots()"),
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .map_err(classify)
    };
    let gone = |message: String, public| Ok(Err(NoSnapshot { message, public }));
    let us = match at {
        SnapshotSpec::Latest => return latest_snapshot(conn).map(Ok),
        SnapshotSpec::Version(v) => {
            if one(format!("max(snapshot_id) FILTER (snapshot_id = {v})"))?
                .0
                .is_some()
            {
                return Ok(Ok(v));
            }
            let last = latest_snapshot(conn)?;
            let why = if v > last {
                format!("snapshot {v} does not exist: the latest is {last}")
            } else {
                let first = one("min(snapshot_id)".into())?.0.unwrap_or_default();
                format!("snapshot {v} was expired from the lake (the oldest it keeps is {first})")
            };
            return gone(why, "that snapshot is not in the lake");
        }
        SnapshotSpec::Time(us) => us,
    };
    let text = crate::instant::from_micros(us.into()).unwrap_or_default();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_micros());
    if i128::from(us) > now as i128 {
        return gone(
            format!("{text} is in the future"),
            "that date is in the future",
        );
    }
    let (found, first) = one(format!(
        "max(snapshot_id) FILTER (epoch_us(snapshot_time) <= {us})"
    ))?;
    let Some(v) = found else {
        return gone(
            format!(
                "the lake has no snapshot at or before {text}: the oldest it keeps is from {}",
                first
                    .and_then(|us| crate::instant::from_micros(us.into()))
                    .unwrap_or_default()
            ),
            "the lake has no snapshot that old",
        );
    };
    // Ids have no gaps but expired ones: an expired snapshot right after `v` may be the one that
    // was in force at that instant, and its time is gone.
    let next = one(format!("min(snapshot_id) FILTER (snapshot_id > {v})"))?.0;
    if next.is_some_and(|n| n != v + 1) {
        return gone(
            format!(
                "the snapshots between {v} and {} were expired, so the lake cannot tell which \
                 one was in force at {text}; choose a version or another date",
                next.unwrap_or_default()
            ),
            "snapshots around that date were expired; choose another date",
        );
    }
    Ok(Ok(v))
}

/// A refusal every reader sees as it is written (a mapping or source error is withheld from a
/// restricted one).
pub(crate) fn refuse(message: impl Into<String>) -> VirtualError {
    VirtualError::Procedure(brainwire_cypher::ExecError::Semantic(message.into()))
}

pub struct SourceTxn {
    conn: Connection,
    id: u64,
    registry: Registry,
    snapshot: Option<u64>,
    /// The lake's latest snapshot when this transaction may read an earlier one.
    now: Option<u64>,
    /// A `files` source: the `CREATE TEMP VIEW` of each table, pinned to the Delta version or
    /// Parquet file list this transaction reads (a cache build replays them).
    pins: Vec<String>,
    /// A `unity` or `fabric` source: the extension loads and current secret statements a cache
    /// build runs before the pins (credentials: never logged or shown).
    vended: String,
    /// The Delta versions the pins attach, held until the transaction ends (after `conn`).
    delta: Vec<Arc<DeltaPin>>,
    /// Size and modification time of every Parquet file the pins name, in pin order.
    stamps: String,
    /// A warehouse source: this transaction's remote session (its snapshot).
    remote: Option<crate::warehouse::Session>,
    /// A reader who sees nothing: a warehouse scan is never sent (every row would be filtered,
    /// and the cap error would tell how many rows match).
    deny_all: bool,
    /// A reader who may not see every row: a scan over the row cap fails without its count.
    restricted: bool,
}

impl Drop for SourceTxn {
    fn drop(&mut self) {
        let _ = self.conn.execute_batch("ROLLBACK");
        if let Ok(mut r) = self.registry.write() {
            r.remove(&self.id);
        }
    }
}

fn bind(v: &Value) -> Result<DValue, VirtualError> {
    Ok(match v {
        Value::Null => DValue::Null,
        Value::Bool(b) => DValue::Boolean(*b),
        Value::Int(i) => DValue::BigInt(*i),
        Value::Float(f) => DValue::Double(*f),
        Value::Str(s) => DValue::Text(s.clone()),
        Value::Bytes(_) => {
            return Err(VirtualError::Unsupported {
                construct: "bytes parameter".into(),
            });
        }
        Value::List(l) => DValue::List(l.iter().map(bind).collect::<Result<_, _>>()?),
        Value::Map(_) => {
            return Err(VirtualError::Unsupported {
                construct: "map parameter".into(),
            });
        }
        Value::Temporal(_) => {
            return Err(VirtualError::Unsupported {
                construct: "temporal parameter".into(),
            });
        }
    })
}

/// Days since 1970-01-01 to (year, month, day), proleptic Gregorian (Hinnant).
fn civil(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (yoe + era * 400 + i64::from(m <= 2), m, d)
}

fn iso_date(days: i64) -> String {
    let (y, m, d) = civil(days);
    format!("{y:04}-{m:02}-{d:02}")
}

/// `utc` marks a TIMESTAMPTZ (stored as UTC): the text ends with `Z`.
fn iso_timestamp(unit: TimeUnit, v: i64, utc: bool) -> String {
    let nanos = i128::from(v)
        * match unit {
            TimeUnit::Second => 1_000_000_000,
            TimeUnit::Millisecond => 1_000_000,
            TimeUnit::Microsecond => 1_000,
            TimeUnit::Nanosecond => 1,
        };
    let day = nanos.div_euclid(86_400_000_000_000);
    let rem = nanos.rem_euclid(86_400_000_000_000);
    let (secs, frac) = (rem / 1_000_000_000, rem % 1_000_000_000);
    let mut out = format!(
        "{}T{:02}:{:02}:{:02}",
        iso_date(day as i64),
        secs / 3600,
        secs / 60 % 60,
        secs % 60
    );
    if frac != 0 {
        let digits = format!(".{frac:09}");
        out += digits.trim_end_matches('0');
    }
    if utc {
        out.push('Z');
    }
    out
}

/// `utc`: the column is a TIMESTAMPTZ (DuckDB reports its values as UTC timestamps).
fn convert(v: DValue, utc: bool) -> Result<Value, VirtualError> {
    let int = |i: i128| {
        i64::try_from(i)
            .map(Value::Int)
            .map_err(|_| src("integer out of range"))
    };
    Ok(match v {
        DValue::Null => Value::Null,
        DValue::Boolean(b) => Value::Bool(b),
        DValue::TinyInt(i) => Value::Int(i.into()),
        DValue::SmallInt(i) => Value::Int(i.into()),
        DValue::Int(i) => Value::Int(i.into()),
        DValue::BigInt(i) => Value::Int(i),
        DValue::HugeInt(i) => int(i)?,
        DValue::UTinyInt(i) => Value::Int(i.into()),
        DValue::USmallInt(i) => Value::Int(i.into()),
        DValue::UInt(i) => Value::Int(i.into()),
        DValue::UBigInt(i) => int(i.into())?,
        DValue::UHugeInt(i) => int(i128::try_from(i).map_err(|_| src("integer out of range"))?)?,
        DValue::Float(f) => Value::Float(f.into()),
        DValue::Double(f) => Value::Float(f),
        DValue::Decimal(d) if d.scale() == 0 => int(d.value())?,
        // The nearest float to the exact decimal (parsing rounds correctly).
        DValue::Decimal(d) => Value::Float(
            format!("{}e-{}", d.value(), d.scale())
                .parse()
                .map_err(|_| src("decimal out of range"))?,
        ),
        DValue::Text(s) | DValue::Enum(s) => Value::Str(s),
        DValue::Date32(d) => Value::Str(iso_date(d.into())),
        DValue::Timestamp(u, t) => Value::Str(iso_timestamp(u, t, utc)),
        DValue::List(l) | DValue::Array(l) => Value::List(
            l.into_iter()
                .map(|v| convert(v, false))
                .collect::<Result<_, _>>()?,
        ),
        // A list or map the translator built (`translate::decode_struct`).
        DValue::Struct(fields) => {
            let fields = fields
                .iter()
                .map(|(k, v)| Ok((k.clone(), convert(v.clone(), false)?)))
                .collect::<Result<Vec<_>, VirtualError>>()?;
            crate::translate::decode_struct(fields)
                .ok_or_else(|| src("unsupported source value of type Struct"))?
        }
        // `{}`: DuckDB has no empty STRUCT.
        DValue::Map(m) if m.iter().next().is_none() => Value::Map(Default::default()),
        // The type only: a cell's value does not belong in an error.
        other => {
            // `Value::data_type` is `todo!()` for these nested kinds: a panic on a query.
            let t = match &other {
                DValue::Struct(_) => "Struct".to_string(),
                DValue::Map(_) => "Map".to_string(),
                DValue::Union(..) => "Union".to_string(),
                v => format!("{:?}", v.data_type()),
            };
            return Err(src(format!("unsupported source value of type {t}")));
        }
    })
}

fn size(v: &Value) -> usize {
    16 + match v {
        Value::Str(s) => s.len(),
        Value::List(l) => l.iter().map(size).sum(),
        Value::Map(m) => m.iter().map(|(k, v)| k.len() + size(v)).sum(),
        _ => 0,
    }
}

/// What a source row costs: the measure a materialised run charges per row.
pub(crate) fn row_bytes(values: &[Value]) -> usize {
    values.iter().map(size).sum::<usize>() + 24
}

impl SourceTxn {
    pub fn snapshot(&self) -> Option<u64> {
        self.snapshot
    }

    /// The lake's latest snapshot when this transaction reads an earlier one.
    pub fn now(&self) -> Option<u64> {
        self.now.filter(|n| Some(*n) != self.snapshot)
    }

    /// The lake's latest snapshot, whichever this transaction reads.
    pub(crate) fn latest(&self) -> Option<u64> {
        self.now.or(self.snapshot)
    }

    /// The version `at` names, as [`resolve`]. A version number tells how many commits the lake
    /// had, hidden rows included, so a restricted reader chooses by date.
    pub(crate) fn resolve(&self, at: SnapshotSpec) -> Result<u64, VirtualError> {
        if self.restricted && matches!(at, SnapshotSpec::Version(_)) {
            return Err(refuse(
                "a reader under row permissions chooses a snapshot by date, not by version number",
            ));
        }
        resolve(&self.conn, at)?.map_err(|e| {
            refuse(if self.restricted {
                e.public.to_string()
            } else {
                e.message
            })
        })
    }

    pub(crate) fn pins(&self) -> &[String] {
        &self.pins
    }

    pub(crate) fn vended(&self) -> &str {
        &self.vended
    }

    /// What this transaction reads, as a cache built from it is keyed: a `files` source names
    /// its pinned Delta versions and Parquet file lists with each file's size and modification
    /// time, DuckLake names its snapshot, and a DuckDB file or directory is fixed for the life of
    /// the process (`static`).
    pub fn cache_token(&self) -> String {
        // The pinned text itself, not a hash of it: two snapshots never share a token.
        if !self.pins.is_empty() {
            return format!("files:{}|{}", self.pins.concat(), self.stamps);
        }
        match self.snapshot {
            Some(s) => format!("snapshot:{s}"),
            None => "static".into(),
        }
    }

    pub fn interrupt_handle(&self) -> Arc<InterruptHandle> {
        self.conn.interrupt_handle()
    }

    /// `ROLLBACK; BEGIN TRANSACTION`. DuckDB 2.0 aborts the transaction on a catalog or binder
    /// error, so a diagnosis that reads the source's columns must reopen it first.
    pub fn reopen(&self) -> Result<(), VirtualError> {
        self.conn
            .execute_batch("ROLLBACK; BEGIN TRANSACTION;")
            .map_err(classify)
    }

    /// A new DuckDB transaction on the same connection, after an interrupt aborted the current
    /// one. Reads stay on the same data: a DuckLake source reads its pinned snapshot by version,
    /// and a DuckDB file is open read-only.
    pub fn restart(&mut self) -> Result<(), VirtualError> {
        self.reopen()?;
        // The rollback dropped the scans' temp tables: their memory charge goes with them.
        if let Some(session) = self.remote.as_mut() {
            session.release_scans();
        }
        Ok(())
    }

    /// Runs statements that return no rows (`CREATE TEMP TABLE … AS …`).
    pub fn execute(&mut self, sql: &str) -> Result<(), VirtualError> {
        self.conn.execute_batch(sql).map_err(classify)
    }

    /// Runs `sql` as a streaming query: DuckDB produces one chunk at a time and each row is
    /// charged before it is kept, so a refused charge drops the result and DuckDB stops. Only the
    /// chunk being read sits outside the budget.
    pub fn query(
        &mut self,
        sql: &str,
        binds: &[Value],
        charge: &mut dyn FnMut(usize) -> Result<(), VirtualError>,
    ) -> Result<Vec<Vec<Value>>, VirtualError> {
        let mut out = Vec::new();
        self.for_each(sql, binds, &mut |values: Vec<Value>| {
            charge(row_bytes(&values))?;
            out.push(values);
            Ok(())
        })?;
        Ok(out)
    }

    /// Runs `sql` as a streaming query and hands each row to `f` as DuckDB produces it; an error
    /// from `f` drops the result and DuckDB stops.
    pub fn for_each<E: From<VirtualError>>(
        &mut self,
        sql: &str,
        binds: &[Value],
        f: &mut dyn FnMut(Vec<Value>) -> Result<(), E>,
    ) -> Result<(), E> {
        let params = binds.iter().map(bind).collect::<Result<Vec<_>, _>>()?;
        let mut stmt = self.conn.prepare(sql).map_err(classify)?;
        // `stream_arrow` executes with `duckdb_execute_prepared_streaming`; its iterator panics on
        // a fetch error, so the rows are read through `raw_query`, which returns the error.
        drop(
            stmt.stream_arrow(params_from_iter(params))
                .map_err(classify)?,
        );
        let utc: Vec<bool> = (0..stmt.column_count())
            .map(|i| matches!(stmt.column_type(i), DataType::Timestamp(_, Some(_))))
            .collect();
        let mut rows = stmt.raw_query();
        while let Some(row) = rows.next().map_err(classify)? {
            let mut values = Vec::with_capacity(utc.len());
            for (i, utc) in utc.iter().enumerate() {
                values.push(convert(row.get::<_, DValue>(i).map_err(classify)?, *utc)?);
            }
            f(values)?;
        }
        Ok(())
    }

    /// The warehouse (`redshift`, `databricks`) of a warehouse source; `None` for another.
    pub fn warehouse_kind(&self) -> Option<&'static str> {
        self.remote.as_ref().map(|s| s.remote().kind())
    }

    /// Replan only an allow-only, single-table reduction. A noncanonical
    /// spelling can also invalidate the text prefilter (Unicode escapes).
    pub(crate) fn redshift_reduction(
        &mut self,
        plan: &mut crate::translate::Translation,
        stop: &crate::warehouse::Stop,
        replan: impl FnOnce(String, String) -> Result<crate::translate::Translation, VirtualError>,
    ) -> Result<(), VirtualError> {
        use crate::pushdown::Pred;
        if self.warehouse_kind() != Some("redshift") || !plan.reduce_locally {
            return Ok(());
        }
        let [scan] = plan.scans.as_mut_slice() else {
            return Ok(());
        };
        let Some(term) = scan.preds.iter().find_map(|p| match p {
            Pred::AclAny(terms) if terms.len() == 1 => terms.first(),
            _ => None,
        }) else {
            return Ok(());
        };
        let candidate = replan(scan.table.clone(), term.column.clone())?;
        if candidate.scans.len() == 1
            && candidate.scans[0].aggregate.is_some()
            && candidate.scans[0]
                .preds
                .iter()
                .any(|p| matches!(p, Pred::AclExact { grants: None, .. }))
            && self
                .warehouse()?
                .exact_json(&scan.table, &term.column, &term.needles, stop)?
        {
            *plan = candidate;
        } else {
            scan.preds.retain(|p| !matches!(p, Pred::AclAny(_)));
        }
        Ok(())
    }

    fn warehouse(&mut self) -> Result<&mut crate::warehouse::Session, VirtualError> {
        self.remote
            .as_mut()
            .ok_or_else(|| src("not a warehouse source"))
    }

    /// Pins every table of `tables` for the whole transaction (Databricks: its latest Delta
    /// version, returned with its commit time; `None`: no Delta history). Redshift returns
    /// nothing: its snapshot is the session's.
    pub fn warehouse_pins(
        &mut self,
        tables: &[String],
    ) -> Result<BTreeMap<String, Option<(u64, String)>>, VirtualError> {
        self.warehouse()?
            .pin_marks(tables, &crate::warehouse::Stop::none())
    }

    /// Databricks: `table`'s Delta history, newest first (`version, timestamp, operation`).
    pub fn warehouse_history(
        &mut self,
        table: &str,
    ) -> Result<Option<crate::warehouse::History>, VirtualError> {
        self.warehouse()?
            .history(table, &crate::warehouse::Stop::none())
    }

    /// Runs `f` outside the DuckDB transaction (each statement commits, which frees the
    /// staging tables a page leaves; a warehouse source's DuckDB transaction pins nothing), then
    /// opens a new one.
    fn autocommit<T>(
        &mut self,
        f: impl FnOnce(&Connection, &mut crate::warehouse::Session) -> Result<T, VirtualError>,
    ) -> Result<T, VirtualError> {
        self.conn.execute_batch("COMMIT").map_err(classify)?;
        let session = self
            .remote
            .as_mut()
            .ok_or_else(|| src("not a warehouse source"))?;
        let r = f(&self.conn, session);
        self.conn
            .execute_batch("BEGIN TRANSACTION")
            .map_err(classify)?;
        r
    }

    /// Copies `columns` of every row of warehouse table `table` at this transaction's snapshot
    /// into the table `dest` (rendered; a table of an attached database file, so it is bounded
    /// by disk, not memory), in pages, and makes `table` a temporary view of it: the
    /// materialize queries then read it as they read any source table. Returns the rows copied.
    pub fn warehouse_copy(
        &mut self,
        table: &str,
        columns: &[String],
        dest: &str,
    ) -> Result<u64, VirtualError> {
        let n = self.autocommit(|conn, s| {
            s.copy(conn, table, columns, dest, &crate::warehouse::Stop::none())
        })?;
        self.execute(&format!(
            "CREATE OR REPLACE TEMP VIEW {} AS SELECT * FROM {dest}",
            crate::sql::quote_ident(table)
        ))?;
        Ok(n)
    }

    /// Databricks: `table`'s change data feed from version `from` to `to` (both included) into
    /// temp table `dest`: `snapshot_id`, `rowid`, `change_type` and `columns`, as DuckLake's
    /// `ducklake_table_changes` has them. Returns the change rows.
    pub fn warehouse_changes(
        &mut self,
        table: &str,
        columns: &[String],
        range: (u64, u64),
        dest: &str,
    ) -> Result<u64, VirtualError> {
        self.autocommit(|conn, s| {
            s.changes(
                conn,
                table,
                columns,
                range,
                dest,
                &crate::warehouse::Stop::none(),
            )
        })
    }

    /// Loads a hybrid bind join's keys into this transaction's temporary key table (created on
    /// first use, emptied per batch) through the appender, and returns its name. Binding a long
    /// list is the slow path (docs/design/2026-12-04-hybrid-graphs.md, spike).
    pub fn load_keys(&mut self, integer: bool, keys: &[Value]) -> Result<String, VirtualError> {
        let (table, ty) = if integer {
            ("bw_keys_i", "BIGINT")
        } else {
            ("bw_keys_s", "VARCHAR")
        };
        // Replaced, not emptied: over a warehouse the next scan load commits, which frees the
        // replaced table (a `DELETE` would keep its rows).
        self.conn
            .execute_batch(&format!("CREATE OR REPLACE TEMP TABLE {table}(key {ty});"))
            .map_err(classify)?;
        let mut app = self
            .conn
            .appender_to_catalog_and_db(table, "temp", "main")
            .map_err(classify)?;
        for k in keys {
            match k {
                Value::Int(i) => app.append_row([i]).map_err(classify)?,
                Value::Str(s) => app.append_row([s]).map_err(classify)?,
                _ => {}
            }
        }
        app.flush().map_err(classify)?;
        Ok(format!("temp.main.{table}"))
    }

    /// Fills the temp tables `sql` reads (with `binds`) from the warehouse ([`Self::fetch_scans`]).
    /// A scan that drives a join under a plain `LIMIT` ([`crate::pushdown::Scan::probe`]) first
    /// fetches a batch; when the batch was full and `sql` returns fewer rows than the `LIMIT`,
    /// the scans are fetched again with a batch 32 times larger, then with no batch at all.
    pub fn load_scans(
        &mut self,
        plan: &crate::translate::Translation,
        stop: &crate::warehouse::Stop,
        lease: Option<&crate::warehouse::Lease>,
    ) -> Result<(), VirtualError> {
        let (sql, binds) = (&plan.sql, &plan.binds);
        let mut scans = std::borrow::Cow::Borrowed(plan.scans.as_slice());
        loop {
            let fetched = self.fetch_scans(&scans, stop, lease, plan.reduce_locally)?;
            let finish = |txn: &mut Self| {
                let cap = crate::warehouse::max_rows();
                if plan.reduce_locally
                    && fetched.iter().any(|&n| n > cap)
                    && txn.count_rows(sql, binds)? > cap
                {
                    let message = if txn.restricted {
                        crate::error::RESULT_TOO_LARGE.to_owned()
                    } else {
                        format!(
                            "warehouse result exceeds server.virtual_warehouse_max_rows ({cap})"
                        )
                    };
                    return Err(VirtualError::TooLarge(message));
                }
                Ok(())
            };
            let Some(i) = scans.iter().position(|s| s.probe.is_some()) else {
                return finish(self);
            };
            let (want, batch) = (scans[i].probe.unwrap_or(0), scans[i].limit.unwrap_or(0));
            // Fewer rows than the batch are all the table's; more, a fetch the batch did not
            // bound (`Session::fetch`): either way the join has all its rows.
            if fetched[i] != batch || self.count_rows(sql, binds)? >= want {
                return finish(self);
            }
            let s = &mut scans.to_mut()[i];
            if batch >= crate::pushdown::PROBE_MAX {
                (s.limit, s.probe) = (None, None);
            } else {
                s.limit = Some(batch.saturating_mul(32).min(crate::pushdown::PROBE_MAX));
            }
        }
    }

    /// How many rows `sql` returns over the loaded scans.
    fn count_rows(&mut self, sql: &str, binds: &[Value]) -> Result<u64, VirtualError> {
        let mut n = 0u64;
        self.for_each(
            &format!("SELECT count(*) FROM ({sql}) AS \"bw:probe\""),
            binds,
            &mut |row: Vec<Value>| {
                if let Some(Value::Int(c)) = row.first() {
                    n = *c as u64;
                }
                Ok::<(), VirtualError>(())
            },
        )?;
        Ok(n)
    }

    /// Fills the temp table of every scan from the warehouse, in an order that lets a fetched
    /// scan restrict the next one through an equality join (a semi-join, at most
    /// `SEMI_JOIN_MAX` values), and returns the rows each fetched. Each scan drops the previous
    /// statement's table of the same name.
    fn fetch_scans(
        &mut self,
        scans: &[crate::pushdown::Scan],
        stop: &crate::warehouse::Stop,
        lease: Option<&crate::warehouse::Lease>,
        reduce: bool,
    ) -> Result<Vec<u64>, VirtualError> {
        use crate::pushdown::{Op, Pred};
        let mut fetched = vec![0u64; scans.len()];
        if self.remote.is_none() {
            return Ok(fetched);
        }
        // The previous load's tables (an earlier statement's or bind batch's): drop them all and
        // commit, which is what frees them; DuckDB keeps a table dropped inside an open
        // transaction until that transaction ends. A warehouse source's DuckDB transaction pins
        // nothing (the snapshot is the remote session, and `bw_visible` is created before
        // `BEGIN`), and no statement is in flight on this connection while scans load, so the
        // commit changes no result; the key table loaded just before survives it.
        let old: Vec<String> = {
            let mut stmt = self
                .conn
                .prepare(
                    "SELECT table_name FROM duckdb_tables() WHERE temporary \
                     AND table_name LIKE 'bw\\_scan\\_%' ESCAPE '\\'",
                )
                .map_err(classify)?;
            let names = stmt
                .query_map([], |r| r.get::<_, String>(0))
                .map_err(classify)?;
            names.collect::<Result<_, _>>().map_err(classify)?
        };
        let mut sql: String = old
            .iter()
            .map(|n| {
                format!(
                    "DROP TABLE IF EXISTS temp.main.{};",
                    crate::sql::quote_ident(n)
                )
            })
            .collect();
        sql += "COMMIT; BEGIN TRANSACTION;";
        self.conn.execute_batch(&sql).map_err(classify)?;
        if let Some(session) = self.remote.as_mut() {
            session.release_scans();
        }
        if self.deny_all {
            let session = self.remote.as_mut().expect("checked above");
            for s in scans {
                session.empty(&self.conn, s)?;
            }
            return Ok(fetched);
        }
        let anchored = |s: &crate::pushdown::Scan| {
            s.limit.is_some()
                || s.preds
                    .iter()
                    .any(|p| matches!(p, Pred::In(..) | Pred::Cmp(_, Op::Eq, _)))
        };
        // All the tables' snapshot pins at once, before the first scan reads.
        self.remote
            .as_mut()
            .expect("checked above")
            .pin_all(scans, stop)?;
        let mut done = vec![false; scans.len()];
        loop {
            let pending: Vec<usize> = (0..scans.len()).filter(|i| !done[*i]).collect();
            let joined = |i: &&usize| scans[**i].joins.iter().any(|(_, j, _)| done[*j]);
            let next = pending
                .iter()
                .find(|i| anchored(&scans[**i]))
                .or_else(|| pending.iter().find(joined))
                .or(pending.first())
                .copied();
            let Some(i) = next else { break };
            let s = &scans[i];
            let mut extra: Option<Pred> = None;
            let kinds = self.columns(&s.table)?;
            for (col, j, other) in &s.joins {
                if !done[*j] {
                    continue;
                }
                let values = distinct(&self.conn, &scans[*j].temp, other)?;
                // The list must match the column's type, or the warehouse refuses it.
                let kind = kinds.iter().find(|(c, _)| c == col).map(|(_, k)| k);
                let fits = match kind {
                    Some(ColumnType::Integer) => values.iter().all(|v| matches!(v, Value::Int(_))),
                    Some(ColumnType::String) => values.iter().all(|v| matches!(v, Value::Str(_))),
                    _ => false,
                };
                let smaller = extra
                    .as_ref()
                    .is_none_or(|p| matches!(p, Pred::In(_, e) if e.len() > values.len()));
                if values.len() <= crate::warehouse::SEMI_JOIN_MAX && fits && smaller {
                    extra = Some(Pred::In(col.clone(), values));
                }
            }
            let session = self.remote.as_mut().expect("checked above");
            let restricted = self.restricted;
            fetched[i] = session
                .fetch(&self.conn, s, extra, stop, lease, reduce)
                .map_err(|e| match e {
                    VirtualError::TooLarge(_) if restricted => {
                        VirtualError::TooLarge(crate::error::RESULT_TOO_LARGE.into())
                    }
                    e => e,
                })?;
            done[i] = true;
        }
        Ok(fetched)
    }

    /// The statements the scans send, values as placeholders (`EXPLAIN`), with the versions of
    /// the tables read so far if `pins`.
    pub fn explain_scans(&self, scans: &[crate::pushdown::Scan], pins: bool) -> String {
        let Some(r) = &self.remote else {
            return String::new();
        };
        scans
            .iter()
            .map(|s| format!("\n-- {} <- {}", s.temp, r.explain(s, pins)))
            .collect()
    }

    /// The columns of `table` at this transaction's snapshot.
    pub fn columns(&self, table: &str) -> Result<Vec<(String, ColumnType)>, VirtualError> {
        self.columns_at(table, self.now.and(self.snapshot))
    }

    pub(crate) fn columns_at(
        &self,
        table: &str,
        version: Option<u64>,
    ) -> Result<Vec<(String, ColumnType)>, VirtualError> {
        if let Some(r) = &self.remote {
            if r.remote().tables().contains(table) {
                return r.remote().remote_columns(table);
            }
        }
        let name = table
            .split('.')
            .map(|p| format!("\"{}\"", p.replace('"', "\"\"")))
            .collect::<Vec<_>>()
            .join(".");
        let at = version.map_or(String::new(), |v| format!(" AT (VERSION => {v})"));
        let mut stmt = self
            .conn
            .prepare(&format!("DESCRIBE SELECT * FROM {name}{at}"))
            .map_err(classify)?;
        let rows = stmt
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
            .map_err(classify)?;
        rows.map(|r| r.map(|(n, t)| (n, ColumnType::parse(&t))).map_err(classify))
            .collect()
    }
}

/// The distinct non-null values of `column` in temp table `table`, at most one past
/// `SEMI_JOIN_MAX`.
fn distinct(conn: &Connection, table: &str, column: &str) -> Result<Vec<Value>, VirtualError> {
    let sql = format!(
        "SELECT DISTINCT {c} FROM temp.main.{t} WHERE {c} IS NOT NULL LIMIT {}",
        crate::warehouse::SEMI_JOIN_MAX + 1,
        c = crate::sql::quote_ident(column),
        t = crate::sql::quote_ident(table)
    );
    let mut stmt = conn.prepare(&sql).map_err(classify)?;
    let rows = stmt
        .query_map([], |r| r.get::<_, DValue>(0))
        .map_err(classify)?;
    rows.map(|v| convert(v.map_err(classify)?, false)).collect()
}

#[cfg(test)]
mod s3_tests {
    use super::*;

    #[test]
    fn secret_points_at_an_s3_compatible_endpoint() {
        assert_eq!(
            s3_secret(None, None),
            "CREATE SECRET (TYPE s3, PROVIDER credential_chain, REFRESH auto, VALIDATION none);"
        );
        let s3 = S3Spec {
            endpoint: Some("minio:9000".into()),
            url_style: Some(UrlStyle::Path),
            use_ssl: Some(false),
            region: None,
        };
        assert_eq!(
            s3_secret(Some("eu-west-1"), Some(&s3)),
            "CREATE SECRET (TYPE s3, PROVIDER credential_chain, REFRESH auto, VALIDATION none, \
             REGION 'eu-west-1', ENDPOINT 'minio:9000', URL_STYLE 'path', USE_SSL false);"
        );
    }

    /// Instances share `memory.virtual`: each gets its limit or what is left, an open that
    /// would get less than the floor fails, and a closed instance gives its part back.
    #[test]
    fn instances_carve_their_memory_from_the_shared_total() {
        static SHARED: Mutex<(u64, u64)> = Mutex::new((0, 0));
        let (unlimited, mib) = reserve_in(&SHARED, 1024).unwrap();
        assert_eq!(mib, 1024);
        drop(unlimited);
        SHARED.lock().unwrap().0 = 1100;
        let (a, mib) = reserve_in(&SHARED, 1024).unwrap();
        assert_eq!(mib, 1024);
        let (b, mib) = reserve_in(&SHARED, 1024).unwrap();
        assert_eq!(mib, 76);
        let error = reserve_in(&SHARED, 1024).err().unwrap().to_string();
        assert!(
            error.contains("1100 of 1100 MiB (memory.virtual)"),
            "{error}"
        );
        // A smaller ask than the floor is never refused for being small.
        drop(b);
        let (c, mib) = reserve_in(&SHARED, 32).unwrap();
        assert_eq!(mib, 32);
        drop((a, c));
        assert_eq!(*SHARED.lock().unwrap(), (1100, 0));
    }
}

#[cfg(test)]
mod spill_tests {
    use super::*;

    #[test]
    fn sweep_spill_removes_only_what_no_open_source_uses() {
        let base = tempfile::tempdir().unwrap();
        let live = SpillDir::new(base.path()).unwrap();
        std::fs::write(live.path().join("duckdb_temp_block"), [0u8; 64]).unwrap();
        let old = base.path().join("spill-old");
        std::fs::create_dir_all(&old).unwrap();
        std::fs::write(old.join("duckdb_temp_block"), [0u8; 128]).unwrap();
        assert_eq!(sweep_spill(base.path()), (1, 128));
        assert!(live.path().exists() && !old.exists());
        let path = live.path().to_path_buf();
        drop(live);
        assert!(!path.exists());
        assert_eq!(sweep_spill(base.path()), (0, 0));
    }
}

#[cfg(test)]
mod build_credentials_tests {
    use super::*;

    /// A cache build must get the catalog password the serving instance gets, or libpq falls
    /// back to the process's `PGPASSWORD` and the build is refused by the catalog.
    #[test]
    fn cache_build_gets_the_ducklake_catalog_password() {
        let spec = SourceSpec::DuckLake {
            catalog: "postgres:dbname=l host=h".into(),
            data_path: None,
            snapshot: SnapshotSpec::Latest,
            s3: None,
        };
        let options = DuckOptions {
            memory_limit_mib: 64,
            threads: 1,
            extension_dir: Some(std::env::temp_dir()),
            spill: None,
        };
        let creds = Credentials::DuckLake {
            pg_password: Some("pw-under-test".into()),
            s3: None,
        };
        let build = prepare(&spec, &options, true, None, Some(&creds)).unwrap();
        assert!(build
            .setup
            .contains("CREATE SECRET (TYPE postgres, PASSWORD 'pw-under-test')"));
    }
}
