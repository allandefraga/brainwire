//! Validates a mapping against its source: tables, columns, types, keys, dangling edges.
use crate::credentials::refused;
use crate::duck::{ColumnType, DuckSource, SourceTxn};
use crate::error::VirtualError;
use crate::mapping::{AclColumns, VirtualMapping};
use crate::warehouse::Remote;
use brainwire_core::value::Value;
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceReport {
    pub snapshot: Option<u64>,
    /// Rows with a whole key, per table.
    pub rows: BTreeMap<String, u64>,
    /// Rows left out for a NULL in a key column, per node label and relationship type. They are
    /// no nodes and no relationships: every reference to a table reads `key IS NOT NULL`
    /// (`translate`), and a source may gain such rows at any time.
    pub rows_without_key: BTreeMap<String, u64>,
    /// Keyed edge rows whose source or target key matches no vertex row, per relationship type.
    pub dangling_edges: BTreeMap<String, u64>,
}

impl SourceReport {
    /// The rows left out for a NULL in their key, in words; `None` when there are none.
    pub fn left_out(&self) -> Option<String> {
        let some: Vec<String> = self
            .rows_without_key
            .iter()
            .filter(|(_, n)| **n > 0)
            .map(|(name, n)| format!("{name} {n}"))
            .collect();
        (!some.is_empty()).then(|| format!("rows left out (NULL in the key): {}", some.join(", ")))
    }
}

fn bad(msg: String) -> VirtualError {
    VirtualError::Mapping(msg)
}

fn q(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

fn qt(table: &str) -> String {
    table.split('.').map(q).collect::<Vec<_>>().join(".")
}

/// Where the check's counts run: DuckDB, or the warehouse itself (its dialect's quoting).
#[derive(Clone, Copy)]
struct On<'a>(Option<&'a Remote>);

impl On<'_> {
    fn q(&self, s: &str) -> String {
        self.0.map_or_else(|| q(s), |r| r.quote(s))
    }
    fn qt(&self, t: &str) -> Result<String, VirtualError> {
        self.0.map_or_else(|| Ok(qt(t)), |r| r.qualified(t))
    }
    fn cols(&self, list: &[String], prefix: &str) -> String {
        list.iter()
            .map(|c| format!("{prefix}{}", self.q(c)))
            .collect::<Vec<_>>()
            .join(", ")
    }
    fn count(&self, txn: &mut SourceTxn, sql: &str) -> Result<u64, VirtualError> {
        match self.0 {
            Some(r) => r.count_sql(sql),
            None => count(txn, sql),
        }
    }
}

fn count(txn: &mut SourceTxn, sql: &str) -> Result<u64, VirtualError> {
    match txn
        .query(sql, &[], &mut |_| Ok(()))?
        .first()
        .and_then(|r| r.first())
    {
        Some(Value::Int(n)) => Ok(*n as u64),
        other => Err(VirtualError::Source(format!(
            "unexpected count result {other:?}"
        ))),
    }
}

struct Wanted<'a> {
    name: &'a str,
    list: bool,
    key: bool,
    /// Skip the `Other` refusal (`document_id` only needs to exist).
    any: bool,
}

fn check_columns(txn: &SourceTxn, table: &str, wanted: &[Wanted]) -> Result<(), VirtualError> {
    let actual = txn.columns(table).map_err(|e| match e {
        // A login or connection failure is not the mapping's.
        VirtualError::Source(m) if !refused(&m) => bad(format!("table \"{table}\": {m}")),
        e => e,
    })?;
    for w in wanted {
        let Some((_, ty)) = actual.iter().find(|(n, _)| n == w.name) else {
            return Err(bad(format!(
                "table \"{table}\" has no column \"{}\"",
                w.name
            )));
        };
        let ok = if w.any {
            true
        } else if w.list {
            *ty == ColumnType::StringList
        } else if w.key {
            matches!(
                ty,
                ColumnType::Integer
                    | ColumnType::String
                    | ColumnType::Boolean
                    | ColumnType::Temporal
            )
        } else {
            !matches!(ty, ColumnType::Other(_))
        };
        if !ok {
            let why = match ty {
                ColumnType::Other(t) => format!("unsupported type {t}"),
                t if w.list => format!("is {t:?} but must be a list of strings"),
                t => format!(
                    "type {t:?} cannot be a key (use integer, string, boolean, date or timestamp)"
                ),
            };
            return Err(bad(format!(
                "table \"{table}\" column \"{}\": {why}",
                w.name
            )));
        }
    }
    Ok(())
}

fn acl_wanted(a: &AclColumns) -> Vec<Wanted<'_>> {
    fn w(name: &str, list: bool, any: bool) -> Wanted<'_> {
        Wanted {
            name,
            list,
            key: false,
            any,
        }
    }
    let mut v: Vec<_> = a.list_columns().map(|c| w(c, true, false)).collect();
    if let Some(c) = a.node_columns()[3] {
        v.push(w(c, false, false));
    }
    if let Some(c) = &a.document_id {
        v.push(w(c, false, true));
    }
    v
}

/// The key columns' `IS NOT NULL`, as `translate` filters every reference.
fn keyed(on: On, key: &[String], prefix: &str) -> String {
    key.iter()
        .map(|c| format!("{prefix}{} IS NOT NULL", on.q(c)))
        .collect::<Vec<_>>()
        .join(" AND ")
}

/// The rows with a whole key, which must be unique, and the rows without one.
fn check_key(
    on: On,
    txn: &mut SourceTxn,
    table: &str,
    key: &[String],
) -> Result<(u64, u64), VirtualError> {
    let t = on.qt(table)?;
    let keyed = keyed(on, key, "");
    let without = on.count(
        txn,
        &format!("SELECT count(*) FROM {t} WHERE NOT ({keyed})"),
    )?;
    let rows = on.count(txn, &format!("SELECT count(*) FROM {t} WHERE {keyed}"))?;
    let distinct = on.count(
        txn,
        &format!(
            "SELECT count(*) FROM (SELECT DISTINCT {} FROM {t} WHERE {keyed}) AS d",
            on.cols(key, "")
        ),
    )?;
    if distinct != rows {
        return Err(bad(format!(
            "table \"{table}\" has duplicate values in key ({})",
            key.join(", ")
        )));
    }
    Ok((rows, without))
}

pub fn check_source(
    mapping: &VirtualMapping,
    source: &DuckSource,
) -> Result<SourceReport, VirtualError> {
    // One read-only transaction, so every count sees the same snapshot (a warehouse counts in
    // its own statements, each at the table's latest state).
    let mut txn = source.begin(None)?;
    let on = On(source.remote().map(|r| &**r));
    let mut report = SourceReport {
        snapshot: txn.snapshot(),
        rows: BTreeMap::new(),
        rows_without_key: BTreeMap::new(),
        dangling_edges: BTreeMap::new(),
    };
    for n in &mapping.nodes {
        let mut wanted: Vec<Wanted> = n
            .key
            .iter()
            .map(|c| Wanted {
                name: c,
                list: false,
                key: true,
                any: false,
            })
            .collect();
        wanted.extend(n.properties.values().map(|c| Wanted {
            name: c,
            list: false,
            key: false,
            any: false,
        }));
        if let Some(a) = &n.acl {
            wanted.extend(acl_wanted(a));
        }
        check_columns(&txn, &n.table, &wanted)?;
        let (rows, without) = check_key(on, &mut txn, &n.table, &n.key)?;
        report.rows.insert(n.table.clone(), rows);
        report.rows_without_key.insert(n.label.clone(), without);
    }
    for e in &mapping.edges {
        let mut wanted: Vec<Wanted> = e
            .key
            .iter()
            .map(|c| Wanted {
                name: c,
                list: false,
                key: true,
                any: false,
            })
            .collect();
        wanted.extend(
            e.source
                .columns
                .iter()
                .chain(&e.target.columns)
                .chain(e.properties.values())
                .map(|c| Wanted {
                    name: c,
                    list: false,
                    key: false,
                    any: false,
                }),
        );
        check_columns(&txn, &e.table, &wanted)?;
        let (rows, without) = check_key(on, &mut txn, &e.table, &e.key)?;
        report.rows.insert(e.table.clone(), rows);
        *report
            .rows_without_key
            .entry(e.rel_type.clone())
            .or_default() += without;
        let mut dangling = Vec::new();
        for ep in [&e.source, &e.target] {
            // Validated: the label exists and its key has as many columns as the endpoint.
            let v = mapping
                .vertex(&ep.label)
                .ok_or_else(|| bad(format!("{}: unknown label {}", e.rel_type, ep.label)))?;
            let join = v
                .key
                .iter()
                .zip(&ep.columns)
                .map(|(k, c)| format!("v.{} = e.{}", on.q(k), on.q(c)))
                .collect::<Vec<_>>()
                .join(" AND ");
            dangling.push(format!(
                "NOT EXISTS (SELECT 1 FROM {} v WHERE {join})",
                on.qt(&v.table)?
            ));
        }
        let n = on.count(
            &mut txn,
            &format!(
                "SELECT count(*) FROM {} e WHERE {} AND ({})",
                on.qt(&e.table)?,
                keyed(on, &e.key, "e."),
                dangling.join(" OR ")
            ),
        )?;
        report.dangling_edges.insert(e.rel_type.clone(), n);
    }
    Ok(report)
}
