//! Export queries for materializing a virtual graph into a stored one: per mapped table, each
//! row's canonical identity and content hash (as SQL, so a caller can diff it inside DuckDB), and
//! the full rows of a table or of chosen keys, streamed. Identity and value conversions are the
//! translator's own (`entity_id_sql`, `bw_iso`).
use crate::discovery::{properties, PropertyTypes};
use crate::duck::{ColumnType, SourceTxn};
use crate::error::VirtualError;
use crate::graph::property_type;
use crate::mapping::{AclColumns, EdgeTable, VertexTable, VirtualMapping};
use crate::sql::{render, Select, SelectItem, SqlExpr, SqlQuery, TableRef};
use crate::translate::{bx, call, col, entity_id_sql, select_of};
use brainwire_core::acl::NodeAcl;
use brainwire_core::schema::{GraphMapping, ScalarType};
use brainwire_core::value::Value;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Copy)]
pub enum Table<'a> {
    Vertex(&'a VertexTable),
    Edge(&'a EdgeTable),
}

pub struct KeyRow {
    pub key: String,
    pub hash: u64,
    /// Endpoint keys, for edges only.
    pub source: Option<String>,
    pub target: Option<String>,
}

pub struct FullRow {
    pub key: String,
    pub props: BTreeMap<String, Value>,
    pub acl: Option<NodeAcl>,
    pub source: Option<String>,
    pub target: Option<String>,
}

impl<'a> Table<'a> {
    fn name(&self) -> &'a str {
        match self {
            Self::Vertex(v) => &v.table,
            Self::Edge(e) => &e.table,
        }
    }

    fn key(&self) -> &'a [String] {
        match self {
            Self::Vertex(v) => &v.key,
            Self::Edge(e) => &e.key,
        }
    }

    /// `(property name, column)` as the virtual graph exposes them.
    fn props(&self) -> Vec<(String, String)> {
        match self {
            Self::Vertex(v) => properties(&v.properties, &v.key),
            Self::Edge(e) => properties(&e.properties, &e.key),
        }
    }

    fn acl(&self) -> Option<&'a AclColumns> {
        match self {
            Self::Vertex(v) => v.acl.as_ref(),
            Self::Edge(_) => None,
        }
    }
}

/// Property types by table and column, as the virtual graph derives them from the source.
pub fn property_types(
    txn: &SourceTxn,
    mapping: &VirtualMapping,
) -> Result<PropertyTypes, VirtualError> {
    let mut out = PropertyTypes::new();
    for table in mapping
        .nodes
        .iter()
        .map(|n| &n.table)
        .chain(mapping.edges.iter().map(|e| &e.table))
    {
        let cols = txn.columns(table)?;
        out.insert(
            table.clone(),
            cols.iter()
                .filter_map(|(c, t)| Some((c.clone(), property_type(t)?)))
                .collect(),
        );
    }
    Ok(out)
}

fn scalar_name(t: &ScalarType) -> &'static str {
    match t {
        ScalarType::Boolean => "boolean",
        ScalarType::Integer => "integer",
        ScalarType::Float => "float",
        ScalarType::String => "string",
    }
}

/// The ontology a stored graph needs to hold the virtual graph's data (the harness's oracle
/// shape): exposed properties with their types, and `edge_key` as every edge type's merge key.
pub fn ontology(mapping: &VirtualMapping, types: &PropertyTypes) -> GraphMapping {
    let typed = |table: &str, props: &[(String, String)]| -> BTreeMap<String, &'static str> {
        props
            .iter()
            .filter_map(|(n, c)| Some((n.clone(), scalar_name(types.get(table)?.get(c)?))))
            .collect()
    };
    let nodes: Vec<_> = mapping
        .nodes
        .iter()
        .map(|n| {
            let p = properties(&n.properties, &n.key);
            serde_json::json!({
                "label": n.label,
                "properties": p.iter().map(|(n, _)| n).collect::<Vec<_>>(),
                "property_types": typed(&n.table, &p),
            })
        })
        .collect();
    let edges: Vec<_> = mapping
        .edges
        .iter()
        .map(|e| {
            let p = properties(&e.properties, &e.key);
            let mut names = vec!["edge_key".to_string()];
            names.extend(p.iter().map(|(n, _)| n.clone()));
            serde_json::json!({
                "type": e.rel_type,
                "from": {"label": e.source.label},
                "to": {"label": e.target.label},
                "properties": names,
                "property_types": typed(&e.table, &p),
                "merge_key_fields": ["edge_key"],
            })
        })
        .collect();
    serde_json::from_value(serde_json::json!({"version": "1", "nodes": nodes, "edges": edges}))
        .expect("the ontology JSON is built to the GraphMapping shape")
}

/// Reads a column as the virtual graph does: temporal columns as ISO text.
struct Reader(BTreeSet<String>);

impl Reader {
    fn of(txn: &SourceTxn, table: &str) -> Result<Self, VirtualError> {
        Ok(Self(
            txn.columns(table)?
                .into_iter()
                .filter(|(_, t)| *t == ColumnType::Temporal)
                .map(|(c, _)| c)
                .collect(),
        ))
    }

    fn col(&self, c: &str) -> SqlExpr {
        let e = col("t", c);
        if self.0.contains(c) {
            call("bw_iso", vec![e])
        } else {
            e
        }
    }

    fn id(&self, cols: &[String]) -> SqlExpr {
        entity_id_sql(cols.iter().map(|c| self.col(c)).collect())
    }
}

/// The ACL columns that become a `NodeAcl` (`document_id` does not).
fn acl_cols(a: &AclColumns) -> [Option<&String>; 5] {
    [
        Some(&a.allow),
        a.deny.as_ref(),
        a.connector_ids.as_ref(),
        a.source_table.as_ref(),
        a.sources.as_ref(),
    ]
}

fn from(txn: &SourceTxn, table: &str) -> Option<TableRef> {
    Some(TableRef {
        name: table.into(),
        alias: "t".into(),
        at_version: txn.snapshot(),
    })
}

/// Source and target endpoint keys; empty for a vertex table.
fn endpoints(t: Table<'_>, r: &Reader) -> Vec<SqlExpr> {
    match t {
        Table::Edge(e) => vec![r.id(&e.source.columns), r.id(&e.target.columns)],
        Table::Vertex(_) => vec![],
    }
}

/// Everything the hash covers: exported properties, ACL columns, edge endpoints.
fn hashed(t: Table<'_>, r: &Reader) -> Vec<SqlExpr> {
    let mut v: Vec<SqlExpr> = t.props().iter().map(|(_, c)| r.col(c)).collect();
    if let Some(a) = t.acl() {
        v.extend(acl_cols(a).into_iter().flatten().map(|c| r.col(c)));
    }
    v.extend(endpoints(t, r));
    v
}

fn sql_of(body: Select) -> String {
    let q = SqlQuery {
        with: vec![],
        materialized: vec![],
        body,
        unions: vec![],
    };
    render(&q, &[])
}

fn text(v: &Value) -> Option<String> {
    match v {
        Value::Str(s) => Some(s.clone()),
        _ => None,
    }
}

fn named(e: SqlExpr, name: &str) -> SelectItem {
    SelectItem::Expr(e, Some(name.into()))
}

/// Every source row with a key, as the virtual graph sees it (a NULL first key column is an
/// absent node), with the given items.
fn keyed_select(txn: &SourceTxn, table: Table<'_>, r: &Reader, items: Vec<SelectItem>) -> Select {
    let mut sel = select_of(items, from(txn, table.name()));
    sel.where_ = Some(SqlExpr::IsNull(bx(r.col(&table.key()[0])), true));
    sel
}

/// SQL of `key, hash, source, target` (VARCHAR, UBIGINT, VARCHAR, VARCHAR), one row per source
/// row with a key; `source` and `target` are the endpoint keys of an edge and NULL for a vertex.
pub fn keys_sql(txn: &SourceTxn, table: Table<'_>) -> Result<String, VirtualError> {
    let r = Reader::of(txn, table.name())?;
    let null = || SqlExpr::Cast(bx(SqlExpr::Null), "VARCHAR".into());
    let mut ends = endpoints(table, &r).into_iter();
    let items = vec![
        named(r.id(table.key()), "key"),
        named(call("hash", hashed(table, &r)), "hash"),
        named(ends.next().unwrap_or_else(null), "source"),
        named(ends.next().unwrap_or_else(null), "target"),
    ];
    Ok(sql_of(keyed_select(txn, table, &r, items)))
}

/// One row per source row with a key: identity, content hash and endpoints (`keys_sql`).
pub fn keys(
    txn: &mut SourceTxn,
    _mapping: &VirtualMapping,
    table: Table<'_>,
) -> Result<Vec<KeyRow>, VirtualError> {
    // DuckDB's `hash` is UBIGINT; text keeps the full 64 bits through the Value type.
    let sql = format!(
        "SELECT key, CAST(hash AS VARCHAR), source, target FROM ({})",
        keys_sql(txn, table)?
    );
    txn.query(&sql, &[], &mut |_| Ok(()))?
        .into_iter()
        .map(|row| {
            let hash = text(&row[1])
                .and_then(|s| s.parse::<u64>().ok())
                .ok_or_else(|| VirtualError::Source("export: hash is not a u64".into()))?;
            Ok(KeyRow {
                key: text(&row[0]).unwrap_or_default(),
                hash,
                source: text(&row[2]),
                target: text(&row[3]),
            })
        })
        .collect()
}

fn strings(v: &Value) -> Vec<String> {
    match v {
        Value::List(l) => l.iter().filter_map(text).collect(),
        _ => vec![],
    }
}

const KEYS_TABLE: &str = "bw_export_keys";

/// Fills the TEMP key table; values are binds, a few hundred per statement.
fn load_keys(txn: &mut SourceTxn, keys: &[String]) -> Result<(), VirtualError> {
    let none = |_: usize| Ok(());
    txn.query(
        &format!("CREATE OR REPLACE TEMP TABLE {KEYS_TABLE}(key VARCHAR)"),
        &[],
        &mut { none },
    )?;
    for chunk in keys.chunks(500) {
        let values = (1..=chunk.len())
            .map(|i| format!("(${i})"))
            .collect::<Vec<_>>()
            .join(",");
        let binds: Vec<Value> = chunk.iter().cloned().map(Value::Str).collect();
        txn.query(
            &format!("INSERT INTO {KEYS_TABLE} VALUES {values}"),
            &binds,
            &mut { none },
        )?;
    }
    Ok(())
}

/// Full rows for the given canonical keys only.
pub fn rows(
    txn: &mut SourceTxn,
    _mapping: &VirtualMapping,
    table: Table<'_>,
    keys: &[String],
) -> Result<Vec<FullRow>, VirtualError> {
    if keys.is_empty() {
        return Ok(vec![]);
    }
    // The requested keys in a TEMP table of the pinned source transaction.
    load_keys(txn, keys)?;
    let mut out = Vec::new();
    let result = full_rows(txn, table, Some(KEYS_TABLE), &mut |row| {
        out.push(row);
        Ok::<_, VirtualError>(())
    });
    let _ = txn.query(
        &format!("DROP TABLE IF EXISTS {KEYS_TABLE}"),
        &[],
        &mut |_| Ok(()),
    );
    result.map(|()| out)
}

/// Streams the full rows of `table` to `f`, one source scan. `only`, when given, is a relation
/// with a `key` column (a table name or `read_parquet(…)`): just the rows whose canonical key it
/// holds.
pub fn full_rows<E: From<VirtualError>>(
    txn: &mut SourceTxn,
    table: Table<'_>,
    only: Option<&str>,
    f: &mut dyn FnMut(FullRow) -> Result<(), E>,
) -> Result<(), E> {
    let r = Reader::of(txn, table.name())?;
    let props = table.props();
    let acl = table.acl();
    let mut exprs = vec![r.id(table.key())];
    exprs.extend(props.iter().map(|(_, c)| r.col(c)));
    if let Some(a) = acl {
        exprs.extend(
            acl_cols(a)
                .into_iter()
                .map(|c| c.map_or(SqlExpr::Null, |c| r.col(c))),
        );
    }
    exprs.extend(endpoints(table, &r));
    // Named so the semi-join below can wrap the scan.
    let items = exprs
        .into_iter()
        .enumerate()
        .map(|(i, e)| {
            named(
                e,
                &if i == 0 {
                    "key".into()
                } else {
                    format!("c{i}")
                },
            )
        })
        .collect();
    let mut sql = sql_of(keyed_select(txn, table, &r, items));
    if let Some(only) = only {
        sql = format!("SELECT s.* FROM ({sql}) AS s WHERE s.key IN (SELECT key FROM {only})");
    }
    let acl_at = 1 + props.len();
    let end_at = acl_at + if acl.is_some() { 5 } else { 0 };
    txn.for_each(&sql, &[], &mut |row: Vec<Value>| {
        let node_acl = acl.and_then(|_| {
            let a = &row[acl_at..acl_at + 5];
            // A NULL `allow` is a row without ACL metadata.
            (!matches!(a[0], Value::Null)).then(|| NodeAcl {
                allow: strings(&a[0]),
                deny: strings(&a[1]),
                connector_ids: strings(&a[2]),
                source_table: text(&a[3]).filter(|s| !s.is_empty()),
                sources: strings(&a[4]),
            })
        });
        f(FullRow {
            key: text(&row[0]).unwrap_or_default(),
            props: props
                .iter()
                .zip(&row[1..acl_at])
                .filter(|(_, v)| !matches!(v, Value::Null))
                .map(|((n, _), v)| (n.clone(), v.clone()))
                .collect(),
            acl: node_acl,
            source: row.get(end_at).and_then(text),
            target: row.get(end_at + 1).and_then(text),
        })
    })
}
