//! Export queries for materializing a virtual graph into a stored one: per mapped table, each
//! row's canonical identity and content hash, and the full rows of chosen keys. Identity and
//! value conversions are the translator's own (`entity_id_sql`, `bw_iso`).
use crate::discovery::{properties, PropertyTypes};
use crate::duck::{ColumnType, SourceTxn};
use crate::error::VirtualError;
use crate::graph::property_type;
use crate::mapping::{AclColumns, EdgeTable, VertexTable, VirtualMapping};
use crate::sql::{
    render, BinOp, Join, JoinKind, JoinSource, Select, SelectItem, SqlExpr, SqlQuery, TableRef,
};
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

fn item(e: SqlExpr) -> SelectItem {
    SelectItem::Expr(e, None)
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

fn run(
    txn: &mut SourceTxn,
    body: Select,
    with: Vec<(String, Vec<Select>)>,
    binds: &[Value],
) -> Result<Vec<Vec<Value>>, VirtualError> {
    let q = SqlQuery {
        with,
        materialized: vec![],
        body,
        unions: vec![],
    };
    // Memory is bounded by the caller's chunking.
    txn.query(&render(&q, binds), binds, &mut |_| Ok(()))
}

fn text(v: &Value) -> Option<String> {
    match v {
        Value::Str(s) => Some(s.clone()),
        _ => None,
    }
}

/// One row per source row with a key, as the virtual graph sees it (a NULL first key column is
/// an absent node).
pub fn keys(
    txn: &mut SourceTxn,
    _mapping: &VirtualMapping,
    table: Table<'_>,
) -> Result<Vec<KeyRow>, VirtualError> {
    let r = Reader::of(txn, table.name())?;
    // DuckDB's `hash` is UBIGINT; text keeps the full 64 bits through the Value type.
    let hash = SqlExpr::Cast(bx(call("hash", hashed(table, &r))), "VARCHAR".into());
    let mut items = vec![item(r.id(table.key())), item(hash)];
    items.extend(endpoints(table, &r).into_iter().map(item));
    let mut sel = select_of(items, from(txn, table.name()));
    sel.where_ = Some(SqlExpr::IsNull(bx(r.col(&table.key()[0])), true));
    run(txn, sel, vec![], &[])?
        .into_iter()
        .map(|row| {
            let hash = text(&row[1])
                .and_then(|s| s.parse::<u64>().ok())
                .ok_or_else(|| VirtualError::Source("export: hash is not a u64".into()))?;
            Ok(KeyRow {
                key: text(&row[0]).unwrap_or_default(),
                hash,
                source: row.get(2).and_then(text),
                target: row.get(3).and_then(text),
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
    let r = Reader::of(txn, table.name())?;
    let props = table.props();
    let acl = table.acl();
    let mut items = vec![item(r.id(table.key()))];
    items.extend(props.iter().map(|(_, c)| item(r.col(c))));
    if let Some(a) = acl {
        items.extend(
            acl_cols(a)
                .into_iter()
                .map(|c| item(c.map_or(SqlExpr::Null, |c| r.col(c)))),
        );
    }
    items.extend(endpoints(table, &r).into_iter().map(item));
    let mut sel = select_of(items, from(txn, table.name()));
    // The requested keys in a TEMP table of the pinned source transaction, joined on the
    // canonical id expression.
    load_keys(txn, keys)?;
    sel.joins.push(Join {
        kind: JoinKind::Inner,
        right: JoinSource::Table(TableRef {
            name: KEYS_TABLE.into(),
            alias: "w".into(),
            at_version: None,
        }),
        on: SqlExpr::Bin(BinOp::Eq, bx(r.id(table.key())), bx(col("w", "key"))),
    });
    let result = run(txn, sel, vec![], &[]);
    let _ = txn.query(
        &format!("DROP TABLE IF EXISTS {KEYS_TABLE}"),
        &[],
        &mut |_| Ok(()),
    );
    let result = result?;
    let acl_at = 1 + props.len();
    let end_at = acl_at + if acl.is_some() { 5 } else { 0 };
    Ok(result
        .into_iter()
        .map(|row| {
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
            FullRow {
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
            }
        })
        .collect())
}
