//! `dbms.vgraph.*` and `db.hybrid.*`: online administration of virtual graphs and attachments
//! (docs/hybrid-graphs.md, Online administration), and `dbms.housekeeping.*`
//! (docs/guides/housekeeping.md). The server runs them, not the Cypher engine:
//! only one `CALL`, optionally with `YIELD`, is accepted, by instance admins (or an
//! unprotected development server). A change takes effect at once, whatever the transaction
//! does next; running transactions keep the graphs they began with.
use super::{error, forbidden};
use brainwire_bolt::auth::AccessContext;
use brainwire_bolt::packstream::PackValue;
use brainwire_bolt::session::{EngineError, QueryResult};
use brainwire_core::value::Value;
use brainwire_cypher::ast::{Clause, Expr};
use std::borrow::Cow;
use std::collections::BTreeMap;

use crate::databases::Databases;

#[cfg(not(feature = "virtual-duckdb-engine"))]
const PROCEDURES: [(&str, &[&str]); 0] = [];

#[cfg(feature = "virtual-duckdb-engine")]
const PROCEDURES: [(&str, &[&str]); 8] = [
    ("dbms.vgraph.create", &["name", "status", "detail"]),
    ("dbms.vgraph.drop", &["name"]),
    (
        "dbms.vgraph.list",
        &["name", "kind", "status", "credentials", "mapping_digest"],
    ),
    ("dbms.vgraph.show", &["name", "mapping"]),
    ("dbms.vgraph.setCredentials", &["name", "status", "detail"]),
    ("db.hybrid.attach", &["graph", "attached"]),
    ("db.hybrid.detach", &["graph", "attached"]),
    ("db.hybrid.status", &["graph", "vgraph", "status", "detail"]),
];

fn failed(message: impl Into<String>) -> EngineError {
    error("Neo.ClientError.Procedure.ProcedureCallFailed", message)
}

fn argument(message: impl Into<String>) -> EngineError {
    error("Neo.ClientError.Statement.ArgumentError", message)
}

/// A literal, a parameter, or a map or list of them.
/// Borrowed when it is one of the first two: a parameter can be a batch of rows.
fn value<'a>(
    e: &'a Expr,
    params: &'a BTreeMap<String, Value>,
) -> Result<Cow<'a, Value>, EngineError> {
    match e {
        Expr::Literal(v) => Ok(Cow::Borrowed(v)),
        Expr::Param(p) => params.get(p).map(Cow::Borrowed).ok_or_else(|| {
            error(
                "Neo.ClientError.Statement.ParameterMissing",
                format!("parameter ${p} is missing"),
            )
        }),
        Expr::Map(items) => items
            .iter()
            .map(|(k, e)| Ok((k.clone(), value(e, params)?.into_owned())))
            .collect::<Result<_, _>>()
            .map(|m| Cow::Owned(Value::Map(m))),
        Expr::List(items) => items
            .iter()
            .map(|e| value(e, params).map(Cow::into_owned))
            .collect::<Result<_, _>>()
            .map(|l| Cow::Owned(Value::List(l))),
        _ => Err(argument(
            "administrative procedures take literals and parameters only",
        )),
    }
}

#[cfg(feature = "virtual-duckdb-engine")]
fn text(v: &Value, what: &str) -> Result<String, EngineError> {
    match v {
        Value::Str(s) => Ok(s.clone()),
        _ => Err(argument(format!("{what} must be a string"))),
    }
}

#[cfg(feature = "virtual-duckdb-engine")]
fn strings(v: &Value, what: &str) -> Result<BTreeMap<String, String>, EngineError> {
    let Value::Map(m) = v else {
        return Err(argument(format!("{what} must be a map")));
    };
    m.iter()
        .map(|(k, v)| match v {
            Value::Str(s) => Ok((k.clone(), s.clone())),
            // The value is never quoted: it may be a secret.
            _ => Err(argument(format!("{what}.{k} must be a string"))),
        })
        .collect()
}

#[cfg(feature = "virtual-duckdb-engine")]
fn s(v: impl Into<String>) -> PackValue {
    PackValue::String(v.into())
}

#[cfg(feature = "virtual-duckdb-engine")]
fn nullable(v: Option<String>) -> PackValue {
    v.map_or(PackValue::Null, PackValue::String)
}

#[cfg(feature = "virtual-duckdb-engine")]
fn names(v: Vec<String>) -> PackValue {
    PackValue::List(v.into_iter().map(PackValue::String).collect())
}

pub(super) fn is_admin(access: &AccessContext) -> bool {
    match access {
        AccessContext::Unrestricted => true,
        AccessContext::Authenticated(p) => p.instance_admin,
        AccessContext::Unauthenticated => false,
    }
}

/// Whether `query` may call one of these procedures. Only gates the parse; the syntax tree
/// decides.
pub(super) fn may_call(query: &str) -> bool {
    [
        "dbms.vgraph.",
        "db.hybrid.",
        "dbms.housekeeping.",
        "db.bulk.",
    ]
    .iter()
    .any(|prefix| query.contains(prefix))
}

/// Does `parsed` call `db.bulk.publish`? Publishing takes the database exclusively, so the
/// engine ends the caller's transaction (which keeps the database open) before running it.
pub(super) fn ends_transaction(parsed: &brainwire_cypher::ast::Query) -> bool {
    parsed
        .clauses
        .iter()
        .any(|c| matches!(c, Clause::Call { name, .. } if name == "db.bulk.publish"))
}

/// The procedure of these that `parsed` calls, and its columns.
fn called(
    parsed: &brainwire_cypher::ast::Query,
) -> Option<(&'static str, &'static [&'static str])> {
    let mut clauses = parsed
        .clauses
        .iter()
        .chain(parsed.unions.iter().flat_map(|(_, part)| part));
    clauses.find_map(|c| match c {
        Clause::Call { name, .. } => PROCEDURES
            .iter()
            .chain(crate::housekeeping::PROCEDURES.iter())
            .chain(crate::bulk_session::PROCEDURES.iter())
            .find(|(p, _)| p == name)
            .copied(),
        _ => None,
    })
}

fn observes(procedure: &str) -> bool {
    [".list", ".show", ".status"]
        .iter()
        .any(|read| procedure.ends_with(read))
}

/// Does `parsed` call one of these procedures that changes something, at once and whatever
/// becomes of its transaction?
pub(super) fn changes(parsed: &brainwire_cypher::ast::Query) -> bool {
    called(parsed).is_some_and(|(name, _)| !observes(name))
}

/// `None` when `parsed` calls none of these procedures; otherwise its result. `graph` is the
/// session's database (`db.hybrid.*` act on it).
pub(super) fn call(
    parsed: &brainwire_cypher::ast::Query,
    params: &BTreeMap<String, Value>,
    access: &AccessContext,
    // The transaction reads under visibility: it acts for a caller, never as an admin.
    restricted: bool,
    // The principal holds a write grant on `graph` and the transaction is not read-only.
    write: bool,
    databases: &Databases,
    graph: &str,
) -> Option<Result<QueryResult, EngineError>> {
    let (name, columns) = called(parsed)?;
    if restricted {
        return Some(Err(forbidden()));
    }
    Some(run(
        parsed, name, columns, params, access, write, databases, graph,
    ))
}

#[allow(clippy::too_many_arguments)]
fn run(
    parsed: &brainwire_cypher::ast::Query,
    name: &str,
    columns: &[&str],
    params: &BTreeMap<String, Value>,
    access: &AccessContext,
    write: bool,
    databases: &Databases,
    graph: &str,
) -> Result<QueryResult, EngineError> {
    // An instance admin with a read grant is an observer: it lists and reads status only.
    if !is_admin(access) || !(write || observes(name)) {
        return Err(forbidden());
    }
    let [Clause::Call {
        args,
        yields,
        where_: None,
        ..
    }] = parsed.clauses.as_slice()
    else {
        return Err(error(
            "Neo.ClientError.Statement.NotSupported",
            format!("{name} must be one CALL, optionally with YIELD; no RETURN, WHERE or UNION"),
        ));
    };
    if !parsed.unions.is_empty() {
        return Err(error(
            "Neo.ClientError.Statement.NotSupported",
            format!("{name} cannot be part of a UNION"),
        ));
    }
    let args: Vec<Cow<Value>> = args
        .iter()
        .map(|a| value(a, params))
        .collect::<Result<_, _>>()?;
    #[cfg(feature = "virtual-duckdb-engine")]
    let arity = |range: std::ops::RangeInclusive<usize>| {
        if range.contains(&args.len()) {
            Ok(())
        } else {
            Err(argument(format!(
                "{name} takes {} argument(s), got {}",
                if range.start() == range.end() {
                    range.start().to_string()
                } else {
                    format!("{} to {}", range.start(), range.end())
                },
                args.len()
            )))
        }
    };
    let rows: Vec<Vec<PackValue>> = match name {
        name if name.starts_with("dbms.housekeeping.") => {
            crate::housekeeping::procedure(name, &args, databases, graph).map_err(failed)?
        }
        name if name.starts_with("db.bulk.") => {
            use crate::bulk_session::Refusal;
            crate::bulk_session::procedure(name, &args, databases, graph).map_err(|r| match r {
                Refusal::Failed(m) => failed(m),
                Refusal::Argument(m) => argument(m),
                Refusal::Transient(m) => {
                    error("Neo.TransientError.Database.DatabaseUnavailable", m)
                }
            })?
        }
        #[cfg(feature = "virtual-duckdb-engine")]
        "dbms.vgraph.create" => {
            arity(2..=3)?;
            let vgraph = text(&args[0], "name")?;
            let mapping = text(&args[1], "mapping (a JSON string)")?;
            let mut replace = false;
            match args.get(2).map(|v| &**v) {
                None | Some(Value::Null) => {}
                Some(Value::Map(options)) => {
                    for (k, v) in options {
                        match (k.as_str(), v) {
                            ("replace", Value::Bool(b)) => replace = *b,
                            _ => {
                                return Err(argument(format!(
                                    "unknown option {k:?}; the options are {{replace: boolean}}"
                                )))
                            }
                        }
                    }
                }
                Some(_) => return Err(argument("options must be a map")),
            }
            let (status, detail) = databases
                .vgraph_create(&vgraph, &mapping, replace)
                .map_err(failed)?;
            vec![vec![s(vgraph), s(status), nullable(detail)]]
        }
        #[cfg(feature = "virtual-duckdb-engine")]
        "dbms.vgraph.drop" => {
            arity(1..=1)?;
            let vgraph = text(&args[0], "name")?;
            databases.vgraph_drop(&vgraph).map_err(failed)?;
            vec![vec![s(vgraph)]]
        }
        #[cfg(feature = "virtual-duckdb-engine")]
        "dbms.vgraph.list" => {
            arity(0..=0)?;
            databases
                .vgraph_list()
                .map_err(failed)?
                .into_iter()
                .map(|r| {
                    vec![
                        s(r.name),
                        s(r.kind),
                        s(r.status),
                        s(r.credentials),
                        s(r.mapping_digest),
                    ]
                })
                .collect()
        }
        #[cfg(feature = "virtual-duckdb-engine")]
        "dbms.vgraph.show" => {
            arity(1..=1)?;
            let vgraph = text(&args[0], "name")?;
            let mapping = databases.vgraph_show(&vgraph).map_err(failed)?;
            vec![vec![s(vgraph), s(mapping)]]
        }
        #[cfg(feature = "virtual-duckdb-engine")]
        "dbms.vgraph.setCredentials" => {
            arity(2..=2)?;
            let vgraph = text(&args[0], "name")?;
            let credentials = strings(&args[1], "credentials")?;
            let (status, detail) = databases
                .vgraph_set_credentials(&vgraph, &credentials)
                .map_err(failed)?;
            vec![vec![s(vgraph), s(status), nullable(detail)]]
        }
        #[cfg(feature = "virtual-duckdb-engine")]
        "db.hybrid.attach" => {
            arity(1..=1)?;
            let definition = text(&args[0], "definition (a JSON string)")?;
            let attached = databases
                .hybrid_attach(graph, &definition)
                .map_err(failed)?;
            vec![vec![s(graph), names(attached)]]
        }
        #[cfg(feature = "virtual-duckdb-engine")]
        "db.hybrid.detach" => {
            arity(1..=1)?;
            let vgraph = text(&args[0], "vgraphName")?;
            let attached = databases.hybrid_detach(graph, &vgraph).map_err(failed)?;
            vec![vec![s(graph), names(attached)]]
        }
        #[cfg(not(feature = "virtual-duckdb-engine"))]
        _ => return Err(failed(format!("{name} needs virtual graph support"))),
        #[cfg(feature = "virtual-duckdb-engine")]
        _ => {
            arity(0..=0)?;
            databases
                .hybrid_status(graph)
                .into_iter()
                .map(|r| vec![s(graph), s(r.vgraph), s(r.status), nullable(r.detail)])
                .collect()
        }
    };
    // YIELD picks and renames columns; without it every column is returned.
    let picks: Vec<(usize, String)> = if yields.is_empty() {
        columns
            .iter()
            .enumerate()
            .map(|(i, c)| (i, c.to_string()))
            .collect()
    } else {
        yields
            .iter()
            .map(|y| {
                columns
                    .iter()
                    .position(|c| *c == y.field)
                    .map(|i| (i, y.alias.clone()))
                    .ok_or_else(|| {
                        error(
                            "Neo.ClientError.Statement.SyntaxError",
                            format!("{name} yields {}; not {:?}", columns.join(", "), y.field),
                        )
                    })
            })
            .collect::<Result<_, _>>()?
    };
    Ok(QueryResult {
        fields: picks.iter().map(|(_, f)| f.clone()).collect(),
        rows: rows
            .into_iter()
            .map(|row| picks.iter().map(|(i, _)| row[*i].clone()).collect())
            .collect(),
        memory: None,
        summary: vec![],
    })
}
