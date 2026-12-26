//! Embedded, exclusive local-store execution. JSON output is {fields, rows};
//! scalars/lists/maps are ordinary JSON, nodes are {type:"node", id, label,
//! properties}, including virtual entity_id. The executor is eager; the loaded
//! query-memory setting enables conservative allocation guardrails, not an RSS cap. Ontology application precedes the query
//! in its own transaction. An output/I/O error can occur after a write committed.
use brainwire_core::{
    schema::{Catalog, GraphMapping},
    value::Value,
};
use brainwire_cypher::{ExecError, Out};
use brainwire_store::db::{Database, Resources, StoreConfig};
use serde_json::{json, Value as Json};
use std::{collections::BTreeMap, io::Write, path::Path};

pub fn run(
    database: &Path,
    query: &str,
    ontology: Option<&Path>,
    params: Option<&str>,
    params_file: Option<&Path>,
    config: Option<&Path>,
) -> Result<(), String> {
    if database
        .parent()
        .is_some_and(|parent| parent.join(".brainwire-cluster.json").exists())
    {
        return Err(
            "cluster stores cannot execute embedded local writes; use the quorum Bolt endpoint"
                .into(),
        );
    }
    if let Some(parent) = database.parent() {
        crate::standby::refuse_standby_directory(parent)?;
    }
    let params = match params_file {
        Some(path) => {
            let text = std::fs::read_to_string(path)
                .map_err(|e| format!("parameters: cannot read {}: {e}", path.display()))?;
            parse_params(&text)?
        }
        None => parse_params(params.unwrap_or("{}"))?,
    };
    let ontology: Option<GraphMapping> = ontology
        .map(|path| {
            let text = std::fs::read_to_string(path)
                .map_err(|e| format!("ontology: {}: {e}", path.display()))?;
            let mapping = serde_json::from_str(&text).map_err(|e| format!("ontology: {e}"))?;
            // New stores can validate the catalog before any filesystem mutation.
            // Existing additive mappings must validate against their stored catalog.
            if !database.join("CURRENT").is_file() {
                Catalog::apply(&mapping, None).map_err(|e| format!("ontology: {e}"))?;
            }
            Ok::<_, String>(mapping)
        })
        .transpose()?;
    let cwd = std::env::current_dir().map_err(|e| format!("config: {e}"))?;
    let implicit = crate::config::find_file(&cwd);
    let env = std::env::vars().collect();
    let loaded = crate::config::load(config.or(implicit.as_deref()), &env)
        .map_err(|e| format!("config: {e}"))?;
    brainwire_cypher::limit_query_text(
        usize::try_from(loaded.config.server.max_query_text.0).unwrap_or(usize::MAX),
    );
    let memory = loaded.config.memory;
    let resources = Resources::new(StoreConfig {
        cache_bytes: usize::try_from(memory.cache.0)
            .map_err(|_| "config: cache exceeds platform address size")?,
        memtable_bytes: usize::try_from(memory.memtables.0)
            .map_err(|_| "config: memtables exceed platform address size")?,
        id_block: 1024,
        conflict_history_keys: 1_000_000,
        fulltext_build_threads: 0,
    });
    let create_typed = ontology
        .as_ref()
        .is_some_and(GraphMapping::has_property_types)
        && !database.join("CURRENT").is_file();
    if create_typed {
        Database::create_typed(
            database,
            &resources,
            ontology.as_ref().expect("typed mapping"),
        )
        .map_err(|e| format!("storage: {e}"))?;
    }
    let db = Database::open(database, &resources).map_err(|e| format!("storage: cannot open {}: {e}. This command needs exclusive local access; close any process using this database before retrying.", database.display()))?;
    if let Some(mapping) = ontology.filter(|_| !create_typed) {
        db.apply_ontology(&mapping)
            .map_err(|e| format!("ontology: {e}"))?;
    }
    refuse_attached_names(database, &db, query)?;
    let output = brainwire_cypher::execute_with_limits(
        &db,
        query,
        &params,
        brainwire_cypher::ExecutionLimits {
            timeout: Some(std::time::Duration::from_millis(
                loaded.config.server.query_timeout_ms,
            )),
            memory_bytes: usize::try_from(memory.query.0)
                .map_err(|_| "config: query exceeds platform address size")?,
        },
    )
    .map_err(|e| format!("{}: {e}", category(&e)))?;
    let rows = output
        .rows
        .iter()
        .map(|row| row.iter().map(out_json).collect::<Result<Vec<_>, _>>())
        .collect::<Result<Vec<_>, _>>()?;
    let text = serde_json::to_string_pretty(&json!({"fields": output.fields, "rows": rows}))
        .map_err(|e| format!("output: {e}"))?;
    writeln!(std::io::stdout().lock(), "{text}").map_err(|e| format!("output: {e}"))
}
/// This command reads the stored graph only. On a graph with a hybrid attachment, a query
/// naming a label or type the stored catalog lacks would match nothing instead of reading the
/// attached graph: refuse it.
fn refuse_attached_names(database: &Path, db: &Database, query: &str) -> Result<(), String> {
    let (Some(data_dir), Some(name)) = (database.parent(), database.file_name()) else {
        return Ok(());
    };
    let file = brainwire_virtual::hybrid::definitions_dir(data_dir)
        .join(format!("{}.json", name.to_string_lossy()));
    if !file.is_file() {
        return Ok(());
    }
    // A syntax error is reported by the execution below.
    let Ok(parsed) = brainwire_cypher::parse(query) else {
        return Ok(());
    };
    let catalog = db.catalog().map_err(|e| format!("storage: {e}"))?;
    let (labels, types) = brainwire_cypher::exec::hybrid::names(&parsed);
    let missing: Vec<String> = labels
        .into_iter()
        .filter(|l| catalog.as_ref().and_then(|c| c.node_type(l)).is_none())
        .chain(
            types
                .into_iter()
                .filter(|t| catalog.as_ref().and_then(|c| c.edge_type(t)).is_none()),
        )
        .collect();
    if missing.is_empty() {
        return Ok(());
    }
    Err(format!(
        "unsupported: graph {} has a hybrid attachment and {} is not a stored name; this \
         command reads the stored graph only, so run the query through the server",
        name.to_string_lossy(),
        missing.join(", ")
    ))
}

fn category(e: &ExecError) -> &'static str {
    match e {
        ExecError::Syntax(_) => "syntax",
        ExecError::Unsupported(_) => "unsupported",
        ExecError::Forbidden(_) => "authorization",
        ExecError::Semantic(_) | ExecError::Statement { .. } => "semantic",
        ExecError::ParameterMissing(_) => "parameter",
        ExecError::ConstraintViolation(_) => "constraint",
        ExecError::MemoryLimit { .. }
        | ExecError::MemoryPoolExhausted { .. }
        | ExecError::ListTooLarge { .. }
        | ExecError::ProcessMemoryLimit { .. }
        | ExecError::Spill(_) => "resource",
        ExecError::TimedOut => "timeout",
        ExecError::Conflict => "conflict",
        ExecError::PreconditionFailed => "precondition-failed",
        ExecError::Graph(_) => "storage",
        ExecError::External { .. } => "external",
    }
}
fn parse_params(text: &str) -> Result<BTreeMap<String, Value>, String> {
    let json: Json = serde_json::from_str(text).map_err(|e| format!("parameters: {e}"))?;
    let Json::Object(map) = json else {
        return Err("parameters: expected a JSON object of named parameters".into());
    };
    map.into_iter()
        .map(|(k, v)| from_json(v).map(|v| (k, v)))
        .collect()
}
fn from_json(v: Json) -> Result<Value, String> {
    Ok(match v {
        Json::Null => Value::Null,
        Json::Bool(v) => Value::Bool(v),
        Json::String(v) => Value::Str(v),
        Json::Number(v) => {
            let text = v.to_string();
            if !text.contains(['.', 'e', 'E']) {
                Value::Int(
                    text.parse()
                        .map_err(|_| "parameters: integer outside signed i64 range")?,
                )
            } else {
                let n: f64 = text.parse().map_err(|_| "parameters: invalid float")?;
                if !n.is_finite() {
                    return Err("parameters: nonfinite float".into());
                }
                Value::Float(n)
            }
        }
        Json::Array(v) => Value::List(v.into_iter().map(from_json).collect::<Result<_, _>>()?),
        Json::Object(v) => Value::Map(
            v.into_iter()
                .map(|(k, v)| from_json(v).map(|v| (k, v)))
                .collect::<Result<_, _>>()?,
        ),
    })
}
fn value_json(v: &Value) -> Result<Json, String> {
    Ok(match v {
        Value::Null => Json::Null,
        Value::Bool(v) => json!(v),
        Value::Int(v) => json!(v),
        Value::Str(v) => json!(v),
        Value::Bytes(v) => json!(v),
        Value::Float(v) => Json::Number(
            serde_json::Number::from_f64(*v)
                .ok_or("output: nonfinite stored float cannot be represented as JSON")?,
        ),
        Value::List(v) => Json::Array(v.iter().map(value_json).collect::<Result<_, _>>()?),
        Value::Map(v) => Json::Object(
            v.iter()
                .map(|(k, v)| value_json(v).map(|v| (k.clone(), v)))
                .collect::<Result<_, _>>()?,
        ),
        Value::Temporal(t) => json!(t.to_string()),
    })
}
fn out_json(v: &Out) -> Result<Json, String> {
    match v {
        Out::Value(v) => value_json(v),
        Out::Node(n) => Ok(
            json!({"type": "node", "id": n.id.0, "label": n.label, "properties": value_json(&Value::Map(n.props.clone()))?}),
        ),
        Out::Relationship(r) => Ok(
            json!({"type": "relationship", "id": r.element_id, "relType": r.rel_type, "start": r.start.0, "end": r.end.0, "properties": value_json(&Value::Map(r.props.clone()))?}),
        ),
        Out::Path(p) => Ok(json!({
            "type": "path",
            "nodes": p.nodes.iter().map(|n| out_json(&Out::Node(n.clone()))).collect::<Result<Vec<_>, _>>()?,
            "relationships": p.rels.iter().map(|r| out_json(&Out::Relationship(r.clone()))).collect::<Result<Vec<_>, _>>()?,
        })),
        Out::List(items) => Ok(Json::Array(
            items.iter().map(out_json).collect::<Result<_, _>>()?,
        )),
        Out::Map(map) => Ok(Json::Object(
            map.iter()
                .map(|(k, v)| out_json(v).map(|v| (k.clone(), v)))
                .collect::<Result<_, _>>()?,
        )),
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn temporal_values_print_as_iso_text() {
        use brainwire_core::temporal::{parse, parse_duration, Kind};
        let day = Value::Temporal(parse(Kind::Date, "2026-01-10").unwrap());
        let long = Value::Temporal(parse_duration("P1DT2H").unwrap());
        assert_eq!(
            value_json(&Value::List(vec![day, long])).unwrap(),
            json!(["2026-01-10", "P1DT2H"])
        );
    }
    #[test]
    fn nonfinite_output_is_never_null() {
        for v in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert!(value_json(&Value::List(vec![Value::Float(v)]))
                .unwrap_err()
                .contains("nonfinite"));
        }
    }
}
