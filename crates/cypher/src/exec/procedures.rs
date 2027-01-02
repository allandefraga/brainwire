//! Read-only, transaction-local analytics and inspection procedures.
use super::*;
use brainwire_core::{fulltext::Analyzer, sparse::SparseMatrixError};
use brainwire_store::graph::{
    sparse_projection_with_visibility_and_control, weighted_projection, ProjectionError,
    ProjectionOptions,
};
mod algo;
pub(super) use algo::KeptNet;
mod context;
mod falkor;
mod fulltext;
mod knowledge;
mod schema;
mod vector;

/// Ceilings of one loaded projection. What really bounds a call is the query memory budget,
/// charged as the projection grows, and the deadline.
const MAX_NODES: usize = 10_000_000;
const MAX_RELATIONSHIPS: usize = 1_000_000_000;

impl From<SparseMatrixError> for ExecError {
    fn from(error: SparseMatrixError) -> Self {
        match error {
            SparseMatrixError::Interrupted => ExecError::TimedOut,
            error => semantic(error.to_string()),
        }
    }
}

fn semantic(message: impl Into<String>) -> ExecError {
    ExecError::Semantic(message.into())
}

pub(super) fn fields(name: &str) -> Result<&'static [&'static str], ExecError> {
    if let Some(found) = falkor::fields(name) {
        return Ok(found);
    }
    match name {
        "db.schema" => Ok(&["version", "nodes", "relationships", "indexesReady"]),
        "db.commitState" => Ok(&["sequence", "tracked", "scope"]),
        "db.counts" => Ok(&["kind", "name", "count", "exact"]),
        "db.checkpoint" => Ok(&["name", "path", "sequence", "tracked"]),
        "db.setNodeAcl" | "db.setNodeAcls" => Ok(&["updated"]),
        ASSERT_NODE_STATE => Ok(&["matched"]),
        "db.nodeAcls" => Ok(&[
            "label",
            "entityId",
            "allow",
            "deny",
            "connectorIds",
            "sourceTable",
            "sources",
        ]),
        // Byte-compatible with clients built before full-text: new columns and
        // full-text rows go to `db.showIndexes` only.
        "db.indexes" => Ok(&["label", "property", "state", "name", "entityType"]),
        "db.showIndexes" => Ok(crate::procnames::SHOW_INDEXES),
        "db.index.fulltext.listAvailableAnalyzers" => Ok(&["analyzer", "description", "stopwords"]),
        "db.labels" => Ok(&["label"]),
        "db.relationshipTypes" => Ok(&["relationshipType"]),
        "db.propertyKeys" => Ok(&["propertyKey"]),
        "dbms.components" => Ok(&["name", "versions", "edition"]),
        "db.storage" => Ok(&[
            "directoryBytes",
            "sstFiles",
            "sstBytes",
            "walBytes",
            "newestSstAt",
            "virtualGraphBytes",
            "volumeFreeBytes",
            "volumeTotalBytes",
            "families",
            "processRssBytes",
            "processLimitBytes",
            "estimatedNodeKeys",
            "estimatedEdgeKeys",
        ]),
        "db.memory" => Ok(&[
            "poolLimitBytes",
            "poolReservedBytes",
            "poolPeakBytes",
            "poolRejections",
            "processHeadroomBytes",
            "processLimitBytes",
            "processRssBytes",
            "queryWaits",
            "queryWaitMillis",
            "queryWaitsRefused",
            "queryLongestWaitMillis",
            "queriesWaiting",
            "blockCacheDataHits",
            "blockCacheDataMisses",
            "blockCacheUsageBytes",
            "blockCacheCapacityBytes",
        ]),
        "graph.project" => Ok(&[
            "nodeCount",
            "relationshipCount",
            "scannedRelationshipCount",
            "nonZeroCount",
            "csrBytes",
        ]),
        "graph.degree" => Ok(&["node", "outDegree", "inDegree"]),
        "graph.wcc" | "graph.scc" => Ok(&["node", "component", "size"]),
        "graph.reachable" | "graph.shortestPath" => Ok(&["node", "depth"]),
        "graph.distances" => Ok(&["node", "distance"]),
        "graph.pagerank" => Ok(&["node", "score", "iterations", "converged", "residual"]),
        "knowledge.rank" => Ok(&["node", "score", "contributions"]),
        fulltext::NAME => Ok(&["node", "score"]),
        "db.index.fulltext.createNodeIndex" => Err(ExecError::Unsupported(
            "db.index.fulltext.createNodeIndex is not supported; use CREATE FULLTEXT INDEX <name> FOR (n:Label) ON EACH [n.property]".into(),
        )),
        "db.index.fulltext.createRelationshipIndex" | "db.index.fulltext.queryRelationships" => Err(
            ExecError::Unsupported("full-text indexes on relationships are not supported".into()),
        ),
        "db.index.vector.createNodeIndex" => Err(ExecError::Unsupported(
            "db.index.vector.createNodeIndex is not supported; use CREATE VECTOR INDEX <name> FOR (n:Label) ON (n.property) OPTIONS {indexConfig: {`vector.dimensions`: 768, `vector.similarity_function`: 'cosine'}}".into(),
        )),
        "db.index.vector.queryRelationships" => Err(ExecError::Unsupported(
            "vector indexes on relationships are not supported".into(),
        )),
        _ => Err(ExecError::unknown_procedure(name)),
    }
}

/// `OPTIONS {indexConfig: {...}}` of `CREATE FULLTEXT INDEX`; null means defaults.
fn fulltext_analyzer(options: Option<&Value>) -> Result<Analyzer, ExecError> {
    let mut analyzer = Analyzer::StandardFolding;
    let options = match options {
        None | Some(Value::Null) => return Ok(analyzer),
        Some(Value::Map(options)) => options,
        Some(_) => return Err(semantic("full-text index OPTIONS must be a map")),
    };
    for (key, config) in options {
        // Neo4j drivers send `indexProvider: 'fulltext-1.0'`; there is one provider.
        if key == "indexProvider" {
            continue;
        }
        if key != "indexConfig" {
            return Err(semantic(format!(
                "unknown full-text index option {key}; supported: indexConfig, indexProvider"
            )));
        }
        let Value::Map(config) = config else {
            return Err(semantic("indexConfig must be a map"));
        };
        for (setting, value) in config {
            match (setting.as_str(), value) {
                ("fulltext.analyzer", Value::Str(name)) => {
                    analyzer = Analyzer::from_name(name).ok_or_else(|| {
                        semantic(format!(
                            "unknown full-text analyzer {name}; available: standard-folding, standard-no-stop-words, standard-emoji"
                        ))
                    })?;
                }
                ("fulltext.analyzer", _) => {
                    return Err(semantic("fulltext.analyzer must be a string"))
                }
                ("fulltext.eventually_consistent", Value::Bool(false)) => {}
                ("fulltext.eventually_consistent", Value::Bool(true)) => {
                    return Err(ExecError::Unsupported(
                        "fulltext.eventually_consistent is not supported; full-text indexes are consistent at commit".into(),
                    ))
                }
                ("fulltext.eventually_consistent", _) => {
                    return Err(semantic("fulltext.eventually_consistent must be a boolean"))
                }
                _ => {
                    return Err(semantic(format!(
                        "unknown full-text index setting {setting}; supported: fulltext.analyzer, fulltext.eventually_consistent"
                    )))
                }
            }
        }
    }
    Ok(analyzer)
}

struct Options {
    projection: ProjectionOptions,
    iterations: usize,
    damping: f64,
    tolerance: f64,
    source: Option<(String, String)>,
    max_depth: usize,
    target: Option<(String, String)>,
}

fn integer(
    map: &BTreeMap<String, Value>,
    key: &str,
    default: usize,
    max: usize,
) -> Result<usize, ExecError> {
    match map.get(key) {
        None => Ok(default),
        Some(Value::Int(v)) if *v > 0 && (*v as u64) <= max as u64 => Ok(*v as usize),
        _ => Err(semantic(format!(
            "{key} must be an integer between 1 and {max}"
        ))),
    }
}
fn number(map: &BTreeMap<String, Value>, key: &str, default: f64) -> Result<f64, ExecError> {
    match map.get(key) {
        None => Ok(default),
        Some(Value::Float(v)) if v.is_finite() => Ok(*v),
        Some(Value::Int(v)) => Ok(*v as f64),
        _ => Err(semantic(format!("{key} must be a finite number"))),
    }
}
fn text(map: &BTreeMap<String, Value>, key: &str) -> Result<Option<String>, ExecError> {
    match map.get(key) {
        None => Ok(None),
        Some(Value::Str(v)) if !v.is_empty() => Ok(Some(v.clone())),
        _ => Err(semantic(format!("{key} must be a non-empty string"))),
    }
}
/// The procedures that start from one node.
const FROM_SOURCE: [&str; 3] = ["graph.reachable", "graph.shortestPath", "graph.distances"];

fn options(name: &str, args: &[Expr], ctx: &Context<'_, '_>) -> Result<Options, ExecError> {
    if args.len() > 1 {
        return Err(semantic(
            "analytics takes zero arguments or one options map",
        ));
    }
    let map = match args.first() {
        None => BTreeMap::new(),
        Some(arg) => match eval::constant(arg, ctx)? {
            Value::Map(map) => map,
            _ => return Err(semantic("analytics options must be a map")),
        },
    };
    for key in map.keys() {
        let common = ["relationship", "maxNodes", "maxRelationships"];
        let weighted = ["graph.project", "graph.pagerank", "graph.distances"].contains(&name)
            && key == "weightProperty";
        let reachable = (FROM_SOURCE.contains(&name)
            && ["source", "sourceLabel"].contains(&key.as_str()))
            || (["graph.reachable", "graph.shortestPath"].contains(&name) && key == "maxDepth");
        let pagerank = name == "graph.pagerank"
            && ["maxIterations", "dampingFactor", "tolerance"].contains(&key.as_str());
        let target =
            name == "graph.shortestPath" && ["target", "targetLabel"].contains(&key.as_str());
        if !common.contains(&key.as_str()) && !weighted && !pagerank && !reachable && !target {
            return Err(semantic(format!("unknown option {key} for {name}")));
        }
    }
    let relationship_type = text(&map, "relationship")?
        .map(|label| {
            ctx.catalog
                .edge_type(&label)
                .map(|ty| ty.id)
                .ok_or_else(|| semantic(format!("unknown relationship type {label}")))
        })
        .transpose()?;
    let damping = number(&map, "dampingFactor", 0.85)?;
    if !(0.0..=1.0).contains(&damping) {
        return Err(semantic("dampingFactor must be between 0 and 1"));
    }
    let tolerance = number(&map, "tolerance", 1e-8)?;
    if tolerance < 0.0 {
        return Err(semantic("tolerance must be non-negative"));
    }
    let source = if FROM_SOURCE.contains(&name) {
        let id = text(&map, "source")?.ok_or_else(|| semantic("source is required"))?;
        let label =
            text(&map, "sourceLabel")?.ok_or_else(|| semantic("sourceLabel is required"))?;
        if ctx.catalog.node_type(&label).is_none() {
            return Err(semantic(format!("unknown source label {label}")));
        }
        Some((id, label))
    } else {
        None
    };
    let target = if name == "graph.shortestPath" {
        let id = text(&map, "target")?.ok_or_else(|| semantic("target is required"))?;
        let label =
            text(&map, "targetLabel")?.ok_or_else(|| semantic("targetLabel is required"))?;
        if ctx.catalog.node_type(&label).is_none() {
            return Err(semantic(format!("unknown target label {label}")));
        }
        Some((id, label))
    } else {
        None
    };
    Ok(Options {
        projection: ProjectionOptions {
            relationship_type,
            weight_property: text(&map, "weightProperty")?,
            max_nodes: integer(&map, "maxNodes", 100_000, MAX_NODES)?,
            max_relationships: integer(&map, "maxRelationships", 1_000_000, MAX_RELATIONSHIPS)?,
            max_bytes: ctx.budget.remaining(),
        },
        iterations: integer(&map, "maxIterations", 100, 1000)?,
        damping,
        tolerance,
        source,
        max_depth: integer(&map, "maxDepth", 10, 1000)?,
        target,
    })
}

/// The kind of index `SHOW FULLTEXT INDEXES` and the like ask for, which the parser passes as
/// the only argument.
fn index_kind(args: &[Expr]) -> Result<Option<&str>, ExecError> {
    match args {
        [] => Ok(None),
        [Expr::Literal(Value::Str(kind))] if ["RANGE", "FULLTEXT", "VECTOR"].contains(&&**kind) => {
            Ok(Some(kind))
        }
        _ => Err(semantic("db.showIndexes takes no arguments").at_compile_time()),
    }
}

/// Whether `arg` has a variable: it has its value, and its type, only for a row.
fn reads_row(arg: &Expr) -> bool {
    arg.any(&|e| matches!(e, Expr::Var(_)))
}

pub(super) fn validate(
    name: &str,
    args: &[Expr],
    yields: &[YieldItem],
    ctx: &Context<'_, '_>,
) -> Result<(), ExecError> {
    let available = fields(name)?;
    if ctx.visibility.is_some()
        && name == "graph.project"
        && yields
            .iter()
            .any(|item| item.field == "scannedRelationshipCount")
    {
        return Err(ExecError::Forbidden(
            "physical relationship scan counts are unavailable with read visibility",
        ));
    }
    if crate::procnames::is_falkor(name) {
        falkor::validate(name, args, ctx)?;
    } else if name == "db.setNodeAcl" {
        acl_options(args, ctx)?;
    } else if name == "db.setNodeAcls" {
        acl_batch(args, ctx)?;
    } else if name == "db.checkpoint" {
        checkpoint_destination(args, ctx)?;
    } else if name == "db.nodeAcls" {
        acl_refs(args, ctx)?;
    } else if name == ASSERT_NODE_STATE {
        if args.len() != 3 {
            return Err(semantic(
                "db.assertNodeState requires a label, entity ID and expected map",
            ));
        }
    } else if name == "db.showIndexes" {
        index_kind(args)?;
    } else if matches!(
        name,
        "db.indexes"
            | "db.index.fulltext.listAvailableAnalyzers"
            | "db.memory"
            | "db.storage"
            | "db.schema"
            | "db.commitState"
            | "db.counts"
            | "db.labels"
            | "db.relationshipTypes"
            | "db.propertyKeys"
            | "dbms.components"
    ) {
        if !args.is_empty() {
            return Err(semantic(format!("{name} takes no arguments")).at_compile_time());
        }
    } else if name == "knowledge.rank" {
        knowledge::options(args, ctx)?;
    } else if name == fulltext::NAME {
        // One that needs a row is checked when it runs.
        if !(2..=3).contains(&args.len()) || !args.iter().any(reads_row) {
            fulltext::prepare(args, ctx)?;
        }
    } else {
        options(name, args, ctx)?;
    }
    let mut aliases = BTreeSet::new();
    for item in yields {
        if !available.contains(&item.field.as_str()) {
            return Err(
                semantic(format!("unknown YIELD field {} for {name}", item.field))
                    .at_compile_time(),
            );
        }
        if !aliases.insert(&item.alias) {
            return Err(semantic(format!("duplicate YIELD alias {}", item.alias)).at_compile_time());
        }
    }
    Ok(())
}

pub(super) fn node_state_arguments(
    args: &[Expr],
    ctx: &Context<'_, '_>,
) -> Result<(String, String, BTreeMap<String, Value>), ExecError> {
    let [label, entity_id, expected] = args else {
        return Err(semantic(
            "db.assertNodeState requires a label, entity ID and expected map",
        ));
    };
    let Value::Str(label) = eval::constant(label, ctx)? else {
        return Err(semantic("db.assertNodeState label must be a string"));
    };
    let Value::Str(entity_id) = eval::constant(entity_id, ctx)? else {
        return Err(semantic("db.assertNodeState entity ID must be a string"));
    };
    let Value::Map(expected) = eval::constant(expected, ctx)? else {
        return Err(semantic("db.assertNodeState expected state must be a map"));
    };
    if label.is_empty() || label.len() > 128 || entity_id.is_empty() || entity_id.len() > 1024 {
        return Err(semantic(
            "db.assertNodeState requires a 1..128 byte label and a 1..1024 byte entity ID",
        ));
    }
    if expected.is_empty() || expected.len() > 16 || budget::map_bytes(&expected) > 16 * 1024 {
        return Err(semantic(
            "db.assertNodeState expected state requires 1..16 fields within 16 KiB",
        ));
    }
    for (name, value) in &expected {
        if name.is_empty() || name.len() > 128 || graph::acl_property(name) {
            return Err(semantic(
                "db.assertNodeState expected state requires ordinary property names",
            ));
        }
        if !matches!(
            value,
            Value::Null | Value::Bool(_) | Value::Int(_) | Value::Str(_) | Value::Temporal(_)
        ) {
            return Err(semantic(
                "db.assertNodeState expected fields must be null, booleans, integers, strings, dates, times or durations",
            ));
        }
    }
    Ok((label, entity_id, expected))
}

/// Only a plain name under the operator-configured root; never a caller path.
fn checkpoint_destination(
    args: &[Expr],
    ctx: &Context<'_, '_>,
) -> Result<(String, std::path::PathBuf), ExecError> {
    let root = ctx
        .checkpoint_dir
        .ok_or_else(|| semantic("db.checkpoint is disabled; configure server.checkpoint_dir"))?;
    if args.len() != 1 {
        return Err(semantic("db.checkpoint requires one checkpoint name"));
    }
    let Value::Str(name) = eval::constant(&args[0], ctx)? else {
        return Err(semantic("checkpoint name must be a string"));
    };
    let valid = (1..=128).contains(&name.len())
        && !name.starts_with('.')
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'));
    if !valid {
        return Err(semantic(
            "checkpoint name must be 1-128 ASCII letters, digits, '-', '_' or '.', not starting with '.'",
        ));
    }
    let path = root.join(&name);
    // The store also refuses existing paths; this reports it as a client error.
    if path.symlink_metadata().is_ok() {
        return Err(semantic(format!("checkpoint {name:?} already exists")));
    }
    Ok((name, path))
}

fn acl_options(
    args: &[Expr],
    ctx: &Context<'_, '_>,
) -> Result<(String, String, brainwire_core::acl::NodeAcl), ExecError> {
    if args.len() != 1 {
        return Err(semantic("db.setNodeAcl requires one options map"));
    }
    let Value::Map(map) = eval::constant(&args[0], ctx)? else {
        return Err(semantic("db.setNodeAcl options must be a map"));
    };
    acl_map(map, ctx)
}

/// Most entries one `db.setNodeAcls` call accepts; larger loads use several calls.
const MAX_ACL_BATCH: usize = 10_000;

fn acl_batch(
    args: &[Expr],
    ctx: &Context<'_, '_>,
) -> Result<Vec<(String, String, brainwire_core::acl::NodeAcl)>, ExecError> {
    if args.len() != 1 {
        return Err(semantic("db.setNodeAcls requires one list of options maps"));
    }
    let Value::List(entries) = eval::constant(&args[0], ctx)? else {
        return Err(semantic("db.setNodeAcls requires a list of options maps"));
    };
    if entries.len() > MAX_ACL_BATCH {
        return Err(semantic(format!(
            "db.setNodeAcls accepts at most {MAX_ACL_BATCH} entries"
        )));
    }
    entries
        .into_iter()
        .map(|entry| match entry {
            Value::Map(map) => acl_map(map, ctx),
            _ => Err(semantic("db.setNodeAcls entries must be maps")),
        })
        .collect()
}

fn acl_map(
    map: BTreeMap<String, Value>,
    ctx: &Context<'_, '_>,
) -> Result<(String, String, brainwire_core::acl::NodeAcl), ExecError> {
    if map.keys().any(|key| {
        ![
            "label",
            "entityId",
            "allow",
            "deny",
            "connectorIds",
            "sourceTable",
            "sources",
        ]
        .contains(&key.as_str())
    }) {
        return Err(semantic("unknown db.setNodeAcl option"));
    }
    let label = text(&map, "label")?.ok_or_else(|| semantic("label is required"))?;
    if ctx.catalog.node_type(&label).is_none() {
        return Err(semantic("unknown node label"));
    }
    let entity_id = text(&map, "entityId")?.ok_or_else(|| semantic("entityId is required"))?;
    if entity_id.len() > 1024 {
        return Err(semantic("entityId exceeds 1024 bytes"));
    }
    // Cover escaped JSON plus list/string metadata clones before validating/serializing it.
    ctx.budget
        .charge(budget::map_bytes(&map).saturating_mul(6))?;
    let list = |name: &str| -> Result<Vec<String>, ExecError> {
        match map.get(name) {
            None => Ok(Vec::new()),
            Some(Value::List(values)) => values
                .iter()
                .map(|value| match value {
                    Value::Str(value) => Ok(value.clone()),
                    _ => Err(semantic(format!("{name} requires a list of strings"))),
                })
                .collect(),
            _ => Err(semantic(format!("{name} requires a list of strings"))),
        }
    };
    let acl = brainwire_core::acl::NodeAcl {
        allow: list("allow")?,
        deny: list("deny")?,
        connector_ids: list("connectorIds")?,
        source_table: match map.get("sourceTable") {
            None | Some(Value::Null) => None,
            _ => text(&map, "sourceTable")?,
        },
        sources: list("sources")?,
    };
    acl.validate()
        .map_err(|error| semantic(error.to_string()))?;
    Ok((label, entity_id, acl))
}

/// `db.nodeAcls` input: a list of `{label, entityId}` maps, at most
/// [`MAX_ACL_BATCH`], each naming a declared label.
fn acl_refs(args: &[Expr], ctx: &Context<'_, '_>) -> Result<Vec<(String, String)>, ExecError> {
    if args.len() != 1 {
        return Err(semantic(
            "db.nodeAcls requires one list of {label, entityId} maps",
        ));
    }
    let Value::List(entries) = eval::constant(&args[0], ctx)? else {
        return Err(semantic(
            "db.nodeAcls requires a list of {label, entityId} maps",
        ));
    };
    if entries.len() > MAX_ACL_BATCH {
        return Err(semantic(format!(
            "db.nodeAcls accepts at most {MAX_ACL_BATCH} entries"
        )));
    }
    entries
        .into_iter()
        .map(|entry| {
            let Value::Map(map) = entry else {
                return Err(semantic("db.nodeAcls entries must be maps"));
            };
            if map.keys().any(|key| key != "label" && key != "entityId") {
                return Err(semantic("unknown db.nodeAcls option"));
            }
            let label = text(&map, "label")?.ok_or_else(|| semantic("label is required"))?;
            if ctx.catalog.node_type(&label).is_none() {
                return Err(semantic("unknown node label"));
            }
            let entity_id =
                text(&map, "entityId")?.ok_or_else(|| semantic("entityId is required"))?;
            Ok((label, entity_id))
        })
        .collect()
}

/// The private ACL of each named node that exists (an unstamped node answers with
/// empty lists). Trusted administrators only: a read-visibility transaction never
/// sees this namespace.
fn node_acls(
    args: &[Expr],
    ctx: &Context<'_, '_>,
    bind: &dyn Fn(Vec<Binding>) -> Result<Bindings, ExecError>,
) -> Result<Vec<Bindings>, ExecError> {
    if ctx.visibility.is_some() {
        return Err(ExecError::Forbidden(
            "node ACL metadata is unavailable with read visibility",
        ));
    }
    let strings = |values: &[String]| {
        value(Value::List(
            values.iter().map(|v| Value::Str(v.clone())).collect(),
        ))
    };
    let mut rows = Vec::new();
    for (label, entity_id) in acl_refs(args, ctx)? {
        ctx.budget.check_deadline()?;
        let ty = ctx.catalog.node_type(&label).expect("validated label");
        let Some(id) = brainwire_store::graph::find_by_entity_id(ctx.txn, &entity_id, Some(ty.id))?
            .first()
            .copied()
        else {
            continue;
        };
        let acl = brainwire_store::graph::get_node_acl(ctx.txn, id)?.unwrap_or_default();
        rows.push(bind(vec![
            value(Value::Str(label)),
            value(Value::Str(entity_id)),
            strings(&acl.allow),
            strings(&acl.deny),
            strings(&acl.connector_ids),
            value(acl.source_table.map_or(Value::Null, Value::Str)),
            strings(&acl.sources),
        ])?);
    }
    Ok(rows)
}

type AclStamp = (NodeId, brainwire_core::acl::NodeAcl);

/// Resolve every entry before any stamp, so a missing node or invalid entry
/// fails the whole call.
pub(super) fn prepare_node_acls(
    args: &[Expr],
    yields: &[YieldItem],
    ctx: &Context<'_, '_>,
) -> Result<(Vec<AclStamp>, Vec<Bindings>), ExecError> {
    let mut stamps = Vec::new();
    for (label, entity_id, acl) in acl_batch(args, ctx)? {
        let ty = ctx.catalog.node_type(&label).expect("validated label");
        let id = brainwire_store::graph::find_by_entity_id(ctx.txn, &entity_id, Some(ty.id))?
            .first()
            .copied()
            .ok_or_else(|| semantic(format!("node not found: {label} {entity_id:?}")))?;
        stamps.push((id, acl));
    }
    let row: Bindings = yields.iter().map(|_| int(stamps.len())).collect();
    ctx.budget.row(&row)?;
    Ok((stamps, vec![row]))
}

pub(super) fn prepare_node_acl(
    args: &[Expr],
    yields: &[YieldItem],
    ctx: &Context<'_, '_>,
) -> Result<(NodeId, brainwire_core::acl::NodeAcl, Vec<Bindings>), ExecError> {
    let (label, entity_id, acl) = acl_options(args, ctx)?;
    let ty = ctx.catalog.node_type(&label).expect("validated label");
    let id = brainwire_store::graph::find_by_entity_id(ctx.txn, &entity_id, Some(ty.id))?
        .first()
        .copied()
        .ok_or_else(|| semantic("node not found"))?;
    let row: Bindings = yields.iter().map(|_| Binding::Bool(true)).collect();
    ctx.budget.row(&row)?;
    Ok((id, acl, vec![row]))
}

fn projection_error(error: ProjectionError) -> ExecError {
    match error {
        ProjectionError::Store(error) => error.into(),
        ProjectionError::Graph(error) => error.into(),
        ProjectionError::Interrupted => ExecError::TimedOut,
        ProjectionError::MemoryLimit { limit, attempted } => {
            ExecError::MemoryLimit { limit, attempted }
        }
        ProjectionError::MissingNode => {
            StoreError::Corrupt("projection found an edge with a missing endpoint".into()).into()
        }
        error => semantic(error.to_string()),
    }
}
fn value(value: Value) -> Binding {
    Binding::from(value)
}
fn int(value: usize) -> Binding {
    Binding::Int(value as i64)
}

/// `run`, with the arguments of a FalkorDB-style call evaluated against the current row.
pub(super) fn run_in_row(
    name: &str,
    args: &[Expr],
    yields: &[YieldItem],
    ctx: &Context<'_, '_>,
    row: &[Binding],
) -> Result<Vec<Bindings>, ExecError> {
    if crate::procnames::is_falkor(name) {
        falkor::run(name, args, yields, ctx, row)
    } else if name == fulltext::NAME {
        let values = args.iter().map(|arg| {
            let value = super::eval::eval(arg, row, ctx)?.into_value()?;
            Ok(Expr::Literal(value))
        });
        run(
            name,
            &values.collect::<Result<Vec<_>, ExecError>>()?,
            yields,
            ctx,
        )
    } else {
        run(name, args, yields, ctx)
    }
}

pub(super) fn run(
    name: &str,
    args: &[Expr],
    yields: &[YieldItem],
    ctx: &Context<'_, '_>,
) -> Result<Vec<Bindings>, ExecError> {
    let available = fields(name)?;
    let bind = |values: Vec<Binding>| -> Result<Bindings, ExecError> {
        let row: Bindings = yields
            .iter()
            .map(|item| {
                let index = available
                    .iter()
                    .position(|field| *field == item.field)
                    .expect("validated field");
                values[index].clone()
            })
            .collect();
        ctx.budget.row(&row)?;
        Ok(row)
    };
    if name == "db.schema" {
        return Ok(vec![bind(schema::values(ctx, yields.len())?)?]);
    }
    if name == "dbms.components" {
        let row = |name: &str, versions: &[&str]| {
            let versions = versions.iter().map(|v| Value::Str((*v).into())).collect();
            bind(vec![
                value(Value::Str(name.into())),
                value(Value::List(versions)),
                value(Value::Str("community".into())),
            ])
        };
        let mut rows = vec![row("Brainwire", &[env!("CARGO_PKG_VERSION")])?];
        // What a client may send in a read visibility beyond the first fields. A purely
        // virtual graph refuses them.
        if ctx.catalog.virtual_source.is_none() {
            rows.push(row(
                "Read visibility",
                &brainwire_core::acl::POLICY_FEATURES,
            )?);
        }
        return Ok(rows);
    }
    if matches!(
        name,
        "db.labels" | "db.relationshipTypes" | "db.propertyKeys"
    ) {
        let mut names = BTreeSet::new();
        let visible = visible_schema(ctx, name != "db.labels")?;
        match name {
            "db.labels" => {
                // A label whose every table the reader's table scope blocks is not listed.
                let scope = ctx.visibility.filter(|p| p.tables_engaged());
                for ty in &ctx.catalog.node_types {
                    if visible.as_ref().is_some_and(|v| !v.nodes.contains(&ty.id)) {
                        continue;
                    }
                    let hidden = match scope {
                        Some(policy) => ctx
                            .txn
                            .label_hidden(ty.id, |tables| policy.reads_tables(tables))?,
                        None => false,
                    };
                    if !hidden {
                        names.insert(ty.label.clone());
                    }
                }
                if let Some(run) = ctx.hybrid {
                    names.extend(run.readable_names(true));
                }
            }
            "db.relationshipTypes" => {
                for ty in &ctx.catalog.edge_types {
                    if visible
                        .as_ref()
                        .is_some_and(|v| !v.edges.iter().any(|&(id, _, _)| id == ty.id))
                    {
                        continue;
                    }
                    names.insert(ty.name.clone());
                }
                if let Some(run) = ctx.hybrid {
                    names.extend(run.readable_names(false));
                }
            }
            _ => {
                names.insert("entity_id".to_string());
                for ty in &ctx.catalog.node_types {
                    if visible.as_ref().is_some_and(|v| !v.nodes.contains(&ty.id)) {
                        continue;
                    }
                    names.extend(ty.columns.iter().map(|column| column.name.clone()));
                }
                for ty in &ctx.catalog.edge_types {
                    if visible
                        .as_ref()
                        .is_some_and(|v| !v.edges.iter().any(|&(id, _, _)| id == ty.id))
                    {
                        continue;
                    }
                    names.extend(ty.columns.iter().map(|column| column.name.clone()));
                }
                names.retain(|name| !graph::acl_property(name));
            }
        }
        return names
            .into_iter()
            .map(|n| bind(vec![value(Value::Str(n))]))
            .collect();
    }
    if name == "db.nodeAcls" {
        return node_acls(args, ctx, &bind);
    }
    if name == "db.checkpoint" {
        let (name, path) = checkpoint_destination(args, ctx)?;
        let sequence = ctx.txn.database().checkpoint_with_sequence(&path)?;
        return Ok(vec![bind(vec![
            value(Value::Str(name)),
            value(Value::Str(path.display().to_string())),
            value(Value::Str(sequence.unwrap_or(0).to_string())),
            value(Value::Bool(sequence.is_some())),
        ])?]);
    }
    if name == "db.commitState" {
        let sequence = ctx.txn.snapshot_commit_sequence();
        return Ok(vec![bind(vec![
            value(Value::Str(sequence.unwrap_or(0).to_string())),
            value(Value::Bool(sequence.is_some())),
            value(Value::Str("store_snapshot".into())),
        ])?]);
    }
    if name == "db.counts" {
        return counts(ctx)?
            .into_iter()
            .map(|row| bind(row.into_iter().map(value).collect()))
            .collect();
    }
    if name == "db.storage" {
        return Ok(vec![bind(storage(ctx)?)?]);
    }
    if name == "db.memory" {
        let cache = ctx.txn.database().block_cache_stats();
        let mut values = match ctx.budget.pool_usage() {
            Some(usage) => [
                Some(usage.limit_bytes),
                Some(usage.reserved_bytes),
                Some(usage.peak_bytes),
                Some(usage.rejections),
                usage.process_headroom_bytes,
                usage.process_limit_bytes,
                usage.process_rss_bytes,
                Some(usage.waits),
                Some(usize::try_from(usage.wait_millis).unwrap_or(usize::MAX)),
                Some(usage.waits_refused),
                Some(usize::try_from(usage.longest_wait_millis).unwrap_or(usize::MAX)),
                Some(usage.waiting),
            ]
            .into_iter()
            .map(|n| match n {
                None => Ok(value(Value::Null)),
                Some(n) => i64::try_from(n)
                    .map(|n| value(Value::Int(n)))
                    .map_err(|_| semantic("memory counter exceeds Cypher integer capacity")),
            })
            .collect::<Result<Vec<_>, _>>()?,
            None => vec![value(Value::Null); 12],
        };
        for n in [
            cache.data_hits,
            cache.data_misses,
            cache.usage_bytes as u64,
            cache.capacity_bytes as u64,
        ] {
            values.push(value(Value::Int(i64::try_from(n).unwrap_or(i64::MAX))));
        }
        return Ok(vec![bind(values)?]);
    }
    if name == "db.index.fulltext.listAvailableAnalyzers" {
        return Analyzer::ALL
            .iter()
            .map(|a| {
                bind(vec![
                    value(Value::Str(a.name().into())),
                    value(Value::Str(a.description().into())),
                    value(Value::List(vec![])),
                ])
            })
            .collect();
    }
    if matches!(name, "db.indexes" | "db.showIndexes") {
        /// One inventory row; `percent` and `counters` are `None` where they are null.
        struct Index<'a> {
            label: &'a str,
            property: &'a str,
            state: &'a str,
            name: &'a str,
            entity: &'a str,
            kind: &'a str,
            percent: Option<f64>,
            options: BTreeMap<String, Value>,
            fulltext: Option<(
                &'a brainwire_core::schema::FulltextIndex,
                Option<(u64, u64)>,
            )>,
        }
        let only = index_kind(args)?;
        // An index names its label and property: one of a label the reader may not know of is
        // left out, as `db.labels` leaves out the label.
        let edges = ctx.catalog.edge_types.iter();
        let visible = visible_schema(ctx, edges.clone().any(|ty| !ty.property_indexes.is_empty()))?;
        let knows = |ty| visible.as_ref().is_none_or(|v| v.nodes.contains(&ty));
        let bind_index = |i: Index| {
            if name == "db.showIndexes" {
                let (properties, options, documents, truncated) = match i.fulltext {
                    Some((ft, counters)) => (
                        ft.fields.iter().map(|f| Value::Str(f.clone())).collect(),
                        Value::Map(BTreeMap::from([
                            ("analyzer".into(), Value::Str(ft.analyzer.name().into())),
                            ("k1".into(), Value::Float(brainwire_core::fulltext::K1)),
                            ("b".into(), Value::Float(brainwire_core::fulltext::B)),
                        ])),
                        counters.map(|c| c.0),
                        counters.map(|c| c.1),
                    ),
                    None => (
                        vec![Value::Str(i.property.into())],
                        Value::Map(i.options),
                        None,
                        None,
                    ),
                };
                let count = |n: Option<u64>| match n.map(i64::try_from) {
                    Some(Ok(n)) => Ok(Value::Int(n)),
                    Some(Err(_)) => Err(semantic("index counter exceeds Cypher integer capacity")),
                    None => Ok(Value::Null),
                };
                bind(vec![
                    value(Value::Str(i.name.into())),
                    value(Value::Str(i.state.into())),
                    value(Value::Str(i.entity.to_ascii_uppercase())),
                    value(Value::List(vec![Value::Str(i.label.into())])),
                    value(Value::List(properties)),
                    value(Value::Str(i.kind.into())),
                    value(i.percent.map_or(Value::Null, Value::Float)),
                    value(options),
                    value(count(documents)?),
                    value(count(truncated)?),
                ])
            } else {
                bind(vec![
                    value(Value::Str(i.label.into())),
                    value(Value::Str(i.property.into())),
                    value(Value::Str(i.state.into())),
                    value(Value::Str(i.name.into())),
                    value(Value::Str(i.entity.into())),
                ])
            }
        };
        let ready = brainwire_store::graph::scalar_indexes_ready(ctx.txn)?;
        let state = |ty: &brainwire_core::schema::NodeType, field: &str| {
            if !ty.index_online(field) {
                "populating"
            } else if ready {
                "scalar_equality_ready"
            } else {
                "declared_only"
            }
        };
        // How far a build is counts hidden nodes too: a reader gets null.
        let restricted = ctx.visibility.is_some_and(|v| !v.sees_everything());
        let progress = |p: u8| (p == 100 || !restricted).then(|| f64::from(p));
        let percent = |state: &str| (state != "populating").then_some(100.0);
        let mut rows = Vec::new();
        let mut add = |i: Index| {
            if only.is_none_or(|kind| kind == i.kind) {
                rows.push(bind_index(i)?);
            }
            Ok::<_, ExecError>(())
        };
        for ty in ctx.catalog.node_types.iter().filter(|ty| knows(ty.id)) {
            for field in &ty.indexed {
                let st = state(ty, field);
                add(Index {
                    label: &ty.label,
                    property: field,
                    state: st,
                    name: &ty.index_name(field),
                    entity: "node",
                    kind: "RANGE",
                    percent: percent(st),
                    options: BTreeMap::new(),
                    fulltext: None,
                })?;
            }
        }
        for ty in edges.filter(|ty| {
            visible
                .as_ref()
                .is_none_or(|v| v.edges.iter().any(|&(id, _, _)| id == ty.id))
        }) {
            for index in &ty.property_indexes {
                let st = match index.state {
                    brainwire_core::schema::RelationshipIndexState::Populating => "populating",
                    brainwire_core::schema::RelationshipIndexState::Ready => "scalar_range_ready",
                    brainwire_core::schema::RelationshipIndexState::Failed => {
                        "failed_value_too_large"
                    }
                };
                add(Index {
                    label: &ty.name,
                    property: &index.property,
                    state: st,
                    name: &index.name,
                    entity: "relationship",
                    kind: "RANGE",
                    percent: percent(st).filter(|_| st != "failed_value_too_large"),
                    options: BTreeMap::new(),
                    fulltext: None,
                })?;
            }
        }
        // `db.indexes` keeps main's rows: a client built before full-text
        // rejects a state or column it does not know.
        let typed = ctx
            .catalog
            .node_types
            .iter()
            .filter(|ty| name == "db.showIndexes" && knows(ty.id));
        for ty in typed {
            for index in &ty.vector {
                let percent = brainwire_store::vector::population_percent(ctx.txn, ty.id, index)?;
                add(Index {
                    label: &ty.label,
                    property: &index.property,
                    state: if index.populating {
                        "populating"
                    } else {
                        "vector_ready"
                    },
                    name: &index.name,
                    entity: "node",
                    kind: "VECTOR",
                    percent: progress(percent),
                    options: vector::shown_options(index),
                    fulltext: None,
                })?;
            }
            for ft in &ty.fulltext {
                let st = match ft.state {
                    brainwire_core::schema::FulltextState::Populating => "populating",
                    brainwire_core::schema::FulltextState::Ready => "fulltext_ready",
                };
                // Corpus statistics span hidden documents, so a reader gets null.
                let counters = ctx.visibility.is_none().then(|| {
                    let stats = ctx.txn.fulltext_stats(ft.id);
                    (stats.documents, stats.truncated)
                });
                let percent = brainwire_store::fulltext::population_percent(ctx.txn, ty, ft)?;
                add(Index {
                    label: &ty.label,
                    property: "",
                    state: st,
                    name: &ft.name,
                    entity: "node",
                    kind: "FULLTEXT",
                    percent: progress(percent),
                    options: BTreeMap::new(),
                    fulltext: Some((ft, counters)),
                })?;
            }
        }
        return Ok(rows);
    }
    if name == "knowledge.rank" {
        return knowledge::run(args, ctx, bind);
    }
    if name == fulltext::NAME {
        return fulltext::run(args, ctx, bind);
    }
    let opts = options(name, args, ctx)?;
    if name == "graph.distances" {
        let (nodes, rows) = projected(ctx, |control| {
            weighted_projection(ctx.txn, &opts.projection, ctx.visibility, control)
        })?;
        let source = projected_node(ctx, &nodes, opts.source.as_ref(), "source")?;
        let far = rows.distances(source, &mut |bytes| ctx.budget.charge(bytes))?;
        return nodes
            .iter()
            .zip(far)
            .filter(|(_, distance)| distance.is_finite())
            .map(|(node, distance)| bind(vec![Binding::Node(*node), value(Value::Float(distance))]))
            .collect();
    }
    let projection = projected(ctx, |control| {
        sparse_projection_with_visibility_and_control(
            ctx.txn,
            &opts.projection,
            ctx.visibility,
            control,
        )
    })?;
    match name {
        "graph.project" => Ok(vec![bind(vec![
            int(projection.nodes.len()),
            int(projection.relationship_count),
            int(projection.scanned_relationship_count),
            int(projection.matrix.non_zero_count()),
            int(projection.matrix.allocated_bytes()),
        ])?]),
        "graph.degree" => projection
            .nodes
            .iter()
            .enumerate()
            .map(|(index, node)| {
                bind(vec![
                    Binding::Node(*node),
                    value(Value::Int(projection.out_degrees[index] as i64)),
                    value(Value::Int(projection.in_degrees[index] as i64)),
                ])
            })
            .collect(),
        "graph.wcc" | "graph.scc" => {
            // Both factors count what is in memory already. Only the strong ones turn it round.
            let turned = match name {
                "graph.scc" => projection.matrix.non_zero_count() * 4,
                _ => 0,
            };
            // Covers component/DFS/transpose buffers before core allocation, excluding CSR.
            ctx.budget.charge(projection.nodes.len() * 128 + turned)?;
            let interrupted = || ctx.budget.check_deadline().is_err();
            let result = if name == "graph.wcc" {
                projection.matrix.weak_components_with_check(interrupted)
            } else {
                projection.matrix.strong_components_with_check(interrupted)
            }?;
            result
                .components
                .iter()
                .enumerate()
                .map(|(index, representative)| {
                    bind(vec![
                        Binding::Node(projection.nodes[index]),
                        Binding::Node(projection.nodes[*representative]),
                        int(result.sizes[*representative]),
                    ])
                })
                .collect()
        }
        "graph.reachable" | "graph.shortestPath" => {
            let source = projected_node(ctx, &projection.nodes, opts.source.as_ref(), "source")?;
            if opts.target.is_some() {
                let target =
                    projected_node(ctx, &projection.nodes, opts.target.as_ref(), "target")?;
                let path = projection
                    .matrix
                    .shortest_path(source, target, opts.max_depth)
                    .map_err(|e| semantic(e.to_string()))?;
                return path
                    .unwrap_or_default()
                    .into_iter()
                    .enumerate()
                    .map(|(depth, index)| {
                        bind(vec![Binding::Node(projection.nodes[index]), int(depth)])
                    })
                    .collect();
            }
            let depths = projection
                .matrix
                .breadth_first(source, opts.max_depth)
                .map_err(|e| semantic(e.to_string()))?;
            projection
                .nodes
                .iter()
                .zip(depths)
                .filter_map(|(node, depth)| {
                    depth.map(|depth| bind(vec![Binding::Node(*node), int(depth)]))
                })
                .collect()
        }
        "graph.pagerank" => {
            let result = projection.matrix.pagerank_with_check(
                opts.iterations,
                opts.damping,
                opts.tolerance,
                || ctx.budget.check_deadline().is_err(),
            )?;
            let mut scores: Vec<_> = projection.nodes.into_iter().zip(result.scores).collect();
            scores.sort_by(|(a, sa), (b, sb)| sb.total_cmp(sa).then(a.cmp(b)));
            scores
                .into_iter()
                .map(|(node, score)| {
                    bind(vec![
                        Binding::Node(node),
                        value(Value::Float(score)),
                        int(result.iterations),
                        value(Value::Bool(result.converged)),
                        value(Value::Float(result.residual)),
                    ])
                })
                .collect()
        }
        _ => unreachable!("validated procedure"),
    }
}

/// Runs a projection of the store, whose growth is charged to the query.
fn projected<T>(
    ctx: &Context<'_, '_>,
    project: impl FnOnce(
        &mut dyn FnMut(usize) -> Result<(), ProjectionError>,
    ) -> Result<T, ProjectionError>,
) -> Result<T, ExecError> {
    // Preserve the exact execution/pool error across the store callback boundary.
    let mut budget_error = None;
    let result = project(&mut |bytes| {
        ctx.budget.charge(bytes).map_err(|error| {
            budget_error = Some(error);
            ProjectionError::Interrupted
        })
    });
    match budget_error {
        Some(error) => Err(error),
        None => result.map_err(projection_error),
    }
}

/// Where the node an option names is among `nodes`. One the reader may not see is not found.
fn projected_node(
    ctx: &Context<'_, '_>,
    nodes: &[brainwire_core::ids::NodeId],
    named: Option<&(String, String)>,
    what: &str,
) -> Result<usize, ExecError> {
    let (entity_id, label) = named.expect("validated node");
    let ty = ctx.catalog.node_type(label).expect("validated label");
    brainwire_store::graph::find_by_entity_id(ctx.txn, entity_id, Some(ty.id))?
        .first()
        .and_then(|id| nodes.binary_search(id).ok())
        .ok_or_else(|| semantic(format!("{what} node not found")))
}

/// Catalog changes made while the server runs (see `brainwire_store::catalog`).
pub(super) fn admin(txn: &mut Txn<'_>, name: &str, args: &[Value]) -> Result<(), ExecError> {
    use brainwire_store::catalog::{self, IndexTarget};
    let text = |index: usize| match args.get(index) {
        Some(Value::Str(text)) => Ok(text.as_str()),
        _ => Err(semantic(format!(
            "{name} argument {} must be a string",
            index + 1
        ))),
    };
    let flag = |index: usize| match args.get(index) {
        None => Ok(false),
        Some(Value::Bool(flag)) => Ok(*flag),
        _ => Err(semantic(format!(
            "{name} argument {} must be a boolean",
            index + 1
        ))),
    };
    let arity = |range: std::ops::RangeInclusive<usize>| {
        if range.contains(&args.len()) {
            Ok(())
        } else {
            Err(semantic(format!("{name} takes {range:?} arguments")).at_compile_time())
        }
    };
    match name {
        "db.createIndex" => {
            arity(2..=5)?;
            let index_name = match args.get(2) {
                None | Some(Value::Null) => None,
                Some(_) => Some(text(2)?),
            };
            if flag(4)? {
                catalog::create_relationship_index(txn, text(0)?, text(1)?, index_name, flag(3)?)?
            } else {
                catalog::create_index(txn, text(0)?, text(1)?, index_name, flag(3)?)?
            }
        }
        "db.createFulltextIndex" => {
            arity(5..=5)?;
            let Some(Value::List(values)) = args.get(2) else {
                return Err(semantic(format!(
                    "{name} argument 3 must be a list of strings"
                )));
            };
            let fields = values
                .iter()
                .map(|value| match value {
                    Value::Str(field) => Ok(field.clone()),
                    _ => Err(semantic(format!(
                        "{name} argument 3 must be a list of strings"
                    ))),
                })
                .collect::<Result<Vec<_>, _>>()?;
            let analyzer = fulltext_analyzer(args.get(3))?;
            brainwire_store::fulltext::create_fulltext_index(
                txn,
                text(1)?,
                text(0)?,
                &fields,
                analyzer,
                flag(4)?,
            )?
        }
        "db.createVectorIndex" => {
            arity(5..=5)?;
            let index = vector::declaration(text(0)?, text(2)?, args.get(3))?;
            brainwire_store::vector::create_vector_index(txn, text(1)?, index, flag(4)?)?
        }
        "db.dropIndex" => {
            arity(1..=3)?;
            match args.get(1) {
                Some(Value::Str(property)) if flag(2)? => catalog::drop_index(
                    txn,
                    IndexTarget::Vector {
                        label: text(0)?,
                        property,
                    },
                    false,
                )?,
                Some(Value::Str(property)) => catalog::drop_index(
                    txn,
                    IndexTarget::Property {
                        label: text(0)?,
                        property,
                    },
                    false,
                )?,
                _ => catalog::drop_index(txn, IndexTarget::Name(text(0)?), flag(1)?)?,
            }
        }
        "db.createLabel" => {
            arity(1..=1)?;
            catalog::create_label(txn, text(0)?)?
        }
        "db.createRelationshipType" => {
            arity(3..=4)?;
            let keys = match args.get(3) {
                None => None,
                Some(Value::List(values)) => Some(
                    values
                        .iter()
                        .map(|value| match value {
                            Value::Str(key) if key.len() <= 128 => Ok(key.clone()),
                            Value::Str(_) => {
                                Err(semantic("merge key field names must not exceed 128 bytes"))
                            }
                            _ => Err(semantic("merge key fields must be a list of strings")),
                        })
                        .collect::<Result<Vec<_>, _>>()?,
                ),
                _ => return Err(semantic("merge key fields must be a list of strings")),
            };
            catalog::create_relationship_type_with_keys(txn, text(0)?, text(1)?, text(2)?, keys)?
        }
        "db.dropProperty" => {
            arity(2..=2)?;
            catalog::drop_property(txn, text(0)?, text(1)?)?
        }
        _ => return Err(ExecError::Unsupported(format!("procedure {name}"))),
    }
    Ok(())
}

/// `db.counts()`: nodes per label and relationships per type, from the counts the store
/// keeps on commit, never by scanning. While the store holds no exact counts (written by an
/// older release, or right after a bulk load, until the background recount ends), `count` is
/// null and `exact` false. Row visibility is not applied, so a restricted reader is refused.
#[derive(Default)]
struct VisibleSchema {
    nodes: BTreeSet<brainwire_core::ids::TypeId>,
    edges: BTreeSet<(
        brainwire_core::ids::EdgeTypeId,
        brainwire_core::ids::TypeId,
        brainwire_core::ids::TypeId,
    )>,
}

/// How a scan that looks for one example ends early.
enum Search {
    Found,
    Failed(ExecError),
}

impl<E: Into<ExecError>> From<E> for Search {
    fn from(error: E) -> Self {
        Search::Failed(error.into())
    }
}

fn searched(result: Result<(), Search>) -> Result<(), ExecError> {
    match result {
        Ok(()) | Err(Search::Found) => Ok(()),
        Err(Search::Failed(error)) => Err(error),
    }
}

/// Apply table-scope discovery filters without hiding catalog entries by row ACL. One visible
/// example settles a label or a signature, so a scan goes on only for what has none yet.
/// Without `relationships` only the labels are looked for.
// ponytail: a relationship type whose every row is hidden is read whole. Keep the table sets of
// each type beside its count, as `label_hidden` has them, if that takes too long somewhere.
fn visible_schema(
    ctx: &Context<'_, '_>,
    relationships: bool,
) -> Result<Option<VisibleSchema>, ExecError> {
    use brainwire_store::{graph as store, txn::Cf};
    let Some(policy) = ctx.visibility.filter(|v| v.tables_engaged()) else {
        return Ok(None);
    };
    if ctx.catalog.virtual_source.is_some() {
        return Ok(None);
    }
    let table_visibility = std::sync::Arc::new(brainwire_core::acl::ReadVisibility {
        allow_all: true,
        table_scope: policy.table_scope.clone(),
        denied_tables: policy.denied_tables.clone(),
        ..Default::default()
    });
    let node_visible = |id| {
        let _scope = ctx.budget.scope();
        store::existing_node_visible_with_control::<ExecError>(
            ctx.txn,
            ctx.catalog,
            id,
            &table_visibility,
            |bytes| ctx.budget.charge(bytes),
        )
    };
    let mut visible = VisibleSchema::default();
    for ty in &ctx.catalog.node_types {
        if ctx
            .txn
            .label_hidden(ty.id, |tables| table_visibility.reads_tables(tables))?
        {
            continue;
        }
        searched(store::visit_nodes_of_type(ctx.txn, ty.id, |id| {
            ctx.budget.tick()?;
            if node_visible(id)? {
                visible.nodes.insert(ty.id);
                return Err(Search::Found);
            }
            Ok(())
        }))?;
    }
    for ty in ctx.catalog.node_types.iter().filter(|_| relationships) {
        let mut wanted: BTreeSet<_> = ctx
            .catalog
            .edge_types
            .iter()
            .flat_map(|edge| {
                edge.signatures
                    .iter()
                    .map(|&(from, to)| (edge.id, from, to))
            })
            .filter(|(_, from, to)| {
                *from == ty.id && visible.nodes.contains(from) && visible.nodes.contains(to)
            })
            .collect();
        if wanted.is_empty() {
            continue;
        }
        let types: Vec<_> = wanted.iter().map(|&(edge, _, _)| edge).collect();
        searched(store::visit_edges_of_label(
            ctx.txn,
            Cf::Out,
            ty.id,
            &types,
            |source, edge, row| {
                ctx.budget.tick()?;
                let signature = (edge.edge_type, ty.id, edge.other.type_id());
                if !wanted.contains(&signature) {
                    return Ok(());
                }
                // The row is at hand: judge it before looking up either end.
                let readable = {
                    let _scope = ctx.budget.scope();
                    store::edge_bytes_readable(ctx.catalog, edge.edge_type, row, policy, |bytes| {
                        ctx.budget.charge(bytes)
                    })?
                };
                if readable && node_visible(source)? && node_visible(edge.other)? {
                    visible.edges.insert(signature);
                    wanted.remove(&signature);
                    if wanted.is_empty() {
                        return Err(Search::Found);
                    }
                }
                Ok(())
            },
        ))?;
    }
    Ok(Some(visible))
}

fn counts(ctx: &Context<'_, '_>) -> Result<Vec<Vec<Value>>, ExecError> {
    if ctx.visibility.is_some_and(|v| !v.sees_everything()) {
        return Err(ExecError::Forbidden(
            "db.counts requires a reader that sees every node",
        ));
    }
    let counts = ctx.txn.counts()?;
    let int = |n: u64| Value::Int(i64::try_from(n).unwrap_or(i64::MAX));
    let mut rows = Vec::new();
    for ty in &ctx.catalog.node_types {
        let n = counts
            .as_ref()
            .map(|c| c.nodes.get(&ty.id).copied().unwrap_or(0));
        rows.push(("node", ty.label.clone(), n));
    }
    for ty in &ctx.catalog.edge_types {
        let n = counts
            .as_ref()
            .map(|c| c.edges.get(&ty.id).copied().unwrap_or(0));
        rows.push(("relationship", ty.name.clone(), n));
    }
    ctx.budget.charge(rows.len() * 256)?;
    Ok(rows
        .into_iter()
        .map(|(kind, name, n)| {
            vec![
                Value::Str(kind.into()),
                Value::Str(name),
                n.map_or(Value::Null, int),
                Value::Bool(n.is_some()),
            ]
        })
        .collect())
}

/// `db.storage()`: the graph's disk footprint and RocksDB state, read from engine properties
/// and the directory, never from graph records.
fn storage(ctx: &Context<'_, '_>) -> Result<Vec<Binding>, ExecError> {
    let db = ctx.txn.database();
    let r = db.storage_report()?;
    let int = |n: u64| Value::Int(i64::try_from(n).unwrap_or(i64::MAX));
    let opt = |n: Option<u64>| n.map_or(Value::Null, int);
    // A server keeps virtual graph definitions, caches and spill files beside its graphs.
    let virtual_bytes = db
        .directory()
        .parent()
        .map(|data| brainwire_store::db::directory_bytes(&data.join(".vgraphs")));
    let families = r
        .families
        .iter()
        .map(|f| {
            let levels = f
                .levels
                .iter()
                .map(|(level, files, bytes)| {
                    Value::Map(BTreeMap::from([
                        ("level".to_string(), int(u64::from(*level))),
                        ("files".to_string(), int(*files)),
                        ("bytes".to_string(), int(*bytes)),
                    ]))
                })
                .collect();
            Value::Map(BTreeMap::from([
                ("name".to_string(), Value::Str(f.name.clone())),
                ("memtableBytes".to_string(), opt(f.memtable_bytes)),
                ("immutableMemtables".to_string(), opt(f.immutable_memtables)),
                (
                    "pendingCompactionBytes".to_string(),
                    opt(f.pending_compaction_bytes),
                ),
                ("liveDataBytes".to_string(), opt(f.live_data_bytes)),
                ("estimatedKeys".to_string(), opt(f.estimated_keys)),
                ("levels".to_string(), Value::List(levels)),
            ]))
        })
        .collect::<Vec<_>>();
    ctx.budget.charge(4096 + families.len() * 2048)?;
    let estimated = |family: &str| {
        r.families
            .iter()
            .find(|f| f.name == family)
            .and_then(|f| f.estimated_keys)
    };
    // The process figures of `db.memory`, so one call answers disk and RAM.
    let usage = ctx.budget.pool_usage();
    let process = |n: Option<usize>| n.map_or(Value::Null, |n| int(n as u64));
    Ok([
        int(r.directory_bytes),
        int(r.sst_files),
        int(r.sst_bytes),
        int(r.wal_bytes),
        opt(r.newest_sst_unix_ms),
        opt(virtual_bytes),
        opt(r.volume_free_bytes),
        opt(r.volume_total_bytes),
        Value::List(families),
        process(usage.as_ref().and_then(|u| u.process_rss_bytes)),
        process(usage.as_ref().and_then(|u| u.process_limit_bytes)),
        opt(estimated("node")),
        opt(estimated("out")),
    ]
    .into_iter()
    .map(value)
    .collect())
}
