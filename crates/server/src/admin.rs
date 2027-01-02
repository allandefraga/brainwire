//! Local database administration. These commands need exclusive RocksDB access.

use std::collections::BTreeMap;
use std::path::Path;

use brainwire_core::schema::{Catalog, Column, GraphMapping};
use brainwire_tui::{
    GraphSummary, OntologyEdge, OntologyNode, OntologySummary, StorageFileSummary,
};

use crate::config;
use crate::databases::Databases;

fn load_config(explicit_config: Option<&Path>) -> Result<config::Config, String> {
    load_with_sources(explicit_config).map(|loaded| loaded.config)
}

fn load_with_sources(explicit_config: Option<&Path>) -> Result<config::Loaded, String> {
    let cwd = std::env::current_dir().map_err(|e| format!("config: {e}"))?;
    let implicit = config::find_file(&cwd);
    let env: BTreeMap<String, String> = std::env::vars().collect();
    config::load(explicit_config.or(implicit.as_deref()), &env).map_err(|e| format!("config: {e}"))
}

fn open_registry(explicit_config: Option<&Path>) -> Result<Databases, String> {
    Databases::open_all(&load_config(explicit_config)?)
}

fn read_ontology(path: &Path) -> Result<GraphMapping, String> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| format!("cannot read ontology {}: {e}", path.display()))?;
    let mapping: GraphMapping =
        serde_json::from_str(&text).map_err(|e| format!("invalid ontology: {e}"))?;
    Catalog::apply(&mapping, None).map_err(|e| format!("invalid ontology: {e}"))?;
    Ok(mapping)
}

pub fn list(config: Option<&Path>) -> Result<(), String> {
    let registry = open_registry(config)?;
    for name in registry.names() {
        println!("{name}");
    }
    let damaged: Vec<_> = registry.damaged().iter().cloned().collect();
    if damaged.is_empty() {
        Ok(())
    } else {
        Err(format!("damaged, not listed: {}", damaged.join(", ")))
    }
}

fn file_kind(name: &str) -> &'static str {
    match name {
        "CURRENT" => "pointer",
        "LOCK" => "lock",
        "LOG" => "diagnostic",
        _ if name.starts_with("MANIFEST-") => "manifest",
        _ if name.starts_with("OPTIONS-") => "options",
        _ if name.starts_with("LOG.old.") => "diagnostic",
        _ if name.ends_with(".sst") => "sst",
        _ if name.ends_with(".log") => "wal",
        _ => "other",
    }
}

/// Metadata-only, non-atomic inventory; never follows symlinks or reads file contents.
fn inventory(
    db: &brainwire_store::db::Database,
    limit: usize,
) -> Result<(Vec<StorageFileSummary>, bool), String> {
    let live: BTreeMap<_, _> = db
        .live_sst_files()
        .map_err(|e| e.to_string())?
        .into_iter()
        .map(|f| {
            (
                Path::new(&f.name)
                    .file_name()
                    .unwrap_or_default()
                    .to_string_lossy()
                    .into_owned(),
                f,
            )
        })
        .collect();
    let mut files = BTreeMap::new();
    let mut total = 0usize;
    for entry in
        std::fs::read_dir(db.directory()).map_err(|e| format!("cannot list database files: {e}"))?
    {
        let entry = entry.map_err(|e| e.to_string())?;
        let name = entry.file_name().to_string_lossy().into_owned();
        let metadata = match std::fs::symlink_metadata(entry.path()) {
            Ok(m) => m,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(format!("cannot inspect file metadata: {e}")),
        };
        if metadata.is_dir() {
            continue;
        }
        total += 1;
        if files.len() == limit && files.last_key_value().is_some_and(|(last, _)| &name > last) {
            continue;
        }
        let symlink = metadata.file_type().is_symlink();
        let table = if symlink { None } else { live.get(&name) };
        files.insert(
            name.clone(),
            StorageFileSummary {
                name: name.clone(),
                kind: if symlink { "symlink" } else { file_kind(&name) }.into(),
                size_bytes: metadata.len(),
                column_family: table.map(|f| f.column_family_name.clone()),
                level: table.map(|f| f.level),
                entries: table.map(|f| f.num_entries),
                deletions: table.map(|f| f.num_deletions),
                state: if symlink {
                    "not_followed"
                } else if table.is_some() {
                    "live_sst_metadata"
                } else {
                    "filesystem_metadata"
                }
                .into(),
            },
        );
        if files.len() > limit {
            files.pop_last();
        }
    }
    Ok((files.into_values().collect(), total > limit))
}
fn file_json(file: &StorageFileSummary) -> serde_json::Value {
    serde_json::json!({"name": file.name, "kind": file.kind, "size_bytes": file.size_bytes,
        "column_family": file.column_family, "level": file.level, "entries": file.entries,
        "deletions": file.deletions, "state": file.state})
}
pub fn files(name: &str, json: bool, limit: usize, config: Option<&Path>) -> Result<(), String> {
    if !(1..=10_000).contains(&limit) {
        return Err("file limit must be between 1 and 10000".into());
    }
    let registry = open_registry(config)?;
    let db = registry
        .get(name)
        .ok_or_else(|| format!("database {name:?} not found"))?;
    let (files, truncated) = inventory(&db, limit)?;
    if json {
        println!(
            "{}",
            serde_json::json!({"database": name, "scope":"offline_metadata_nonatomic", "files": files.iter().map(file_json).collect::<Vec<_>>(), "truncated": truncated})
        );
    } else {
        for file in files {
            println!(
                "{} kind={} bytes={} cf={} level={}",
                safe_text(&file.name),
                file.kind,
                file.size_bytes,
                file.column_family.as_deref().unwrap_or("?"),
                file.level.map_or_else(|| "?".into(), |v| v.to_string())
            );
        }
        if truncated {
            println!("Inventory truncated; increase --limit to inspect more metadata.");
        }
    }
    Ok(())
}
fn safe_text(text: &str) -> String {
    text.chars()
        .flat_map(|c| {
            if c.is_control() {
                c.escape_default().collect::<Vec<_>>()
            } else {
                vec![c]
            }
        })
        .collect()
}

/// A virtual graph has no local store for the offline overview to open; say where to look instead.
pub fn refuse_virtual_overview(config: Option<&Path>, name: &str) -> Result<(), String> {
    if brainwire_virtual::catalog::exists(&load_config(config)?.server.data_dir, name) {
        return Err(format!(
            "{name:?} is a virtual graph, which has no local store to inspect; \
             open it on a running server with `brainwire shell --connect <IP:PORT> --graph {name}`"
        ));
    }
    Ok(())
}

pub fn graph_summaries(
    config: Option<&Path>,
    estimated: bool,
) -> Result<Vec<GraphSummary>, String> {
    let config = load_config(config)?;
    let registry = Databases::open_all(&config)?;
    let mut graphs = Vec::new();
    for name in registry.names() {
        let db = registry
            .get(&name)
            .ok_or_else(|| format!("database {name:?} disappeared from registry"))?;
        let metrics = db
            .storage_metrics()
            .map_err(|e| format!("cannot inspect graph {name}: {e}"))?;
        let (nodes, edges) = if estimated {
            let count = |family: &str| {
                metrics
                    .get(family)
                    .and_then(|properties| properties.get("estimated_keys"))
                    .copied()
                    .flatten()
                    .ok_or_else(|| format!("RocksDB did not provide {family} key estimate"))
            };
            (count("node")?, count("out")?)
        } else {
            let counts = db
                .stats()
                .map_err(|e| format!("cannot count graph {name}: {e}"))?;
            (counts.nodes, counts.edges)
        };
        let catalog = db
            .catalog()
            .map_err(|e| format!("cannot read ontology of {name}: {e}"))?;
        let (files, files_truncated) = inventory(&db, 256)?;
        graphs.push(GraphSummary {
            ontology: catalog
                .as_ref()
                .map(ontology_summary)
                .transpose()?
                .unwrap_or_default(),
            name,
            nodes,
            edges,
            estimated,
            commit_sequence: db.commit_sequence(),
            ontology_version: catalog.as_ref().map(|c| c.version),
            node_types: catalog.as_ref().map_or(0, |c| c.node_types.len()),
            edge_types: catalog.as_ref().map_or(0, |c| c.edge_types.len()),
            node_labels: catalog.as_ref().map_or_else(Vec::new, |c| {
                c.node_types.iter().map(|ty| ty.label.clone()).collect()
            }),
            edge_labels: catalog.as_ref().map_or_else(Vec::new, |c| {
                c.edge_types.iter().map(|ty| ty.name.clone()).collect()
            }),
            index_declarations: catalog
                .as_ref()
                .map_or(0, |c| c.node_types.iter().map(|ty| ty.indexed.len()).sum()),
            timeline_streams: catalog.as_ref().map_or(0, |c| c.streams.len()),
            indexes_ready: db.scalar_indexes_ready().map_err(|e| e.to_string())?,
            indexed_fields: catalog.as_ref().map_or_else(Vec::new, |c| {
                c.node_types
                    .iter()
                    .flat_map(|ty| ty.indexed.iter().map(|f| format!("{}.{}", ty.label, f)))
                    .collect()
            }),
            storage: metrics
                .into_iter()
                .map(|(cf, props)| {
                    (
                        cf.to_string(),
                        props.into_iter().map(|(k, v)| (k.to_string(), v)).collect(),
                    )
                })
                .collect(),
            cache_budget: config.memory.cache.0,
            memtable_budget: config.memory.memtables.0,
            query_budget: config.memory.query.0,
            query_timeout_ms: config.server.query_timeout_ms,
            cache_accounted: 0,
            memtables_allocated: 0,
            directory: db.directory().display().to_string(),
            files,
            files_truncated,
        });
    }
    let (cache, memtables) = registry.memory_usage();
    for graph in &mut graphs {
        graph.cache_accounted = cache as u64;
        graph.memtables_allocated = memtables as u64;
    }
    Ok(graphs)
}

fn property_types(columns: &[Column]) -> impl Iterator<Item = (&str, &'static str)> {
    columns.iter().filter_map(|column| {
        column
            .property_type
            .map(|kind| (column.name.as_str(), kind.name()))
    })
}

fn display_property_types(columns: &[Column]) -> BTreeMap<String, String> {
    property_types(columns)
        .map(|(name, kind)| (name.to_owned(), kind.to_owned()))
        .collect()
}

fn ontology_summary(catalog: &Catalog) -> Result<OntologySummary, String> {
    let nodes = catalog
        .node_types
        .iter()
        .map(|ty| OntologyNode {
            label: ty.label.clone(),
            properties: std::iter::once("entity_id".to_string())
                .chain(
                    ty.columns
                        .iter()
                        .map(|c| c.name.clone())
                        .filter(|name| name != "entity_id"),
                )
                .collect(),
            indexed_fields: ty.indexed.clone(),
            property_types: display_property_types(&ty.columns),
            virtual_source: None,
            empty: None,
        })
        .collect();
    let mut edges = Vec::new();
    for ty in &catalog.edge_types {
        for (from, to) in &ty.signatures {
            let label = |id| {
                catalog
                    .node_types
                    .iter()
                    .find(|n| n.id == id)
                    .map(|n| n.label.clone())
                    .ok_or_else(|| {
                        format!(
                            "ontology relation {} references an unknown node type",
                            ty.name
                        )
                    })
            };
            edges.push(OntologyEdge {
                name: ty.name.clone(),
                source: label(*from)?,
                target: label(*to)?,
                properties: ty.columns.iter().map(|c| c.name.clone()).collect(),
                property_types: display_property_types(&ty.columns),
                virtual_source: None,
            });
        }
    }
    Ok(OntologySummary { nodes, edges })
}

pub fn overview(json: bool, estimated: bool, config: Option<&Path>) -> Result<(), String> {
    let graphs = graph_summaries(config, estimated)?;
    if json {
        let graphs: Vec<_> = graphs
            .iter()
            .map(|g| {
                serde_json::json!({
                    "name": g.name,
                    "nodes": g.nodes,
                    "edges": g.edges,
                    "count_kind": if g.estimated { "rocksdb_estimate" } else { "exact" },
                    "commit_state": {"sequence": g.commit_sequence.unwrap_or(0).to_string(), "tracked": g.commit_sequence.is_some(), "scope": "store_latest"},
                    "ontology_version": g.ontology_version,
                    "node_types": g.node_types,
                    "edge_types": g.edge_types,
                    "node_labels": g.node_labels,
                    "edge_labels": g.edge_labels,
                    "index_declarations": g.index_declarations,
                    "timeline_streams": g.timeline_streams,
                    "secondary_index_scope": "node",
                    "secondary_index_status": if g.index_declarations == 0 { "none" } else if g.indexes_ready { "scalar_equality_ready" } else { "declared_only" },
                    "indexed_fields": g.indexed_fields,
                    "storage": g.storage,
                    "files": g.files.iter().map(file_json).collect::<Vec<_>>(),
                    "files_truncated": g.files_truncated,
                    "file_inventory_scope": "offline_metadata_nonatomic",
                    "memory_scope": "shared_offline_inspection_process",
                    "cache_budget_bytes": g.cache_budget,
                    "memtable_budget_bytes": g.memtable_budget,
                    "query_budget_bytes": g.query_budget,
                    "query_timeout_ms": g.query_timeout_ms,
                    "query_timeout_scope": "cooperative_per_run",
                    "query_budget_enforced": false,
                    "query_allocation_guard_enforced": true,
                    "query_allocation_guard_scope": "conservative_per_run",
                    "server_query_pool_enforced": true,
                    "server_query_pool_limit_bytes": g.query_budget,
                    "server_query_pool_usage": null,
                    "server_query_pool_usage_scope": "not_observed_offline",
                    "cache_accounted_bytes": g.cache_accounted,
                    "memtables_allocated_bytes": g.memtables_allocated,
                })
            })
            .collect();
        println!("{}", serde_json::json!({ "graphs": graphs }));
    } else {
        println!(
            "Brainwire graphs ({})",
            if estimated {
                "RocksDB key estimates; quick"
            } else {
                "exact counts; full scan"
            }
        );
        for graph in graphs {
            let ontology = graph
                .ontology_version
                .map_or_else(|| "none".to_string(), |v| format!("v{v}"));
            println!(
                "{}: nodes={} edges={} ontology={ontology} node_types={} edge_types={}",
                graph.name, graph.nodes, graph.edges, graph.node_types, graph.edge_types
            );
        }
    }
    Ok(())
}

pub fn stats(name: &str, json: bool, config: Option<&Path>) -> Result<(), String> {
    let registry = open_registry(config)?;
    let db = registry
        .get(name)
        .ok_or_else(|| format!("database {name:?} does not exist"))?;
    let counts = db.stats().map_err(|e| format!("cannot count graph: {e}"))?;
    if json {
        println!(
            "{}",
            serde_json::json!({"database":name,"nodes":counts.nodes,"edges":counts.edges})
        );
    } else {
        println!(
            "database={name} nodes={} edges={}",
            counts.nodes, counts.edges
        );
    }
    Ok(())
}

pub fn schema(name: &str, json: bool, config: Option<&Path>) -> Result<(), String> {
    let registry = open_registry(config)?;
    let db = registry
        .get(name)
        .ok_or_else(|| format!("database {name:?} does not exist"))?;
    let catalog = db
        .catalog()
        .map_err(|e| format!("cannot read catalog: {e}"))?;
    let declared = catalog
        .as_ref()
        .is_some_and(|catalog| catalog.node_types.iter().any(|ty| !ty.indexed.is_empty()));
    let index_status = if !declared {
        "none"
    } else if db
        .scalar_indexes_ready()
        .map_err(|e| format!("cannot read index state: {e}"))?
    {
        "scalar_equality_ready"
    } else {
        "declared_only"
    };
    if json {
        println!(
            "{}",
            serde_json::json!({
                "database": name,
                "catalog": catalog,
                "secondary_index_scope": "node",
                "secondary_index_status": index_status,
                "temporal_history_status": "not_implemented",
                "maintenance_status": "not_implemented",
                "checkpoint_status": "offline_native"
            })
        );
    } else if let Some(catalog) = catalog {
        println!("database={name} catalog_version={}", catalog.version);
        for node in &catalog.node_types {
            println!("node {} indexed_declared={:?}", node.label, node.indexed);
            for (name, kind) in property_types(&node.columns) {
                println!("  property {name:?}: {kind}");
            }
        }
        for edge in &catalog.edge_types {
            println!("edge {}", edge.name);
            for (name, kind) in property_types(&edge.columns) {
                println!("  property {name:?}: {kind}");
            }
        }
        for stream in &catalog.streams {
            println!(
                "timeline {} timestamp={}",
                stream.event_type, stream.timestamp_field
            );
        }
        println!("node secondary indexes: {index_status}");
        println!("temporal history and maintenance jobs: not implemented");
    } else {
        println!("database={name} has no ontology catalog");
    }
    Ok(())
}

pub fn metrics(name: &str, json: bool, config: Option<&Path>) -> Result<(), String> {
    let registry = open_registry(config)?;
    let db = registry
        .get(name)
        .ok_or_else(|| format!("database {name:?} does not exist"))?;
    let families = db
        .storage_metrics()
        .map_err(|e| format!("cannot read RocksDB metrics: {e}"))?;
    if json {
        println!(
            "{}",
            serde_json::json!({
                "database": name,
                "kind": "rocksdb_estimates",
                "column_families": families
            })
        );
    } else {
        println!("database={name} RocksDB estimates (not total process memory)");
        for (family, metrics) in families {
            println!("{family}: {metrics:?}");
        }
    }
    Ok(())
}

pub fn create(name: &str, ontology: Option<&Path>, config: Option<&Path>) -> Result<(), String> {
    if brainwire_virtual::catalog::exists(&load_config(config)?.server.data_dir, name) {
        return Err(format!("{name:?} is already the name of a virtual graph"));
    }
    let mapping = ontology.map(read_ontology).transpose()?;
    if let Some(typed) = mapping
        .as_ref()
        .filter(|mapping| mapping.has_property_types())
    {
        Databases::create_typed(&load_config(config)?, name, typed)?;
        println!("database {name} ready");
        return Ok(());
    }
    let registry = Databases::open_default(&load_config(config)?)?;
    let db = registry.create(name)?;
    if let Some(mapping) = mapping {
        db.apply_ontology(&mapping)
            .map_err(|e| format!("cannot apply ontology: {e}"))?;
    }
    println!("database {name} ready");
    Ok(())
}

/// What applying an ontology changes, one line each; empty when nothing does.
fn catalog_changes(old: Option<&Catalog>, new: &Catalog) -> Vec<String> {
    let mut out = Vec::new();
    // The entries of `new` missing from `old`, then those of `old` missing from `new`.
    let mut compare = |of: String, old: Vec<String>, new: Vec<String>| {
        for (sign, from, other) in [("+", &new, &old), ("-", &old, &new)] {
            for item in from.iter().filter(|item| !other.contains(item)) {
                out.push(format!("{sign} {of}{item}"));
            }
        }
    };
    let names = |columns: &[Column]| -> Vec<String> {
        let name = |c: &Column| format!("property {}", c.name);
        let text = |c: &Column| {
            let text = c.description.as_ref()?;
            Some(format!("description of {} {text:?}", c.name))
        };
        let texts = columns.iter().filter_map(text);
        columns.iter().map(name).chain(texts).collect()
    };
    let label = |id| {
        let ty = new.node_types.iter().find(|ty| ty.id == id);
        ty.map_or("?", |ty| ty.label.as_str())
    };
    let described = |text: &Option<String>| -> Vec<String> {
        text.iter().map(|t| format!("description {t:?}")).collect()
    };
    for ty in &new.node_types {
        let before = old.and_then(|old| old.node_type(&ty.label));
        if before.is_none() {
            compare(String::new(), vec![], vec![format!("label {}", ty.label)]);
        }
        let entries = |ty: &brainwire_core::schema::NodeType| {
            let mut all = names(&ty.columns);
            all.extend(ty.indexed.iter().map(|field| format!("index on {field}")));
            all.extend(ty.fulltext.iter().map(|index| {
                format!(
                    "full-text index {} on {}",
                    index.name,
                    index.fields.join(", ")
                )
            }));
            all.extend(described(&ty.description));
            all.extend(ty.synonyms.iter().map(|name| format!("synonym {name:?}")));
            all
        };
        let before = before.map(entries).unwrap_or_default();
        compare(format!("{}: ", ty.label), before, entries(ty));
    }
    for ty in &new.edge_types {
        let before = old.and_then(|old| old.edge_type(&ty.name));
        if before.is_none() {
            let line = format!("relationship type {}", ty.name);
            compare(String::new(), vec![], vec![line]);
        }
        let entries = |ty: &brainwire_core::schema::EdgeType| {
            let ends = |(from, to): &(_, _)| format!("({})-->({})", label(*from), label(*to));
            let mut all: Vec<String> = ty.signatures.iter().map(ends).collect();
            all.extend(names(&ty.columns));
            all.extend(described(&ty.description));
            all.extend(ty.synonyms.iter().map(|name| format!("synonym {name:?}")));
            all
        };
        let before = before.map(entries).unwrap_or_default();
        compare(format!("{}: ", ty.name), before, entries(ty));
    }
    for stream in &new.streams {
        let old = old.and_then(|old| {
            let same = |s: &&brainwire_core::schema::Stream| {
                s.owner == stream.owner && s.event_type == stream.event_type
            };
            old.streams.iter().find(same)
        });
        let of = format!("events {} of {}", stream.event_type, label(stream.owner));
        if old.is_none() {
            compare(String::new(), vec![], vec![of.clone()]);
        }
        let before = old.map(|s| names(&s.columns)).unwrap_or_default();
        compare(format!("{of}: "), before, names(&stream.columns));
    }
    out
}

pub fn apply_ontology(
    name: &str,
    file: &Path,
    dry_run: bool,
    config: Option<&Path>,
) -> Result<(), String> {
    let mapping = read_ontology(file)?;
    let registry = open_registry(config)?;
    let db = registry
        .get(name)
        .ok_or_else(|| format!("database {name:?} does not exist"))?;
    if dry_run {
        let old = db.catalog().map_err(|e| e.to_string())?;
        let new = db
            .plan_ontology(&mapping)
            .map_err(|e| format!("cannot apply ontology: {e}"))?;
        let changes = catalog_changes(old.as_ref(), &new);
        for change in &changes {
            println!("{change}");
        }
        println!("{} change(s) to {name}; nothing was written", changes.len());
        return Ok(());
    }
    db.apply_ontology(&mapping)
        .map_err(|e| format!("cannot apply ontology: {e}"))?;
    // An index too large for that transaction; stopped here, the next server goes on with it.
    db.build_pending_indexes()
        .map_err(|e| format!("cannot build an index: {e}"))?;
    println!("ontology applied to {name}");
    Ok(())
}

pub fn commit_state(name: &str, json: bool, config: Option<&Path>) -> Result<(), String> {
    let registry = open_registry(config)?;
    let db = registry
        .get(name)
        .ok_or_else(|| format!("database {name:?} does not exist"))?;
    let sequence = db.commit_sequence();
    if json {
        println!(
            "{}",
            serde_json::json!({
                "database": name, "sequence": sequence.unwrap_or(0).to_string(),
                "tracked": sequence.is_some(), "scope": "store_latest"
            })
        );
    } else {
        println!(
            "database={name} commit_sequence={} tracked={} scope=store_latest",
            sequence.unwrap_or(0),
            sequence.is_some()
        );
    }
    Ok(())
}

pub fn checkpoint(name: &str, destination: &Path, config: Option<&Path>) -> Result<(), String> {
    let registry = open_registry(config)?;
    let db = registry
        .get(name)
        .ok_or_else(|| format!("database {name:?} does not exist"))?;
    let sequence = db
        .checkpoint_with_sequence(destination)
        .map_err(|e| e.to_string())?;
    println!(
        "{}",
        serde_json::json!({"database":name,"status":"checkpoint_created","destination":destination,"scope":"single_graph_committed_native_checkpoint", "commit_sequence":sequence.unwrap_or(0).to_string(), "commit_sequence_tracked":sequence.is_some()})
    );
    Ok(())
}

/// Deliberate offline audit, never part of a cheap metrics refresh.
pub fn check(name: &str, json: bool, config: Option<&Path>) -> Result<(), String> {
    let db = Databases::open_existing(&load_config(config)?, name)?;
    brainwire_store::graph::check_invariants(&db)?;
    let ready = db.scalar_indexes_ready().map_err(|e| e.to_string())?;
    let index_status = if ready {
        "checked_active_declarations"
    } else {
        "skipped_not_ready"
    };
    let fulltext = brainwire_store::fulltext::audit(&db)?;
    let (vector_indexes, vectors) = brainwire_store::vector::audit(&db)?;
    if json {
        println!(
            "{}",
            serde_json::json!({"database": name, "status": "ok", "scalar_indexes": index_status, "fulltext_indexes": fulltext.indexes, "fulltext_documents": fulltext.documents, "vector_indexes": vector_indexes, "vectors": vectors})
        );
    } else {
        println!(
            "database={name} consistency=ok scalar_indexes={index_status} fulltext_indexes={} fulltext_documents={} vector_indexes={vector_indexes} vectors={vectors}",
            fulltext.indexes, fulltext.documents
        );
    }
    Ok(())
}

#[cfg(not(feature = "virtual-duckdb-engine"))]
fn no_virtual_support<T>() -> Result<T, String> {
    Err("built without virtual graph support (rebuild with --features virtual-duckdb)".into())
}

/// True when another process holds the default database's RocksDB lock, i.e. a server is
/// running on this data dir. Best effort: any error answers false.
#[cfg(all(feature = "virtual-duckdb-engine", unix))]
fn server_running(config: &crate::config::Config) -> bool {
    use std::os::fd::AsRawFd;
    let lock = config
        .server
        .data_dir
        .join(&config.server.default_database)
        .join("LOCK");
    let Ok(file) = std::fs::File::open(lock) else {
        return false;
    };
    // SAFETY: a zeroed `flock` is a valid argument; F_GETLK only reads the descriptor.
    unsafe {
        let mut probe: libc::flock = std::mem::zeroed();
        probe.l_type = libc::F_WRLCK as _;
        probe.l_whence = libc::SEEK_SET as _;
        libc::fcntl(file.as_raw_fd(), libc::F_GETLK, &mut probe) == 0
            && probe.l_type != libc::F_UNLCK as libc::c_short
    }
}

#[cfg(all(feature = "virtual-duckdb-engine", not(unix)))]
fn server_running(_: &crate::config::Config) -> bool {
    false
}

/// The restart reminder printed after `vgraph create` and `vgraph drop`.
#[cfg(feature = "virtual-duckdb-engine")]
fn restart_hint(config: &crate::config::Config, effect: &str) -> &'static str {
    if server_running(config) {
        // Definitions are read when the server starts.
        match effect {
            "load" => "; a server is running on this data directory: restart it to load the graph",
            _ => "; a server is running on this data directory: restart it to unload the graph",
        }
    } else {
        ""
    }
}

/// The configuration for a command that writes definitions. Those of a standby are its
/// primary's: it would take away what is written here.
#[cfg(feature = "virtual-duckdb-engine")]
fn load_to_define(config: Option<&Path>) -> Result<crate::config::Config, String> {
    let config = load_config(config)?;
    crate::standby::refuse_standby_directory(&config.server.data_dir)?;
    Ok(config)
}

/// `brainwire vgraph create`: validates the mapping against its source, then stores it.
#[cfg(feature = "virtual-duckdb-engine")]
pub fn vgraph_create(
    name: &str,
    mapping: &Path,
    ddl: Option<&Path>,
    config: Option<&Path>,
) -> Result<(), String> {
    let config = load_to_define(config)?;
    let data_dir = &config.server.data_dir;
    if name == config.server.default_database {
        return Err(format!("{name:?} is already the name of a stored graph"));
    }
    let text = std::fs::read_to_string(mapping)
        .map_err(|e| format!("cannot read {}: {e}", mapping.display()))?;
    let ddl = match ddl {
        Some(ddl) => Some(
            std::fs::read_to_string(ddl)
                .map_err(|e| format!("cannot read {}: {e}", ddl.display()))?,
        ),
        None => None,
    };
    let options = crate::databases::duck_options(&config, crate::databases::CLI_SPILL);
    let (parsed, report) =
        checked_mapping(data_dir, name, &text, ddl.as_deref(), &options, None, false)?;
    brainwire_virtual::catalog::save(data_dir, name, &parsed).map_err(|e| e.to_string())?;
    println!(
        "virtual graph {name} ready{}",
        restart_hint(&config, "load")
    );
    if let Some(report) = report {
        println!("{}", report_json(&report));
    }
    Ok(())
}

/// `brainwire vgraph draft`: a proposed mapping on stdout, the reasons on stderr. Creates nothing.
#[cfg(feature = "virtual-duckdb-engine")]
pub fn vgraph_draft(
    source: &str,
    data_path: Option<String>,
    config: Option<&Path>,
) -> Result<(), String> {
    use brainwire_virtual::mapping::{SnapshotSpec, SourceSpec};
    let config = load_config(config)?;
    let spec = if let Some(catalog) = source.strip_prefix("ducklake:") {
        SourceSpec::DuckLake {
            catalog: catalog.into(),
            data_path,
            snapshot: SnapshotSpec::Latest,
            s3: None,
        }
    } else if source.ends_with(".json") {
        let text =
            std::fs::read_to_string(source).map_err(|e| format!("cannot read {source}: {e}"))?;
        serde_json::from_str(&text).map_err(|e| format!("{source} is not a source object: {e}"))?
    } else {
        SourceSpec::DuckDb {
            path: source.into(),
        }
    };
    let cwd =
        std::env::current_dir().map_err(|e| format!("cannot read the current directory: {e}"))?;
    let spec = spec.resolve_paths(&cwd).map_err(|e| e.to_string())?;
    let options = crate::databases::duck_options(&config, crate::databases::CLI_SPILL);
    let draft = brainwire_virtual::draft::draft(&spec, &options).map_err(|e| e.to_string())?;
    for note in &draft.notes {
        eprintln!("{note}");
    }
    println!(
        "{}",
        serde_json::to_string_pretty(&draft.mapping).map_err(|e| e.to_string())?
    );
    Ok(())
}

#[cfg(feature = "virtual-duckdb-engine")]
/// A mapping as it is stored: parsed (from JSON or the DDL form), validated, paths absolute.
pub(crate) fn normalized_mapping(
    name: &str,
    text: &str,
    ddl: Option<&str>,
) -> Result<brainwire_virtual::mapping::VirtualMapping, String> {
    use brainwire_virtual::{ddl as pgq, mapping::VirtualMapping};
    let mut parsed = match ddl {
        Some(sql) => {
            let (declared, parsed) = pgq::from_ddl(sql, text).map_err(|e| e.to_string())?;
            if declared != name {
                return Err(format!(
                    "the DDL declares graph {declared:?} but the name is {name:?}"
                ));
            }
            parsed
        }
        None => VirtualMapping::from_json(text).map_err(|e| e.to_string())?,
    };
    parsed.validate().map_err(|e| e.to_string())?;
    // `serve` may run in another directory: store absolute paths.
    let cwd =
        std::env::current_dir().map_err(|e| format!("cannot read the current directory: {e}"))?;
    parsed.source = parsed
        .source
        .resolve_paths(&cwd)
        .map_err(|e| e.to_string())?;
    Ok(parsed)
}

#[cfg(feature = "virtual-duckdb-engine")]
/// The SHA-256 of a stored mapping's canonical JSON (`dbms.vgraph.list`'s `mapping_digest`).
pub(crate) fn mapping_digest(mapping: &brainwire_virtual::mapping::VirtualMapping) -> String {
    use sha2::{Digest, Sha256};
    let json = serde_json::to_vec(mapping).unwrap_or_default();
    format!("{:x}", Sha256::digest(json))
}

/// What `vgraph create` and `dbms.vgraph.create` check before storing a mapping: the name, the
/// mapping (JSON, or a PGQ DDL with `text` its companion), its paths made absolute, then the
/// source opened with the graph's online `credentials` (`None`: the environment's) and
/// checked. With `defer`, a source that needs credentials and cannot open without them is
/// accepted unchecked (report `None`): it waits for `dbms.vgraph.setCredentials`. A mapping the
/// source does not fit is refused all the same: credentials would not help. Stores nothing.
#[cfg(feature = "virtual-duckdb-engine")]
pub(crate) fn checked_mapping(
    data_dir: &Path,
    name: &str,
    text: &str,
    ddl: Option<&str>,
    options: &brainwire_virtual::duck::DuckOptions,
    credentials: Option<&brainwire_virtual::credentials::Credentials>,
    defer: bool,
) -> Result<
    (
        brainwire_virtual::mapping::VirtualMapping,
        Option<brainwire_virtual::check::SourceReport>,
    ),
    String,
> {
    use brainwire_virtual::{check, duck::DuckSource};
    if !crate::databases::valid_name(name) {
        return Err(format!(
            "graph name {name:?} must be 1-128 characters of [A-Za-z0-9_-]"
        ));
    }
    if data_dir.join(name).join("CURRENT").is_file() {
        return Err(format!("{name:?} is already the name of a stored graph"));
    }
    let parsed = normalized_mapping(name, text, ddl)?;
    let opened = DuckSource::open_with(
        &parsed.source,
        options,
        brainwire_virtual::warehouse::list_columns(&parsed),
        credentials,
    );
    // A warehouse logs in on its first statement: the open or the check may be what fails.
    let checked = opened.and_then(|source| check::check_source(&parsed, &source));
    let report = match checked {
        Ok(report) => report,
        Err(e)
            if defer
                && credentials.is_none()
                && parsed.source.needs_credentials()
                && !matches!(e, brainwire_virtual::error::VirtualError::Mapping(_)) =>
        {
            return Ok((parsed, None));
        }
        Err(e) => return Err(e.to_string()),
    };
    Ok((parsed, Some(report)))
}

#[cfg(feature = "virtual-duckdb-engine")]
fn report_json(report: &brainwire_virtual::check::SourceReport) -> serde_json::Value {
    serde_json::json!({
        "snapshot": report.snapshot,
        "rows": report.rows,
        "rows_without_key": report.rows_without_key,
        "dangling_edges": report.dangling_edges,
    })
}

/// Opens one source and reports its counts, or why it failed.
#[cfg(feature = "virtual-duckdb-engine")]
fn source_status(
    name: &str,
    mapping: &brainwire_virtual::mapping::VirtualMapping,
    options: &brainwire_virtual::duck::DuckOptions,
) -> serde_json::Value {
    use brainwire_virtual::{check, duck::DuckSource};
    let lists = brainwire_virtual::warehouse::list_columns(mapping);
    match DuckSource::open_with_lists(&mapping.source, options, lists)
        .and_then(|source| check::check_source(mapping, &source))
    {
        Ok(report) => {
            serde_json::json!({"name": name, "status": "ok", "report": report_json(&report)})
        }
        Err(error) => {
            serde_json::json!({"name": name, "status": "failed", "error": error.to_string()})
        }
    }
}

/// `brainwire vgraph list`: the defined virtual graphs, without opening any source.
#[cfg(feature = "virtual-duckdb-engine")]
pub fn vgraph_list(json: bool, config: Option<&Path>) -> Result<(), String> {
    let config = load_config(config)?;
    let loaded = brainwire_virtual::catalog::load_catalog(&config.server.data_dir)
        .map_err(|e| e.to_string())?;
    let mut rows: Vec<_> = loaded
        .ok
        .iter()
        .map(|(name, mapping)| {
            let kind = mapping.source.kind();
            serde_json::json!({
                "name": name, "source": kind, "governed": mapping.governed, "cache": mapping.cache,
                "nodes": mapping.nodes.len(), "edges": mapping.edges.len(),
            })
        })
        .collect();
    // A definition that no longer loads is listed with its error (the exit status stays 0:
    // `list` opens nothing; `status` is the check).
    rows.extend(loaded.invalid.iter().map(|(name, error)| {
        serde_json::json!({"name": name, "status": "failed", "error": redact_secrets(error)})
    }));
    rows.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
    if json {
        println!("{}", serde_json::Value::Array(rows));
        return Ok(());
    }
    if rows.is_empty() {
        println!("no virtual graphs defined");
    }
    for row in rows {
        if row["status"] == "failed" {
            println!(
                "{} failed: {}",
                row["name"].as_str().unwrap_or(""),
                row["error"].as_str().unwrap_or("")
            );
            continue;
        }
        println!(
            "{} source={} governed={} cache={} nodes={} edges={}",
            row["name"].as_str().unwrap_or(""),
            row["source"].as_str().unwrap_or(""),
            row["governed"],
            row["cache"],
            row["nodes"],
            row["edges"]
        );
    }
    Ok(())
}

/// `brainwire vgraph show`: the stored mapping as pretty JSON, then the source status.
#[cfg(feature = "virtual-duckdb-engine")]
pub fn vgraph_show(name: &str, config: Option<&Path>) -> Result<(), String> {
    let config = load_config(config)?;
    let data_dir = &config.server.data_dir;
    let raw = brainwire_virtual::catalog::read_raw(data_dir, name).map_err(|e| e.to_string())?;
    // A definition that no longer loads is shown as stored, with the reason as its status.
    let (mapping, status) = match brainwire_virtual::catalog::load_one(data_dir, name) {
        Ok(mapping) => {
            let options = crate::databases::duck_options(&config, crate::databases::CLI_SPILL);
            (
                serde_json::to_value(&mapping).map_err(|e| e.to_string())?,
                source_status(name, &mapping, &options),
            )
        }
        Err(error) => (
            serde_json::from_str(&raw).unwrap_or(serde_json::Value::String(raw)),
            serde_json::json!({"name": name, "status": "failed", "error": error.to_string()}),
        ),
    };
    let failed = status["status"] == "failed";
    let mut document = serde_json::json!({"mapping": mapping, "status": status});
    redact_json(&mut document);
    println!(
        "{}",
        serde_json::to_string_pretty(&document).map_err(|e| e.to_string())?
    );
    if failed {
        return Err(format!("virtual graph {name:?} failed"));
    }
    Ok(())
}

/// Replaces `password=...` values and URI userinfo passwords in every string with `***`.
#[cfg(feature = "virtual-duckdb-engine")]
fn redact_json(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::String(s) => *s = redact_secrets(s),
        serde_json::Value::Array(items) => items.iter_mut().for_each(redact_json),
        serde_json::Value::Object(map) => map.values_mut().for_each(redact_json),
        _ => {}
    }
}

#[cfg(feature = "virtual-duckdb-engine")]
pub(crate) fn redact_secrets(text: &str) -> String {
    // Validation reads percent-encoded text decoded (`?%70assword=x`, `u%3Apw@`), so
    // redact the decoded form when that finds a secret the raw form hides. Redact
    // the raw form first: decoding a plain secret's value (`password=a%20b`,
    // `u:a%2Fb@`) would split it at the decoded delimiter and show its tail.
    let raw = redact_plain(text);
    let decoded = brainwire_virtual::mapping::percent_decode(&raw);
    let from_decoded = redact_plain(&decoded);
    if from_decoded != decoded {
        return from_decoded;
    }
    raw
}

#[cfg(feature = "virtual-duckdb-engine")]
fn redact_plain(text: &str) -> String {
    // ASCII lowercasing keeps byte offsets, so positions in `lower` index `text`.
    let lower = text.to_ascii_lowercase();
    let mut out = String::new();
    let mut at = 0;
    while let Some(found) = lower[at..].find("password") {
        let key_end = at + found + "password".len();
        let rest = &text[key_end..];
        let after_key = rest.trim_start();
        let Some(after_eq) = after_key.strip_prefix('=') else {
            out.push_str(&text[at..key_end]);
            at = key_end;
            continue;
        };
        let value = after_eq.trim_start();
        let value_start = text.len() - value.len();
        let value_len = match value.chars().next() {
            Some(q @ ('\'' | '"')) => value[1..].find(q).map_or(value.len(), |i| i + 2),
            _ => value
                .find(|c: char| c.is_whitespace() || c == ';')
                .unwrap_or(value.len()),
        };
        out.push_str(&text[at..value_start]);
        out.push_str("***");
        at = value_start + value_len;
    }
    out.push_str(&text[at..]);
    // `scheme://user:secret@host/...`
    let mut result = String::new();
    let mut rest = out.as_str();
    while let Some(i) = rest.find("://") {
        let (head, tail) = rest.split_at(i + 3);
        result.push_str(head);
        let end = tail.find(['/', '?', '#']).unwrap_or(tail.len());
        let authority = &tail[..end];
        match authority.rfind('@') {
            Some(at_sign) => match authority[..at_sign].split_once(':') {
                Some((user, _)) => {
                    result.push_str(&format!("{user}:***{}", &authority[at_sign..]));
                }
                None => result.push_str(authority),
            },
            None => result.push_str(authority),
        }
        rest = &tail[end..];
    }
    result.push_str(rest);
    result
}

/// `brainwire vgraph status`: opens each source and reports its counts, or why it failed.
/// Exits nonzero when any source failed.
#[cfg(feature = "virtual-duckdb-engine")]
pub fn vgraph_status(name: Option<&str>, json: bool, config: Option<&Path>) -> Result<(), String> {
    use brainwire_virtual::catalog;
    let config = load_config(config)?;
    let options = crate::databases::duck_options(&config, crate::databases::CLI_SPILL);
    let mut loaded = catalog::load_catalog(&config.server.data_dir).map_err(|e| e.to_string())?;
    if let Some(name) = name {
        loaded.ok.retain(|(defined, _)| defined == name);
        loaded.invalid.retain(|(defined, _)| defined == name);
        if loaded.ok.is_empty() && loaded.invalid.is_empty() {
            return Err(format!("virtual graph {name:?} does not exist"));
        }
    }
    let mut rows: Vec<_> = loaded
        .ok
        .iter()
        .map(|(name, mapping)| source_status(name, mapping, &options))
        .collect();
    rows.extend(loaded.invalid.iter().map(|(name, error)| {
        serde_json::json!({"name": name, "status": "failed", "error": redact_secrets(error)})
    }));
    rows.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
    let failed = rows.iter().filter(|row| row["status"] == "failed").count();
    if json {
        println!("{}", serde_json::Value::Array(rows));
    } else {
        if rows.is_empty() {
            println!("no virtual graphs defined");
        }
        for row in rows {
            match row["status"].as_str() {
                Some("ok") => println!(
                    "{} ok {}",
                    row["name"].as_str().unwrap_or(""),
                    row["report"]
                ),
                _ => println!(
                    "{} failed: {}",
                    row["name"].as_str().unwrap_or(""),
                    row["error"].as_str().unwrap_or("")
                ),
            }
        }
    }
    if failed > 0 {
        return Err(format!("{failed} virtual graph(s) failed"));
    }
    Ok(())
}

/// `brainwire vgraph drop`: removes the definition; the source data is untouched.
#[cfg(feature = "virtual-duckdb-engine")]
pub fn vgraph_drop(name: &str, config: Option<&Path>) -> Result<(), String> {
    let config = load_to_define(config)?;
    brainwire_virtual::catalog::remove(&config.server.data_dir, name).map_err(|e| e.to_string())?;
    println!(
        "virtual graph {name} dropped{}",
        restart_hint(&config, "unload")
    );
    Ok(())
}

/// `brainwire vgraph materialize`: copies a virtual graph into a stored graph, prints the report.
#[cfg(feature = "virtual-duckdb-engine")]
pub fn vgraph_materialize(
    name: &str,
    into: &str,
    (full, batch_size): (bool, usize),
    (bulk, bulk_memory): (bool, u64),
    feed: bool,
    config: Option<&Path>,
) -> Result<(), String> {
    let config = crate::materialize::offline_budget(&load_with_sources(config)?);
    let options = crate::materialize::MaterializeOptions {
        full,
        batch_size,
        bulk,
        bulk_memory: usize::try_from(bulk_memory).unwrap_or(usize::MAX),
        feed,
    };
    let report = crate::materialize::materialize(&config, name, into, &options)?;
    println!(
        "{}",
        serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?
    );
    Ok(())
}

#[cfg(not(feature = "virtual-duckdb-engine"))]
pub fn vgraph_materialize(
    _: &str,
    _: &str,
    _: (bool, usize),
    _: (bool, u64),
    _: bool,
    _: Option<&Path>,
) -> Result<(), String> {
    no_virtual_support()
}

/// `brainwire hgraph attach`: validates a hybrid definition against the stored graph's
/// catalog and the attached virtual graph's source, then stores it (server stopped).
#[cfg(feature = "virtual-duckdb-engine")]
pub fn hgraph_attach(name: &str, definition: &Path, config: Option<&Path>) -> Result<(), String> {
    use brainwire_virtual::hybrid::{self, HybridDefinition};
    let config = load_to_define(config)?;
    let text = std::fs::read_to_string(definition)
        .map_err(|e| format!("{}: {e}", definition.display()))?;
    let def = HybridDefinition::from_json(&text).map_err(|e| e.to_string())?;
    let db = crate::databases::Databases::open_existing(&config, name)?;
    let catalog = db.catalog().map_err(|e| e.to_string())?;
    drop(db);
    let options = crate::databases::duck_options(&config, crate::databases::CLI_SPILL);
    checked_attachment(
        &config.server.data_dir,
        &def,
        catalog.as_ref(),
        &|attached, mapping| {
            brainwire_virtual::graph::VirtualGraph::open(attached, mapping, &options)
                .map_err(|e| e.to_string())
        },
    )?;
    hybrid::save(&config.server.data_dir, name, &def).map_err(|e| e.to_string())?;
    println!(
        "graph {name}: attached {} with {} link(s){}",
        def.attach.join(", "),
        def.links.len(),
        restart_hint(&config, "load")
    );
    Ok(())
}

/// What `hgraph attach` and `db.hybrid.attach` check before storing a definition: the names
/// against the stored catalog, the stored keys (online indexes), and each attached graph opened
/// (`open`) with its link tables described. Stores nothing.
#[cfg(feature = "virtual-duckdb-engine")]
pub(crate) fn checked_attachment(
    data_dir: &Path,
    def: &brainwire_virtual::hybrid::HybridDefinition,
    catalog: Option<&Catalog>,
    open: &dyn Fn(
        &str,
        brainwire_virtual::mapping::VirtualMapping,
    ) -> Result<brainwire_virtual::graph::VirtualGraph, String>,
) -> Result<(), String> {
    use brainwire_virtual::hybrid::Attached;
    let labels = catalog
        .iter()
        .flat_map(|c| c.node_types.iter().map(|t| t.label.clone()))
        .collect();
    let types = catalog
        .iter()
        .flat_map(|c| c.edge_types.iter().map(|t| t.name.clone()))
        .collect();
    let mut mappings = std::collections::BTreeMap::new();
    for attached in &def.attach {
        let mapping =
            brainwire_virtual::catalog::load_one(data_dir, attached).map_err(|e| e.to_string())?;
        mappings.insert(attached.clone(), mapping);
    }
    def.validate(&mappings, &labels, &types)
        .map_err(|e| e.to_string())?;
    def.validate_stored_keys(&mappings, &|label| {
        catalog.and_then(|c| c.node_type(label)).cloned()
    })
    .map_err(|e| e.to_string())?;
    let mut graphs = std::collections::BTreeMap::new();
    for (attached, mapping) in &mappings {
        let graph = open(attached, mapping.clone())
            .map_err(|e| format!("virtual graph {attached}: {e}"))?;
        graphs.insert(attached.clone(), Ok(graph));
    }
    Attached::new(def, &mappings, graphs).map_err(|e| e.to_string())?;
    Ok(())
}

/// `brainwire hgraph status`: the stored definition and the checks the server runs at start
/// (definition, names clashing with the stored catalog, the source, the link tables). Exits 1
/// when the server would keep the attachment failed.
#[cfg(feature = "virtual-duckdb-engine")]
pub fn hgraph_status(name: &str, json: bool, config: Option<&Path>) -> Result<(), String> {
    let config = load_config(config)?;
    let (report, ok) = hgraph_report(&config, name)?;
    if json {
        println!("{report}");
    } else {
        println!(
            "{}",
            serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?
        );
    }
    if ok {
        Ok(())
    } else {
        Err(format!(
            "graph {name}: the attachment would not load: {}",
            report["error"].as_str().unwrap_or("")
        ))
    }
}

/// The `hgraph status` report and whether the attachment would load.
#[cfg(feature = "virtual-duckdb-engine")]
pub(crate) fn hgraph_report(
    config: &crate::config::Config,
    name: &str,
) -> Result<(serde_json::Value, bool), String> {
    use brainwire_virtual::hybrid::Attached;
    let data_dir = &config.server.data_dir;
    let def = brainwire_virtual::hybrid::load(data_dir, name)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("graph {name:?} has no attachment"))?;
    // The stored catalog needs the store; with a server running it is not checked here.
    let catalog = crate::databases::Databases::open_existing(config, name)
        .and_then(|db| db.catalog().map_err(|e| e.to_string()));
    let (stored, catalog_note) = match &catalog {
        Ok(c) => (
            Some((
                c.iter()
                    .flat_map(|c| c.node_types.iter().map(|t| t.label.clone()))
                    .collect(),
                c.iter()
                    .flat_map(|c| c.edge_types.iter().map(|t| t.name.clone()))
                    .collect(),
            )),
            "checked".to_string(),
        ),
        Err(e) => (None, format!("not checked: {e}")),
    };
    type Names = std::collections::BTreeSet<String>;
    let stored: Option<(Names, Names)> = stored;
    // Each attached graph's mapping and source, then the checks the server runs at start.
    let mut mappings = std::collections::BTreeMap::new();
    let mut graphs = std::collections::BTreeMap::new();
    let mut fatal = None;
    if def.attach.is_empty() {
        fatal = Some("the hybrid definition attaches no virtual graph".to_string());
    }
    let options = crate::databases::duck_options(config, crate::databases::CLI_SPILL);
    for attached in &def.attach {
        match brainwire_virtual::catalog::load_one(data_dir, attached) {
            Ok(mapping) => {
                let graph = brainwire_virtual::graph::VirtualGraph::open(
                    attached,
                    mapping.clone(),
                    &options,
                )
                .map_err(|e| format!("virtual graph {attached}: {e}"));
                mappings.insert(attached.clone(), mapping);
                graphs.insert(attached.clone(), graph);
            }
            Err(e) => {
                fatal.get_or_insert(format!("virtual graph {attached}: {e}"));
            }
        }
    }
    // Per attached graph: open, or why not (the server retries a source that is down).
    let mut attachments = vec![];
    let checked = match fatal {
        Some(why) => Err(why),
        None => {
            let details: std::collections::BTreeMap<String, String> = graphs
                .iter()
                .filter_map(|(g, r)| r.as_ref().err().map(|e| (g.clone(), e.clone())))
                .collect();
            let (attached, result) = match Attached::checked(
                &def,
                &mappings,
                graphs,
                stored.as_ref().map(|(l, t)| (l, t)),
            ) {
                Ok(a) => (a, Ok(())),
                Err((a, why)) => (a, Err(why)),
            };
            for s in attached.states() {
                let (status, error, retried) = match &s.state {
                    Ok(()) => ("ok", None, false),
                    Err((why, retried)) => (
                        "failed",
                        Some(redact_secrets(details.get(&s.graph).unwrap_or(why))),
                        *retried,
                    ),
                };
                attachments.push(serde_json::json!({
                    "graph": s.graph,
                    "source": s.source,
                    "status": status,
                    "error": error,
                    "retried_by_server": retried,
                }));
            }
            result
        }
    };
    let report = serde_json::json!({
        "graph": name,
        "definition": def.public(),
        "status": if checked.is_ok() { "ok" } else { "failed" },
        "error": checked.as_ref().err().map(|e| redact_secrets(e)),
        "attachments": attachments,
        "stored_catalog": catalog_note,
    });
    Ok((report, checked.is_ok()))
}

/// `brainwire hgraph detach`: removes the attachment; both graphs are untouched.
#[cfg(feature = "virtual-duckdb-engine")]
pub fn hgraph_detach(name: &str, config: Option<&Path>) -> Result<(), String> {
    let config = load_to_define(config)?;
    if !brainwire_virtual::hybrid::remove(&config.server.data_dir, name)
        .map_err(|e| e.to_string())?
    {
        return Err(format!("graph {name:?} has no attachment"));
    }
    println!("graph {name}: detached{}", restart_hint(&config, "unload"));
    Ok(())
}

#[cfg(not(feature = "virtual-duckdb-engine"))]
pub fn hgraph_attach(_: &str, _: &Path, _: Option<&Path>) -> Result<(), String> {
    no_virtual_support()
}
#[cfg(not(feature = "virtual-duckdb-engine"))]
pub fn hgraph_status(_: &str, _: bool, _: Option<&Path>) -> Result<(), String> {
    no_virtual_support()
}
#[cfg(not(feature = "virtual-duckdb-engine"))]
pub fn hgraph_detach(_: &str, _: Option<&Path>) -> Result<(), String> {
    no_virtual_support()
}

#[cfg(not(feature = "virtual-duckdb-engine"))]
pub fn vgraph_create(_: &str, _: &Path, _: Option<&Path>, _: Option<&Path>) -> Result<(), String> {
    no_virtual_support()
}
#[cfg(not(feature = "virtual-duckdb-engine"))]
pub fn vgraph_draft(_: &str, _: Option<String>, _: Option<&Path>) -> Result<(), String> {
    no_virtual_support()
}
#[cfg(not(feature = "virtual-duckdb-engine"))]
pub fn vgraph_status(_: Option<&str>, _: bool, _: Option<&Path>) -> Result<(), String> {
    no_virtual_support()
}
#[cfg(not(feature = "virtual-duckdb-engine"))]
pub fn vgraph_list(_: bool, _: Option<&Path>) -> Result<(), String> {
    no_virtual_support()
}
#[cfg(not(feature = "virtual-duckdb-engine"))]
pub fn vgraph_show(_: &str, _: Option<&Path>) -> Result<(), String> {
    no_virtual_support()
}
#[cfg(not(feature = "virtual-duckdb-engine"))]
pub fn vgraph_drop(_: &str, _: Option<&Path>) -> Result<(), String> {
    no_virtual_support()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "virtual-duckdb-engine")]
    #[test]
    fn secrets_in_connection_strings_are_redacted() {
        for (input, want) in [
            (
                "postgres:dbname=x host=h password=s3cret user=u",
                "postgres:dbname=x host=h password=*** user=u",
            ),
            ("PASSWORD = 's p;'; user=u", "PASSWORD = ***; user=u"),
            ("a Password =x", "a Password =***"),
            (
                "postgresql://u:pw%40@host:5432/db?sslmode=require",
                "postgresql://u:***@host:5432/db?sslmode=require",
            ),
            ("s3://bucket/key", "s3://bucket/key"),
            ("https://user@host/p", "https://user@host/p"),
            (
                "https://a:b@host/x://c:d@e",
                "https://a:***@host/x://c:***@e",
            ),
            ("no secret here", "no secret here"),
            ("password", "password"),
            ("postgresql://u%3Apw@h/l", "postgresql://u:***@h/l"),
            (
                "postgresql://h/l?%70assword=x",
                "postgresql://h/l?password=***",
            ),
            ("host=h %50assword%3Dx user=u", "host=h Password=*** user=u"),
            ("host=h password=se%20cret", "host=h password=***"),
            (
                "postgresql://u:a%2Fb@h/l?%70assword=x",
                "postgresql://u:***@h/l?password=***",
            ),
        ] {
            assert_eq!(redact_secrets(input), want, "{input}");
        }
    }

    #[test]
    fn ontology_preserves_every_signature_and_rejects_dangling_types() {
        let mapping: GraphMapping =
            serde_json::from_str(include_str!("../../core/tests/fixtures/graph_mapping.json"))
                .unwrap();
        let mut catalog = Catalog::apply(&mapping, None).unwrap();
        let summary = ontology_summary(&catalog).unwrap();
        let signatures: Vec<_> = summary
            .edges
            .iter()
            .map(|e| (e.name.as_str(), e.source.as_str(), e.target.as_str()))
            .collect();
        assert_eq!(
            signatures,
            vec![
                ("WORKS_AT", "Customer", "Company"),
                ("IN_SEGMENT", "Company", "Segment"),
                ("IN_SEGMENT", "Customer", "Segment"),
            ]
        );
        assert_eq!(summary.edges[0].properties, ["role"]);
        // The catalog also indexes entity-resolution fields and sorts declarations.
        assert_eq!(
            summary.nodes[0].indexed_fields,
            ["email", "phone", "segment"]
        );
        assert_eq!(
            summary.nodes[0]
                .properties
                .iter()
                .filter(|p| *p == "entity_id")
                .count(),
            1
        );
        catalog.node_types.retain(|n| n.label != "Company");
        assert!(ontology_summary(&catalog)
            .unwrap_err()
            .contains("unknown node type"));
    }
}
