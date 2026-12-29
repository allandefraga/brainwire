//! Catalog inspection (`CALL db.schema()`, `db.labels()`, `SHOW INDEXES`, ...) on a virtual graph.
//!
//! The mapping (and the source's column types) is described as the catalog a stored graph with the
//! same ontology would hold, and the stored executor runs the query against it, so the YIELD/WHERE/
//! RETURN forms, row shapes, value types and errors are the stored graph's own. The executor needs a
//! store to run on: one process-wide store with an empty ontology. Opening it writes that ontology and
//! each query reads the store's catalog and index marker (the catalog is then replaced by the
//! graph's); no graph data is ever read from or written to it.
use crate::mapping::VirtualMapping;
use brainwire_core::ids::{EdgeTypeId, TypeId};
use brainwire_core::schema::{Catalog, Column, EdgeType, GraphMapping, NodeType, ScalarType};
use brainwire_cypher::ast::{Clause, Expr, MapItem, Query};
use brainwire_store::db::{Database, Resources, StoreConfig};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

/// Property types by table and source column.
pub type PropertyTypes = BTreeMap<String, BTreeMap<String, ScalarType>>;

/// The procedures a virtual graph answers (`SHOW INDEXES` and `SHOW CONSTRAINTS` parse to two of them). `db.memory`
/// reports the server's query memory pool, which virtual queries draw from too.
const PROCEDURES: [&str; 9] = [
    "dbms.components",
    "db.memory",
    "db.labels",
    "db.relationshipTypes",
    "db.propertyKeys",
    "db.schema",
    "db.indexes",
    "db.showIndexes",
    "db.showConstraints",
];

/// A query made only of supported procedure calls, `WITH` and `RETURN`, none of whose expressions
/// reads graph data (a pattern such as `exists((a)-[]->(b))` would run on the empty store and answer
/// falsely). Anything else with a `CALL` is not supported on a virtual graph.
pub fn is_discovery(query: &Query) -> bool {
    query.unions.is_empty()
        && query
            .clauses
            .iter()
            .any(|c| matches!(c, Clause::Call { .. }))
        && query.clauses.iter().all(|c| match c {
            Clause::Call {
                name, args, where_, ..
            } => {
                PROCEDURES.contains(&name.as_str())
                    && !args.iter().any(reads_graph)
                    && !where_.as_ref().is_some_and(reads_graph)
            }
            c => projects(c),
        })
}

/// A `WITH` or `RETURN` that reads no graph data.
pub(crate) fn projects(c: &Clause) -> bool {
    let (Clause::Return(p) | Clause::With(p)) = c else {
        return false;
    };
    !p.items.iter().any(|i| reads_graph(&i.expr))
        && !p.order.iter().any(|i| reads_graph(&i.expr))
        && ![&p.skip, &p.limit, &p.where_]
            .into_iter()
            .flatten()
            .any(reads_graph)
}

/// Whether an expression contains a graph pattern.
fn reads_graph(e: &Expr) -> bool {
    let any = |l: &[Expr]| l.iter().any(reads_graph);
    let opt = |o: &Option<Box<Expr>>| o.as_deref().is_some_and(reads_graph);
    match e {
        Expr::Exists(..) | Expr::Subquery { .. } => true,
        Expr::Literal(_) | Expr::Param(_) | Expr::Var(_) | Expr::CountStar => false,
        Expr::Prop(a, _) | Expr::Neg(a) | Expr::IsNull(a, _) | Expr::Not(a) => reads_graph(a),
        Expr::HasLabels(a, _) => reads_graph(a),
        Expr::Call { args, .. } | Expr::List(args) => any(args),
        Expr::Map(items) => items.iter().any(|(_, v)| reads_graph(v)),
        Expr::Cmp(a, _, b)
        | Expr::Arith(a, _, b)
        | Expr::Text(a, _, b)
        | Expr::In(a, b)
        | Expr::And(a, b)
        | Expr::Or(a, b)
        | Expr::Xor(a, b)
        | Expr::Index(a, b) => reads_graph(a) || reads_graph(b),
        Expr::Chain(..) => e.children().into_iter().any(reads_graph),
        Expr::Slice(a, b, c) => reads_graph(a) || opt(b) || opt(c),
        Expr::Case {
            operand,
            whens,
            otherwise,
        } => {
            opt(operand)
                || whens.iter().any(|(w, t)| reads_graph(w) || reads_graph(t))
                || opt(otherwise)
        }
        Expr::ListComp {
            list, filter, map, ..
        } => reads_graph(list) || opt(filter) || opt(map),
        Expr::Quantifier {
            list, predicate, ..
        } => reads_graph(list) || reads_graph(predicate),
        Expr::Reduce {
            init, list, expr, ..
        } => reads_graph(init) || reads_graph(list) || reads_graph(expr),
        Expr::MapProjection { items, .. } => items.iter().any(|i| match i {
            MapItem::Entry(_, v) => reads_graph(v),
            MapItem::Prop(_) | MapItem::AllProps => false,
        }),
    }
}

/// Declared properties and key columns (ordinary properties) as `(name, source column)`, sorted by
/// name; `entity_id` is the graph's own identity and is not listed.
pub(crate) fn properties(
    props: &BTreeMap<String, String>,
    key: &[String],
) -> Vec<(String, String)> {
    let mut all: BTreeMap<&str, &str> = props
        .iter()
        .map(|(n, c)| (n.as_str(), c.as_str()))
        .collect();
    for k in key {
        all.entry(k).or_insert(k);
    }
    all.remove("entity_id");
    all.into_iter()
        .map(|(n, c)| (n.to_string(), c.to_string()))
        .collect()
}

fn columns(
    props: &BTreeMap<String, String>,
    key: &[String],
    table: &str,
    types: &PropertyTypes,
) -> Vec<Column> {
    properties(props, key)
        .into_iter()
        .zip(1u16..)
        .map(|((name, column), id)| Column {
            description: None,
            id,
            property_type: types.get(table).and_then(|t| t.get(&column)).copied(),
            name,
        })
        .collect()
}

/// The catalog a stored graph with this ontology would hold. Virtual graphs declare no indexes.
pub fn catalog(mapping: &VirtualMapping, types: &PropertyTypes) -> Catalog {
    let label_ids: BTreeMap<&str, TypeId> = mapping
        .nodes
        .iter()
        .zip(1u16..)
        .map(|(n, id)| (n.label.as_str(), TypeId(id)))
        .collect();
    Catalog {
        version: 1,
        node_types: mapping
            .nodes
            .iter()
            .map(|n| NodeType {
                synonyms: vec![],
                description: None,
                id: label_ids[n.label.as_str()],
                label: n.label.clone(),
                columns: columns(&n.properties, &n.key, &n.table, types),
                indexed: vec![],
                identifiers: vec![],
                display_color: None,
                index_names: BTreeMap::new(),
                populating: vec![],
                extended_indexes: vec![],
                retired_columns: vec![],
                fulltext: vec![],
                vector: vec![],
            })
            .collect(),
        edge_types: mapping
            .edges
            .iter()
            .zip(1u16..)
            .map(|(e, id)| EdgeType {
                synonyms: vec![],
                description: None,
                id: EdgeTypeId(id),
                name: e.rel_type.clone(),
                signatures: vec![(
                    label_ids[e.source.label.as_str()],
                    label_ids[e.target.label.as_str()],
                )],
                columns: columns(&e.properties, &e.key, &e.table, types),
                merge_key_fields: vec![],
                property_indexes: vec![],
            })
            .collect(),
        streams: vec![],
        virtual_source: None,
    }
}

/// The empty store the stored executor runs on: one per process, shared by every virtual graph.
pub struct Host {
    // Drop order: the database before the directory it lives in.
    db: Database,
    _resources: Resources,
    _scratch: Option<tempfile::TempDir>,
}

/// Where the host lives (set once by the server) and the opened host. An open that fails is not
/// remembered: the next call retries.
static DIR: Mutex<Option<PathBuf>> = Mutex::new(None);
static HOST: Mutex<Option<Arc<Host>>> = Mutex::new(None);

/// Places the process-wide host in `dir` (private, mode 0700, wiped and recreated when the host is
/// first opened). Without it (tests, embedders), the host lives in a temporary directory that is
/// left behind when the process exits: the static holding the host is never dropped. The server
/// always configures a directory under its data directory.
pub fn configure(dir: PathBuf) {
    let mut host = HOST.lock().unwrap_or_else(|e| e.into_inner());
    *host = None; // closes the database before a later wipe
    *DIR.lock().unwrap_or_else(|e| e.into_inner()) = Some(dir);
}

/// The shared host, opened by the first call that finds none.
pub fn host() -> Result<Arc<Host>, String> {
    let mut slot = HOST.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(host) = &*slot {
        return Ok(host.clone());
    }
    let dir = DIR.lock().unwrap_or_else(|e| e.into_inner()).clone();
    let host = Arc::new(Host::open(dir.as_deref())?);
    *slot = Some(host.clone());
    static CLOSE_AT_EXIT: std::sync::Once = std::sync::Once::new();
    CLOSE_AT_EXIT.call_once(|| {
        // SAFETY: registers a plain `extern "C"` function with the C runtime.
        unsafe { atexit(close_host) };
    });
    Ok(host)
}

extern "C" {
    fn atexit(callback: extern "C" fn()) -> std::os::raw::c_int;
}

/// Closes the host before the C++ static destructors run at exit. Left open, RocksDB's
/// background threads could take a lock those destructors already destroyed, which aborts the
/// process ("pthread read lock: Invalid argument") after an otherwise clean run.
extern "C" fn close_host() {
    if let Ok(mut slot) = HOST.try_lock() {
        slot.take();
    }
}

pub(crate) fn private_dir(dir: &Path) -> std::io::Result<()> {
    match std::fs::remove_dir_all(dir) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    let mut builder = std::fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder.create(dir)
}

impl Host {
    fn open(dir: Option<&Path>) -> Result<Self, String> {
        let (scratch, path) = match dir {
            Some(dir) => {
                private_dir(dir).map_err(|e| format!("catalog host {}: {e}", dir.display()))?;
                (None, dir.to_path_buf())
            }
            None => {
                let t = tempfile::tempdir().map_err(|e| e.to_string())?;
                let p = t.path().to_path_buf();
                (Some(t), p)
            }
        };
        let resources = Resources::new(StoreConfig {
            cache_bytes: 1 << 20,
            memtable_bytes: 1 << 20,
            ..StoreConfig::for_tests()
        });
        let db = Database::open(&path, &resources).map_err(|e| e.to_string())?;
        // As every stored graph, the host declares no (hence only ready) indexes.
        let empty: GraphMapping = serde_json::from_str(r#"{"version":"1","nodes":[],"edges":[]}"#)
            .map_err(|e| e.to_string())?;
        db.apply_ontology(&empty).map_err(|e| e.to_string())?;
        Ok(Self {
            db,
            _resources: resources,
            _scratch: scratch,
        })
    }

    pub fn db(&self) -> &Database {
        &self.db
    }
}
