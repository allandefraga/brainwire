//! The procedure names Brainwire accepts for FalkorDB compatibility.
//!
//! Every name here is read-only. The query authorizer lets a reader call exactly
//! these (and nothing else new), and the parser folds their spelling to the
//! canonical one, because FalkorDB matches procedure names case-insensitively.

/// `algo.*`: analytics over the caller's visible subgraph.
pub const ALGO: &[&str] = &[
    "algo.pageRank",
    "algo.BFS",
    "algo.SPpaths",
    "algo.SSpaths",
    "algo.WCC",
    "algo.betweenness",
    "algo.labelPropagation",
    "algo.HarmonicCentrality",
    "algo.MSF",
    "algo.maxFlow",
    "algo.louvain",
    "algo.nodeSimilarity",
    "algo.triangleCount",
    "algo.kCore",
    "algo.closeness",
    "algo.fastRP",
    "algo.eigenvectorCentrality",
];

/// Catalog and search procedures with FalkorDB names, and Neo4j's vector query and
/// `db.context.query`, which take their arguments from the row like them.
pub const CATALOG: &[&str] = &[
    "db.context.query",
    "db.constraints",
    "db.showConstraints",
    "db.meta.stats",
    "dbms.procedures",
    "dbms.functions",
    "db.idx.fulltext.queryNodes",
    "db.idx.vector.queryNodes",
    "db.index.vector.queryNodes",
];

/// The columns of `db.showIndexes`, which `SHOW INDEXES` reads.
pub const SHOW_INDEXES: &[&str] = &[
    "name",
    "state",
    "entityType",
    "labelsOrTypes",
    "properties",
    "type",
    "populationPercent",
    "options",
    "documents",
    "truncatedDocuments",
];

/// The columns of `SHOW CONSTRAINTS`, as Neo4j names them.
pub const SHOW_CONSTRAINTS: &[&str] = &[
    "id",
    "name",
    "type",
    "entityType",
    "labelsOrTypes",
    "properties",
    "ownedIndex",
    "propertyType",
];

/// True for a canonical FalkorDB-compatible procedure name.
pub fn is_falkor(name: &str) -> bool {
    #[cfg(debug_assertions)]
    if crate::tck::table(name).is_some() {
        return true;
    }
    ALGO.contains(&name) || CATALOG.contains(&name)
}

/// True for the read-only procedures whose arguments may come from the row, so they can stand
/// anywhere in a query.
pub fn takes_rows(name: &str) -> bool {
    is_falkor(name) || name == "db.index.fulltext.queryNodes"
}

/// What an argument has to be; null always is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArgType {
    String,
    Integer,
    /// An integer or a float.
    Number,
    Any,
}
pub type Argument = (&'static str, ArgType);

/// The arguments of a procedure that always takes the same ones, by their Neo4j or FalkorDB
/// names: `CALL name` on its own, without parentheses, reads them from the parameters.
pub fn arguments(name: &str) -> Option<&'static [Argument]> {
    use ArgType::*;
    #[cfg(debug_assertions)]
    if let Some(table) = crate::tck::table(name) {
        return Some(table.arguments);
    }
    Some(match name {
        "db.context.query" => &[("options", Any)],
        "db.createLabel" => &[("newLabel", String)],
        "db.idx.fulltext.queryNodes" => &[("label", String), ("query", String)],
        "db.idx.vector.queryNodes" => &[
            ("label", String),
            ("attribute", String),
            ("k", Integer),
            ("query", Any),
        ],
        "db.index.vector.queryNodes" => &[
            ("indexName", String),
            ("numberOfNearestNeighbours", Integer),
            ("query", Any),
        ],
        _ => return None,
    })
}

/// The canonical spelling of `name` when it matches one of ours ignoring case.
pub fn canonical(name: String) -> String {
    ALGO.iter()
        .chain(CATALOG)
        .find(|known| known.eq_ignore_ascii_case(&name))
        .map_or(name, |known| (*known).to_string())
}
