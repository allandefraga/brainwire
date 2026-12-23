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
];

/// Catalog and search procedures with FalkorDB names, and Neo4j's vector query,
/// which takes its arguments from the row like them.
pub const CATALOG: &[&str] = &[
    "db.constraints",
    "db.meta.stats",
    "dbms.procedures",
    "dbms.functions",
    "db.idx.fulltext.queryNodes",
    "db.idx.vector.queryNodes",
    "db.index.vector.queryNodes",
];

/// True for a canonical FalkorDB-compatible procedure name.
pub fn is_falkor(name: &str) -> bool {
    ALGO.contains(&name) || CATALOG.contains(&name)
}

/// The canonical spelling of `name` when it matches one of ours ignoring case.
pub fn canonical(name: String) -> String {
    ALGO.iter()
        .chain(CATALOG)
        .find(|known| known.eq_ignore_ascii_case(&name))
        .map_or(name, |known| (*known).to_string())
}
