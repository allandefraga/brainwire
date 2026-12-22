//! Names of the supported Cypher functions (lowercased).

pub const SCALAR: &[&str] = &[
    "id",
    "elementid",
    "labels",
    "type",
    "properties",
    "keys",
    "startnode",
    "endnode",
    "nodes",
    "relationships",
    "length",
    "size",
    "coalesce",
    "nullif",
    "tolower",
    "toupper",
    "tostring",
    "tointeger",
    "tofloat",
    "toboolean",
    "tobooleanornull",
    "tostringornull",
    "tointegerornull",
    "tofloatornull",
    "tobooleanlist",
    "tointegerlist",
    "tofloatlist",
    "trim",
    "ltrim",
    "rtrim",
    "replace",
    "substring",
    "split",
    "left",
    "right",
    "reverse",
    "abs",
    "ceil",
    "floor",
    "round",
    "sqrt",
    "sign",
    "exp",
    "log",
    "log10",
    "head",
    "last",
    "tail",
    "range",
    "timestamp",
    "exists",
    "isempty",
    "valuetype",
    "lower",
    "upper",
];

/// Temporal constructors and their namespaced helpers (`exec/temporal.rs`).
pub const TEMPORAL: &[&str] = &[
    "date",
    "date.transaction",
    "date.statement",
    "date.realtime",
    "date.truncate",
    "localtime",
    "localtime.transaction",
    "localtime.statement",
    "localtime.realtime",
    "localtime.truncate",
    "localdatetime",
    "localdatetime.transaction",
    "localdatetime.statement",
    "localdatetime.realtime",
    "localdatetime.truncate",
    "datetime",
    "datetime.transaction",
    "datetime.statement",
    "datetime.realtime",
    "datetime.truncate",
    "datetime.fromepoch",
    "datetime.fromepochmillis",
    "duration",
    "duration.between",
    "duration.inmonths",
    "duration.indays",
    "duration.inseconds",
];

fn temporal_arity(name: &str) -> (usize, usize) {
    match name.split_once('.').map(|(_, method)| method) {
        Some("truncate") => (1, 3),
        Some("fromepochmillis") => (1, 1),
        Some("fromepoch" | "between" | "inmonths" | "indays" | "inseconds") => (2, 2),
        None if name == "duration" => (1, 1),
        _ => (0, 1),
    }
}

pub fn known(name: &str) -> bool {
    SCALAR.contains(&name) || TEMPORAL.contains(&name) || crate::ast::AGGREGATES.contains(&name)
}

/// Accepted argument counts `(min, max)` for a known function.
pub fn arity(name: &str) -> (usize, usize) {
    match name {
        "coalesce" => (1, usize::MAX),
        "timestamp" | "rand" | "pi" | "e" => (0, 0),
        "percentilecont" | "percentiledisc" => (2, 2),
        "replace" => (3, 3),
        "substring" | "range" => (2, 3),
        "left" | "right" | "split" | "nullif" => (2, 2),
        "round" => (1, 2),
        _ if TEMPORAL.contains(&name) => temporal_arity(name),
        _ => (1, 1),
    }
}
