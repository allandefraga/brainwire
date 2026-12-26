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
    "pi",
    "e",
    "rand",
];

/// Parity functions, evaluated in `exec/eval/fns_parity.rs`, with their `(min, max)` arity.
const EXTRA: &[(&str, usize, usize)] = &[
    ("||", 2, 2),
    ("string.join", 1, 2),
    ("string.matchregex", 2, 2),
    ("string.replaceregex", 3, 3),
    ("tostringlist", 1, 1),
    ("intern", 1, 1),
    ("btrim", 1, 2),
    ("char_length", 1, 1),
    ("character_length", 1, 1),
    ("haslabels", 2, 2),
    ("typeof", 1, 1),
    ("list.sort", 1, 2),
    ("list.dedup", 1, 1),
    ("list.remove", 2, 3),
    ("list.insert", 3, 4),
    ("list.insertlistelements", 3, 4),
    ("pow", 2, 2),
    ("atan2", 2, 2),
    ("sin", 1, 1),
    ("cos", 1, 1),
    ("tan", 1, 1),
    ("cot", 1, 1),
    ("asin", 1, 1),
    ("acos", 1, 1),
    ("atan", 1, 1),
    ("degrees", 1, 1),
    ("radians", 1, 1),
    ("haversin", 1, 1),
    ("log2", 1, 1),
    ("isnan", 1, 1),
    ("randomuuid", 0, 0),
    ("tojson", 1, 1),
    ("indegree", 1, usize::MAX),
    ("outdegree", 1, usize::MAX),
    ("point", 1, 1),
    ("distance", 2, 2),
    ("vecf32", 1, 1),
    ("vec.euclideandistance", 2, 2),
    ("vec.cosinedistance", 2, 2),
    ("vector.similarity.cosine", 2, 2),
    ("vector.similarity.euclidean", 2, 2),
];

pub fn extra(name: &str) -> bool {
    EXTRA.iter().any(|(n, ..)| *n == name)
}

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
    "time",
    "time.transaction",
    "time.statement",
    "time.realtime",
    "time.truncate",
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

/// Every function a query can call by name (the `||` operator is not one), for `dbms.functions`.
pub fn callable() -> impl Iterator<Item = &'static str> {
    SCALAR
        .iter()
        .copied()
        .chain(EXTRA.iter().map(|(n, ..)| *n).filter(|n| *n != "||"))
        .chain(TEMPORAL.iter().copied())
        .chain(crate::ast::AGGREGATES.iter().copied())
}

pub fn known(name: &str) -> bool {
    extra(name)
        || SCALAR.contains(&name)
        || TEMPORAL.contains(&name)
        || crate::ast::AGGREGATES.contains(&name)
}

/// Accepted argument counts `(min, max)` for a known function.
pub fn arity(name: &str) -> (usize, usize) {
    if let Some((_, min, max)) = EXTRA.iter().find(|(n, ..)| *n == name) {
        return (*min, *max);
    }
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

#[cfg(test)]
mod tests {
    use super::*;
    use brainwire_store::db::{Database, Resources, StoreConfig};
    use std::collections::{BTreeMap, BTreeSet};

    /// `dbms.functions` is the registry itself: every name it lists is callable, and every
    /// name `known()` accepts is listed.
    #[test]
    fn dbms_functions_equals_the_callable_registry() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
        let listed: BTreeSet<String> = crate::execute(
            &db,
            "CALL dbms.functions() YIELD name RETURN name",
            &BTreeMap::new(),
        )
        .unwrap()
        .rows
        .iter()
        .map(|r| format!("{:?}", r[0]).split('"').nth(1).unwrap().to_string())
        .collect();
        let callable: BTreeSet<String> = callable().map(String::from).collect();
        assert_eq!(listed, callable);
        for name in &callable {
            assert!(known(name), "{name} is listed but not known");
            let q = format!("RETURN {name}({})", vec!["null"; arity(name).0].join(", "));
            if let Err(e) = crate::execute(&db, &q, &BTreeMap::new()) {
                let m = e.to_string().to_lowercase();
                assert!(
                    !m.contains("unknown function") && !m.contains("unsupported"),
                    "{q}: {m}"
                );
            }
        }
        for extra in EXTRA.iter().map(|(n, ..)| *n).filter(|n| *n != "||") {
            assert!(callable.contains(extra), "{extra}");
        }
    }
}
