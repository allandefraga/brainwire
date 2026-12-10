use brainwire_core::value::Value;
use brainwire_cypher::{execute, Out};
use brainwire_store::db::{Database, Resources, StoreConfig};
use std::collections::BTreeMap;

#[test]
fn infinities_and_nan_print_as_cypher_spells_them() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    let rows = execute(
        &db,
        "RETURN toString(1/0.0), toString(-1/0.0), toString(0/0.0), 'x' + 1/0.0, toString(1.0)",
        &BTreeMap::new(),
    )
    .unwrap()
    .rows;
    let s = |t: &str| Out::Value(Value::Str(t.into()));
    assert_eq!(
        rows,
        vec![vec![
            s("Infinity"),
            s("-Infinity"),
            s("NaN"),
            s("xInfinity"),
            s("1.0")
        ]]
    );
}
