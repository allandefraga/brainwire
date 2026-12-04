use brainwire_virtual::catalog::{definitions_dir, load_catalog, load_one, read_raw, remove, save};
use brainwire_virtual::mapping::VirtualMapping;

fn mapping() -> VirtualMapping {
    VirtualMapping::from_json(
        r#"{"version":"1","source":{"kind":"ducklake","catalog":"c.db","snapshot":"latest"},
        "nodes":[{"label":"A","table":"a","key":["id"],"properties":{"n":"n"}}]}"#,
    )
    .unwrap()
}

#[test]
fn save_then_load_round_trips() {
    let dir = tempfile::tempdir().unwrap();
    assert!(load_catalog(dir.path()).unwrap().ok.is_empty());
    save(dir.path(), "shop", &mapping()).unwrap();
    assert!(definitions_dir(dir.path()).join("shop.json").exists());
    assert_eq!(
        load_catalog(dir.path()).unwrap().ok,
        vec![("shop".to_string(), mapping())]
    );
    remove(dir.path(), "shop").unwrap();
    assert!(load_catalog(dir.path()).unwrap().ok.is_empty());
    assert!(remove(dir.path(), "shop").is_err());
}

#[test]
fn save_refuses_existing_and_bad_names() {
    let dir = tempfile::tempdir().unwrap();
    save(dir.path(), "shop", &mapping()).unwrap();
    assert!(save(dir.path(), "shop", &mapping()).is_err());
    for bad in ["", "../x", "a/b", "a.b", &"x".repeat(129)] {
        assert!(save(dir.path(), bad, &mapping()).is_err(), "{bad}");
        assert!(remove(dir.path(), bad).is_err(), "{bad}");
    }
}

#[test]
fn save_refuses_an_invalid_mapping() {
    let dir = tempfile::tempdir().unwrap();
    let mut bad = mapping();
    bad.nodes[0].key.clear();
    assert!(save(dir.path(), "bad", &bad).is_err());
    let left: Vec<_> = std::fs::read_dir(definitions_dir(dir.path()))
        .map(|d| d.map(|e| e.unwrap().file_name()).collect())
        .unwrap_or_default();
    assert!(left.is_empty(), "{left:?}");
    assert!(load_catalog(dir.path()).unwrap().ok.is_empty());
}

#[test]
fn one_invalid_definition_does_not_hide_the_valid_ones() {
    let dir = tempfile::tempdir().unwrap();
    save(dir.path(), "shop", &mapping()).unwrap();
    std::fs::write(
        definitions_dir(dir.path()).join("old.json"),
        r#"{"version":"1","unknown_field":true}"#,
    )
    .unwrap();
    let loaded = load_catalog(dir.path()).unwrap();
    assert_eq!(loaded.ok, vec![("shop".to_string(), mapping())]);
    assert_eq!(loaded.invalid.len(), 1);
    assert_eq!(loaded.invalid[0].0, "old");
    assert!(
        loaded.invalid[0].1.contains("unknown_field"),
        "{:?}",
        loaded.invalid
    );
    assert_eq!(load_one(dir.path(), "shop").unwrap(), mapping());
    let error = load_one(dir.path(), "old").unwrap_err().to_string();
    assert!(
        error.contains("old") && error.contains("invalid"),
        "{error}"
    );
    assert!(read_raw(dir.path(), "old")
        .unwrap()
        .contains("unknown_field"));
    assert!(load_one(dir.path(), "nope")
        .unwrap_err()
        .to_string()
        .contains("does not exist"));
}
