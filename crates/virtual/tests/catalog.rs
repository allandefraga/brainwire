use brainwire_virtual::catalog::{definitions_dir, load_all, remove, save};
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
    assert!(load_all(dir.path()).unwrap().is_empty());
    save(dir.path(), "shop", &mapping()).unwrap();
    assert!(definitions_dir(dir.path()).join("shop.json").exists());
    assert_eq!(
        load_all(dir.path()).unwrap(),
        vec![("shop".to_string(), mapping())]
    );
    remove(dir.path(), "shop").unwrap();
    assert!(load_all(dir.path()).unwrap().is_empty());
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
    assert!(load_all(dir.path()).unwrap().is_empty());
}
