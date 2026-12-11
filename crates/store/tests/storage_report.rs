use brainwire_store::db::{directory_bytes, Database, Resources, StoreConfig, COLUMN_FAMILIES};

#[test]
fn the_storage_report_adds_up_and_names_every_family() {
    let parent = tempfile::tempdir().unwrap();
    let path = parent.path().join("graph");
    let resources = Resources::new(StoreConfig::for_tests());
    let mapping = serde_json::from_str(r#"{"version":"1","nodes":[],"edges":[]}"#).unwrap();
    let db = Database::open(&path, &resources).unwrap();
    db.apply_ontology(&mapping).unwrap();
    drop(db);
    // Reopening replays the log into an SST file.
    let db = Database::open(&path, &resources).unwrap();
    let r = db.storage_report().unwrap();
    for name in COLUMN_FAMILIES {
        let f = r.families.iter().find(|f| f.name == name).expect(name);
        assert_eq!(f.levels.len(), 7, "{name}");
        assert!(f.memtable_bytes.is_some() && f.pending_compaction_bytes.is_some());
    }
    let by_level: u64 = r
        .families
        .iter()
        .flat_map(|f| &f.levels)
        .map(|(_, _, bytes)| bytes)
        .sum();
    let files: u64 = r
        .families
        .iter()
        .flat_map(|f| &f.levels)
        .map(|(_, files, _)| files)
        .sum();
    assert!(r.sst_files >= 1, "{r:?}");
    assert_eq!((by_level, files), (r.sst_bytes, r.sst_files));
    assert!(r.newest_sst_unix_ms.is_some());
    assert!(r.directory_bytes >= r.sst_bytes + r.wal_bytes);
    assert_eq!(r.directory_bytes, directory_bytes(&path));
    let (free, total) = (r.volume_free_bytes.unwrap(), r.volume_total_bytes.unwrap());
    assert!(free > 0 && free <= total);
    assert_eq!(directory_bytes(&parent.path().join("missing")), 0);
}
