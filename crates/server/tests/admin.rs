use std::process::Command;

fn command(dir: &tempfile::TempDir) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_brainwire"));
    command.current_dir(dir.path());
    for (key, _) in std::env::vars().filter(|(key, _)| key.starts_with("BRAINWIRE_")) {
        command.env_remove(key);
    }
    command
        .env("BRAINWIRE_SERVER_DATA_DIR", dir.path().join("data"))
        .env("BRAINWIRE_MEMORY_CACHE", "64MiB")
        .env("BRAINWIRE_MEMORY_MEMTABLES", "16MiB");
    command
}

#[test]
fn check_audits_only_the_named_existing_graph() {
    use brainwire_store::db::{Database, Resources, StoreConfig};
    let dir = tempfile::tempdir().unwrap();
    let resources = Resources::new(StoreConfig::for_tests());
    let target = dir.path().join("data/healthy");
    drop(Database::open(&target, &resources).unwrap());
    let corrupt = dir.path().join("data/broken");
    std::fs::create_dir(&corrupt).unwrap();
    std::fs::write(corrupt.join("CURRENT"), b"invalid manifest").unwrap();

    let checked = command(&dir)
        .args(["db", "check", "healthy", "--json"])
        .env("BRAINWIRE_SERVER_RELATIONSHIP_INDEXES", "true")
        .output()
        .unwrap();
    assert!(checked.status.success(), "{checked:?}");
    assert!(!dir.path().join("data/default").exists());
    assert!(!Database::open(&target, &resources)
        .unwrap()
        .has_relationship_index_format());
    // Listed without the damaged one, and never as if nothing were wrong.
    let listed = command(&dir).args(["db", "list"]).output().unwrap();
    assert!(!listed.status.success());
    assert!(String::from_utf8_lossy(&listed.stdout).contains("healthy"));
    assert!(String::from_utf8_lossy(&listed.stderr).contains("damaged, not listed: broken"));
}

#[test]
fn db_check_audits_fulltext_indexes() {
    use brainwire_store::db::{Database, Resources, StoreConfig};
    let dir = tempfile::tempdir().unwrap();
    let resources = Resources::new(StoreConfig::for_tests());
    let db = Database::open(&dir.path().join("data/tickets"), &resources).unwrap();
    let mapping = serde_json::from_str(
        r#"{"version":"1","nodes":[{"label":"Ticket","properties":["title"],"fulltext_fields":["title"]}]}"#,
    )
    .unwrap();
    let catalog = db.apply_ontology(&mapping).unwrap();
    let mut txn = db.begin();
    let props = [(
        "title".to_string(),
        brainwire_core::value::Value::Str("deploy failed".into()),
    )]
    .into();
    brainwire_store::graph::merge_node(&mut txn, &catalog, "Ticket", "t1", &props).unwrap();
    txn.commit().unwrap();
    db.build_pending_indexes().unwrap();
    drop(db);

    let checked = command(&dir)
        .args(["db", "check", "tickets", "--json"])
        .output()
        .unwrap();
    assert!(checked.status.success(), "{checked:?}");
    let checked: serde_json::Value = serde_json::from_slice(&checked.stdout).unwrap();
    assert_eq!(checked["fulltext_indexes"], 1);
}

#[test]
fn check_refuses_missing_invalid_and_corrupt_targets_without_creating_graphs() {
    let dir = tempfile::tempdir().unwrap();
    for name in ["missing", "..", "/absolute"] {
        let checked = command(&dir)
            .args(["db", "check", name, "--json"])
            .output()
            .unwrap();
        assert!(!checked.status.success(), "{name}: {checked:?}");
        assert!(
            !dir.path().join("data").exists(),
            "audit created a data directory"
        );
    }
    let corrupt = dir.path().join("data/broken");
    std::fs::create_dir_all(&corrupt).unwrap();
    std::fs::write(corrupt.join("CURRENT"), b"invalid manifest").unwrap();
    let checked = command(&dir)
        .args(["db", "check", "broken", "--json"])
        .output()
        .unwrap();
    assert!(!checked.status.success());
    assert!(String::from_utf8_lossy(&checked.stderr).contains("broken"));
    assert!(!dir.path().join("data/default").exists());
}

#[test]
fn check_respects_target_locks_cluster_guard_and_directory_boundaries() {
    use brainwire_store::db::{Database, Resources, StoreConfig};
    let dir = tempfile::tempdir().unwrap();
    let resources = Resources::new(StoreConfig::for_tests());
    let target = dir.path().join("data/healthy");
    drop(Database::open(&target, &resources).unwrap());
    let busy = Database::open(&dir.path().join("data/busy"), &resources).unwrap();
    let checked = command(&dir)
        .args(["db", "check", "healthy"])
        .output()
        .unwrap();
    assert!(checked.status.success(), "{checked:?}");
    drop(busy);
    let locked = Database::open(&target, &resources).unwrap();
    let checked = command(&dir)
        .args(["db", "check", "healthy"])
        .output()
        .unwrap();
    assert!(
        !checked.status.success(),
        "audit must take the target's exclusive lock"
    );
    drop(locked);
    std::fs::write(dir.path().join("data/.brainwire-cluster.json"), b"{}").unwrap();
    let checked = command(&dir)
        .args(["db", "check", "healthy"])
        .output()
        .unwrap();
    assert!(!checked.status.success());
    assert!(String::from_utf8_lossy(&checked.stderr).contains("cluster stores"));
    std::fs::remove_file(dir.path().join("data/.brainwire-cluster.json")).unwrap();
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(&target, dir.path().join("data/alias")).unwrap();
        let checked = command(&dir)
            .args(["db", "check", "alias"])
            .output()
            .unwrap();
        assert!(
            !checked.status.success(),
            "audit must reject a graph-directory symlink"
        );
    }
    assert!(!dir.path().join("data/default").exists());
}

#[test]
fn create_list_and_apply_ontology_survive_process_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let ontology = dir.path().join("schema.json");
    std::fs::write(
        &ontology,
        include_str!("../../core/tests/fixtures/graph_mapping.json"),
    )
    .unwrap();
    let created = command(&dir)
        .args(["db", "create", "research", "--ontology", "schema.json"])
        .output()
        .unwrap();
    assert!(created.status.success(), "{:?}", created);
    assert!(dir.path().join("data/research/CURRENT").is_file());
    let listed = command(&dir).args(["db", "list"]).output().unwrap();
    assert!(listed.status.success(), "{:?}", listed);
    assert_eq!(
        String::from_utf8(listed.stdout).unwrap(),
        "default\nresearch\n"
    );
    let query = command(&dir)
        .args([
            "cypher",
            "--database",
            "data/research",
            "--query",
            "CREATE (c:Customer {entity_id:'synthetic-1', name:'Ada'}) RETURN c.name",
        ])
        .output()
        .unwrap();
    assert!(query.status.success(), "{:?}", query);
    let stats = command(&dir)
        .args(["db", "stats", "research"])
        .output()
        .unwrap();
    assert!(stats.status.success(), "{:?}", stats);
    assert_eq!(
        String::from_utf8(stats.stdout).unwrap(),
        "database=research nodes=1 edges=0\n"
    );
    let json_stats = command(&dir)
        .args(["db", "stats", "research", "--json"])
        .output()
        .unwrap();
    assert!(json_stats.status.success(), "{:?}", json_stats);
    let value: serde_json::Value = serde_json::from_slice(&json_stats.stdout).unwrap();
    assert_eq!(
        value,
        serde_json::json!({"database":"research","nodes":1,"edges":0})
    );
    let schema = command(&dir)
        .args(["db", "schema", "research", "--json"])
        .output()
        .unwrap();
    assert!(schema.status.success(), "{:?}", schema);
    let schema: serde_json::Value = serde_json::from_slice(&schema.stdout).unwrap();
    assert_eq!(schema["database"], "research");
    assert_eq!(schema["catalog"]["version"], 1);
    assert_eq!(schema["catalog"]["node_types"][0]["label"], "Customer");
    assert_eq!(schema["secondary_index_status"], "scalar_equality_ready");
    assert_eq!(schema["secondary_index_scope"], "node");
    assert_eq!(schema["temporal_history_status"], "not_implemented");
    assert_eq!(schema["maintenance_status"], "not_implemented");
    let metrics = command(&dir)
        .args(["db", "metrics", "research", "--json"])
        .output()
        .unwrap();
    assert!(metrics.status.success(), "{:?}", metrics);
    let metrics: serde_json::Value = serde_json::from_slice(&metrics.stdout).unwrap();
    assert_eq!(metrics["kind"], "rocksdb_estimates");
    assert!(metrics["column_families"]["node"]["estimated_keys"].is_number());
    let applied = command(&dir)
        .args(["db", "apply-ontology", "research", "schema.json"])
        .output()
        .unwrap();
    assert!(applied.status.success(), "{:?}", applied);
    let revised = command(&dir)
        .args(["db", "schema", "research", "--json"])
        .output()
        .unwrap();
    assert!(revised.status.success(), "{:?}", revised);
    let revised: serde_json::Value = serde_json::from_slice(&revised.stdout).unwrap();
    assert_eq!(revised["catalog"]["version"], 2);
    assert_eq!(
        revised["catalog"]["node_types"][0]["id"],
        schema["catalog"]["node_types"][0]["id"]
    );
    assert_eq!(
        revised["catalog"]["node_types"][0]["columns"],
        schema["catalog"]["node_types"][0]["columns"]
    );
    let reopened = command(&dir)
        .args([
            "cypher",
            "--database",
            "data/research",
            "--query",
            "MATCH (c:Customer {entity_id:'synthetic-1'}) RETURN c.name",
        ])
        .output()
        .unwrap();
    assert!(reopened.status.success(), "{:?}", reopened);
    assert!(String::from_utf8_lossy(&reopened.stdout).contains("Ada"));
}

#[test]
fn applying_an_ontology_without_a_previous_label_preserves_existing_graph_data() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("schema.json"),
        include_str!("../../core/tests/fixtures/graph_mapping.json"),
    )
    .unwrap();
    let created = command(&dir)
        .args(["db", "create", "research", "--ontology", "schema.json"])
        .output()
        .unwrap();
    assert!(created.status.success(), "{created:?}");
    let written = command(&dir)
        .args([
            "cypher",
            "--database",
            "data/research",
            "--query",
            "CREATE (c:Customer {entity_id:'ticket-history-1', name:'Retained'}) RETURN c.name",
        ])
        .output()
        .unwrap();
    assert!(written.status.success(), "{written:?}");
    std::fs::write(
        dir.path().join("empty.json"),
        r#"{"version":"2","nodes":[]}"#,
    )
    .unwrap();
    let applied = command(&dir)
        .args(["db", "apply-ontology", "research", "empty.json"])
        .output()
        .unwrap();
    assert!(applied.status.success(), "{applied:?}");
    let schema = command(&dir)
        .args(["db", "schema", "research", "--json"])
        .output()
        .unwrap();
    assert!(schema.status.success(), "{schema:?}");
    let catalog: serde_json::Value = serde_json::from_slice(&schema.stdout).unwrap();
    assert_eq!(catalog["catalog"]["node_types"][0]["label"], "Customer");
    let stats = command(&dir)
        .args(["db", "stats", "research", "--json"])
        .output()
        .unwrap();
    assert!(stats.status.success(), "{stats:?}");
    let stats: serde_json::Value = serde_json::from_slice(&stats.stdout).unwrap();
    assert_eq!(stats["nodes"], 1);
}

#[test]
fn a_dry_run_lists_what_an_ontology_changes_and_writes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let ontology = |file: &str, text: &str| std::fs::write(dir.path().join(file), text).unwrap();
    ontology(
        "one.json",
        r#"{"version":"1","nodes":[{"label":"Customer","properties":["name","city"],
            "indexed_fields":["name"]}]}"#,
    );
    ontology(
        "two.json",
        r#"{"version":"2","nodes":[
            {"label":"Customer","properties":["name","city","email"],"indexed_fields":["email"],
             "description":"Someone who buys"},
            {"label":"Order","properties":["total"]}],
            "edges":[{"type":"PLACED","from":{"label":"Customer"},"to":{"label":"Order"}}]}"#,
    );
    ontology(
        "wrong.json",
        r#"{"version":"3","nodes":[],"edges":[{"type":"X","from":{"label":"A"},"to":{"label":"B"}}]}"#,
    );
    let run = |args: &[&str]| {
        let out = command(&dir).args(args).output().unwrap();
        let text = String::from_utf8(out.stdout).unwrap();
        (out.status.success(), text)
    };
    let schema = || run(&["db", "schema", "research", "--json"]).1;
    let plan = |file| run(&["db", "apply-ontology", "research", file, "--dry-run"]);
    assert!(run(&["db", "create", "research", "--ontology", "one.json"]).0);
    let before = schema();
    assert_eq!(
        plan("one.json"),
        (
            true,
            "0 change(s) to research; nothing was written\n".into()
        )
    );
    assert_eq!(
        plan("two.json"),
        (
            true,
            "\
+ Customer: property email
+ Customer: index on email
+ Customer: description \"Someone who buys\"
- Customer: index on name
+ label Order
+ Order: property total
+ relationship type PLACED
+ PLACED: (Customer)-->(Order)
8 change(s) to research; nothing was written
"
            .into()
        )
    );
    assert!(!plan("wrong.json").0);
    assert_eq!(schema(), before);
    assert!(run(&["db", "apply-ontology", "research", "two.json"]).0);
    assert_eq!(
        plan("two.json"),
        (
            true,
            "0 change(s) to research; nothing was written\n".into()
        )
    );
}

#[test]
fn overview_reports_multiple_independent_graphs() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("schema.json"),
        include_str!("../../core/tests/fixtures/graph_mapping.json"),
    )
    .unwrap();
    for name in ["tickets", "knowledge"] {
        let created = command(&dir)
            .args(["db", "create", name, "--ontology", "schema.json"])
            .output()
            .unwrap();
        assert!(created.status.success(), "{created:?}");
    }
    let written = command(&dir)
        .args([
            "cypher",
            "--database",
            "data/tickets",
            "--query",
            "CREATE (c:Customer {entity_id:'ticket-1', name:'Only tickets'}) RETURN c.name",
        ])
        .output()
        .unwrap();
    assert!(written.status.success(), "{written:?}");
    let output = command(&dir)
        .args(["db", "overview", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let graphs = value["graphs"].as_array().unwrap();
    assert_eq!(graphs.len(), 3); // Includes the configured default graph.
    assert_eq!(graphs[0]["name"], "default");
    assert_eq!(graphs[0]["ontology_version"], serde_json::Value::Null);
    assert_eq!(graphs[1]["name"], "knowledge");
    assert_eq!(graphs[1]["nodes"], 0);
    assert_eq!(graphs[1]["ontology_version"], 1);
    assert_eq!(graphs[2]["name"], "tickets");
    assert_eq!(graphs[2]["nodes"], 1);
    assert_eq!(graphs[2]["ontology_version"], 1);
    assert_eq!(graphs[2]["count_kind"], "exact");
    let fast = command(&dir)
        .args(["db", "overview", "--estimated", "--json"])
        .output()
        .unwrap();
    assert!(fast.status.success(), "{fast:?}");
    let fast: serde_json::Value = serde_json::from_slice(&fast.stdout).unwrap();
    assert_eq!(fast["graphs"][2]["count_kind"], "rocksdb_estimate");
    assert!(fast["graphs"][2]["nodes"].is_number());
    let snapshot = command(&dir)
        .args([
            "shell",
            "--overview",
            "--snapshot",
            "--graph",
            "tickets",
            "--width",
            "100",
            "--height",
            "24",
        ])
        .output()
        .unwrap();
    assert!(snapshot.status.success(), "{snapshot:?}");
    let screen = String::from_utf8(snapshot.stdout).unwrap();
    assert!(screen.contains("real data"));
    assert!(screen.contains("Nodes: 1"));
    assert!(screen.contains("Selected graph"));
    let fast_snapshot = command(&dir)
        .args(["shell", "--overview", "--estimated", "--snapshot"])
        .output()
        .unwrap();
    assert!(fast_snapshot.status.success(), "{fast_snapshot:?}");
    assert!(String::from_utf8_lossy(&fast_snapshot.stdout).contains("RocksDB estimates"));
    let missing = command(&dir)
        .args(["shell", "--overview", "--snapshot", "--graph", "missing"])
        .output()
        .unwrap();
    assert!(!missing.status.success());
    assert!(String::from_utf8_lossy(&missing.stderr).contains("does not exist"));
    for view in ["memory", "disk", "query"] {
        let screen = command(&dir)
            .args([
                "shell",
                "--overview",
                "--snapshot",
                "--view",
                view,
                "--width",
                "80",
                "--height",
                "24",
            ])
            .output()
            .unwrap();
        assert!(screen.status.success(), "{screen:?}");
        let text = String::from_utf8_lossy(&screen.stdout);
        assert!(text.contains(match view {
            "memory" => "not reserved RAM",
            "disk" => "memtables",
            _ => "Python -> Bolt",
        }));
    }
    assert_eq!(graphs[2]["secondary_index_status"], "scalar_equality_ready");
    assert_eq!(graphs[2]["secondary_index_scope"], "node");
    assert_eq!(graphs[2]["cache_budget_bytes"], 64 << 20);
    assert_eq!(graphs[2]["query_budget_enforced"], false);
    assert_eq!(graphs[2]["query_allocation_guard_enforced"], true);
    assert!(graphs[2]["storage"]["idx"]["memtable_bytes"].is_number());
    let checked = command(&dir)
        .args(["db", "check", "tickets", "--json"])
        .output()
        .unwrap();
    assert!(checked.status.success(), "{checked:?}");
    let checked: serde_json::Value = serde_json::from_slice(&checked.stdout).unwrap();
    assert_eq!(checked["scalar_indexes"], "checked_active_declarations");
}

#[test]
fn ontology_view_reads_real_catalog_signatures_properties_and_empty_graphs() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("schema.json"),
        include_str!("../../core/tests/fixtures/graph_mapping.json"),
    )
    .unwrap();
    let created = command(&dir)
        .args(["db", "create", "ontology", "--ontology", "schema.json"])
        .output()
        .unwrap();
    assert!(created.status.success(), "{created:?}");
    for (lang, width) in [("en", "160"), ("pt-BR", "160"), ("en", "80")] {
        let output = command(&dir)
            .args([
                "shell",
                "--overview",
                "--snapshot",
                "--graph",
                "ontology",
                "--view",
                "ontology",
                "--lang",
                lang,
                "--width",
                width,
                "--height",
                "40",
            ])
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        let text = String::from_utf8(output.stdout).unwrap();
        for expected in ["Customer", "Company", "Segment", "WORKS_AT", "IN_SEGMENT"] {
            assert!(text.contains(expected), "missing {expected}: {text}");
        }
        assert!(!text.contains("Only tickets")); // Types, never instance data.
        if width == "160" {
            assert!(text.contains("email"), "{text}");
            assert!(text.contains("entity_id"), "{text}");
        }
        assert!(text.contains(if lang == "en" {
            "offline schema"
        } else {
            "esquema offline"
        }));
    }
    let empty = command(&dir)
        .args([
            "shell",
            "--overview",
            "--snapshot",
            "--graph",
            "default",
            "--view",
            "ontology",
        ])
        .output()
        .unwrap();
    assert!(empty.status.success(), "{empty:?}");
    assert!(!String::from_utf8_lossy(&empty.stdout).contains("Customer"));
    assert!(String::from_utf8_lossy(&empty.stdout).contains("no declared node indexes"));
    let after = command(&dir)
        .args(["db", "stats", "ontology", "--json"])
        .output()
        .unwrap();
    let stats: serde_json::Value = serde_json::from_slice(&after.stdout).unwrap();
    assert_eq!(stats["nodes"], 0);
    assert_eq!(stats["edges"], 0);
}

#[test]
fn invalid_name_never_escapes_configured_data_directory() {
    let dir = tempfile::tempdir().unwrap();
    let result = command(&dir)
        .args(["db", "create", "../escape"])
        .output()
        .unwrap();
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("invalid database name"));
    assert!(!dir.path().join("escape").exists());
}

#[test]
fn invalid_ontology_does_not_create_database() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("bad.json"), "not json").unwrap();
    let result = command(&dir)
        .args(["db", "create", "research", "--ontology", "bad.json"])
        .output()
        .unwrap();
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("invalid ontology"));
    assert!(!dir.path().join("data/research").exists());
}

#[test]
fn file_inventory_classifies_actual_engine_files_and_bounds_output() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("schema.json"),
        include_str!("../../core/tests/fixtures/graph_mapping.json"),
    )
    .unwrap();
    let created = command(&dir)
        .args(["db", "create", "files-test", "--ontology", "schema.json"])
        .output()
        .unwrap();
    assert!(created.status.success(), "{created:?}");
    #[cfg(unix)]
    std::os::unix::fs::symlink(
        "/nonexistent-brainwire-fixture",
        dir.path().join("data/files-test/external-link"),
    )
    .unwrap();
    let inspected = command(&dir)
        .args(["db", "files", "files-test", "--json"])
        .output()
        .unwrap();
    assert!(inspected.status.success(), "{inspected:?}");
    let result: serde_json::Value = serde_json::from_slice(&inspected.stdout).unwrap();
    let files = result["files"].as_array().unwrap();
    assert!(files
        .iter()
        .any(|f| f["name"] == "CURRENT" && f["kind"] == "pointer"));
    assert!(files.iter().any(|f| f["kind"] == "manifest"));
    assert!(files.iter().any(|f| f["kind"] == "lock"));
    assert!(files
        .iter()
        .all(|f| f["name"].as_str().unwrap().find('/').is_none()));
    assert!(files.iter().any(|f| f["kind"] == "sst"
        && f["state"] == "live_sst_metadata"
        && f["column_family"].is_string()
        && f["level"].is_number()
        && f["entries"].is_number()));
    #[cfg(unix)]
    assert!(files.iter().any(|f| f["name"] == "external-link"
        && f["kind"] == "symlink"
        && f["state"] == "not_followed"));
    let bounded = command(&dir)
        .args(["db", "files", "files-test", "--limit", "1", "--json"])
        .output()
        .unwrap();
    assert!(bounded.status.success());
    let bounded: serde_json::Value = serde_json::from_slice(&bounded.stdout).unwrap();
    assert_eq!(bounded["files"].as_array().unwrap().len(), 1);
    assert_eq!(bounded["truncated"], true);
}

#[test]
fn checkpoint_cli_refuses_overwrite_and_reopens_independent_graph() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("schema.json"),
        include_str!("../../core/tests/fixtures/graph_mapping.json"),
    )
    .unwrap();
    let created = command(&dir)
        .args(["db", "create", "backup-source", "--ontology", "schema.json"])
        .output()
        .unwrap();
    assert!(created.status.success());
    let inserted = command(&dir)
        .args([
            "cypher",
            "--database",
            "data/backup-source",
            "--query",
            "CREATE (c:Customer {entity_id:'one',email:'backup@example.test'})",
        ])
        .output()
        .unwrap();
    assert!(inserted.status.success());
    let checkpoint = command(&dir)
        .args([
            "db",
            "checkpoint",
            "backup-source",
            "--destination",
            "saved-graph",
        ])
        .output()
        .unwrap();
    assert!(checkpoint.status.success(), "{checkpoint:?}");
    let repeated = command(&dir)
        .args([
            "db",
            "checkpoint",
            "backup-source",
            "--destination",
            "saved-graph",
        ])
        .output()
        .unwrap();
    assert!(!repeated.status.success());
    let reopened = command(&dir)
        .args([
            "cypher",
            "--database",
            "saved-graph",
            "--query",
            "MATCH (c:Customer) WHERE c.email='backup@example.test' RETURN c.entity_id",
        ])
        .output()
        .unwrap();
    assert!(reopened.status.success());
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&reopened.stdout).unwrap()["rows"],
        serde_json::json!([["one"]])
    );
}

#[test]
fn acl_verify_tells_its_outcomes_apart_by_exit_code() {
    use brainwire_store::db::{Database, Resources, StoreConfig};
    let dir = tempfile::tempdir().unwrap();
    let resources = Resources::new(StoreConfig::for_tests());
    let db = Database::open(&dir.path().join("data/tickets"), &resources).unwrap();
    let mapping = r#"{"version":"1","nodes":[{"label":"Ticket","properties":["title"]}]}"#;
    db.apply_ontology(&serde_json::from_str(mapping).unwrap())
        .unwrap();
    // Without an ACL, so hidden from every restricted reader.
    let create = "CREATE (:Ticket {entity_id: 'private-key', title: 'private title'})";
    brainwire_cypher::execute(&db, create, &Default::default()).unwrap();
    let policy = dir.path().join("policy.json");
    let token = "c".repeat(64);
    let login = serde_json::json!({"id": "ana", "token_sha256": token, "graphs": {"tickets": "read"},
        "instance_admin": false, "node_visibility": {"principals": ["ana"]}});
    std::fs::write(
        &policy,
        serde_json::json!({ "principals": [login] }).to_string(),
    )
    .unwrap();
    std::fs::write(dir.path().join("q.cypher"), "RETURN 1;").unwrap();
    let verify = |more: &[&str]| {
        let output = command(&dir)
            .args(["acl", "verify", "tickets", "--as", "ana"])
            .args(more)
            .env("BRAINWIRE_SERVER_AUTH_FILE", &policy)
            .output()
            .unwrap();
        let text = [&output.stdout[..], &output.stderr[..]].concat();
        let text = String::from_utf8(text).unwrap();
        assert!(
            !text.contains("private") && !text.contains(&token),
            "{text}"
        );
        (output.status.code().unwrap(), text)
    };
    let (code, text) = verify(&[]);
    assert!(code == 1 && text.contains("error:"), "{text}");
    drop(db);
    let (code, text) = verify(&["--json"]);
    let report: serde_json::Value = serde_json::from_str(&text).unwrap();
    assert!(code == 0 && report["different"] == 0, "{text}");
    assert!(report["sensitive"].as_u64().unwrap() > 0, "{text}");
    let (code, text) = verify(&["--queries", "q.cypher"]);
    assert!(code == 4 && text.contains("NOTHING WAS TESTED"), "{text}");
}
