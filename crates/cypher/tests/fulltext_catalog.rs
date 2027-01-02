use std::collections::BTreeMap;

use brainwire_core::fulltext::Analyzer;
use brainwire_core::schema::{FulltextIndex, FulltextState, GraphMapping};
use brainwire_cypher::{execute, QueryAccess, QueryTransaction};
use brainwire_store::db::{Database, Resources, StoreConfig};
use brainwire_store::txn::Cf;

fn mapping(ticket: &str) -> GraphMapping {
    serde_json::from_str(&format!(
        r#"{{"version":"1","nodes":[{ticket},{{"label":"Agent","properties":["name"]}}]}}"#
    ))
    .unwrap()
}

const TICKET: &str = r#"{"label":"Ticket","properties":["title","body"]}"#;

fn open() -> (tempfile::TempDir, Database) {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(dir.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
    db.apply_ontology(&mapping(TICKET)).unwrap();
    (dir, db)
}

fn run(db: &Database, query: &str) {
    execute(db, query, &BTreeMap::new()).unwrap_or_else(|e| panic!("{query}: {e}"));
}

fn refusal(db: &Database, query: &str) -> String {
    match execute(db, query, &BTreeMap::new()) {
        Ok(_) => panic!("{query} was accepted"),
        Err(error) => error.to_string(),
    }
}

fn fulltext(db: &Database, label: &str) -> Vec<FulltextIndex> {
    db.catalog()
        .unwrap()
        .unwrap()
        .node_type(label)
        .unwrap()
        .fulltext
        .clone()
}

fn job(db: &Database, tag: &str, id: u32) -> bool {
    let key = [tag.as_bytes(), &id.to_be_bytes()].concat();
    db.begin().get(Cf::Meta, &key).unwrap().is_some()
}

fn index(
    id: u32,
    name: &str,
    fields: &[&str],
    analyzer: Analyzer,
    ontology: bool,
) -> FulltextIndex {
    FulltextIndex {
        id,
        name: name.into(),
        fields: fields.iter().map(|f| f.to_string()).collect(),
        analyzer,
        state: FulltextState::Populating,
        ontology,
    }
}

#[test]
fn ddl_declares_a_populating_index_with_the_default_analyzer() {
    let (_dir, db) = open();
    run(
        &db,
        "CREATE FULLTEXT INDEX tickets FOR (t:Ticket) ON EACH [t.title, t.body]",
    );
    assert_eq!(
        fulltext(&db, "Ticket"),
        vec![index(
            0,
            "tickets",
            &["title", "body"],
            Analyzer::StandardFolding,
            false
        )]
    );
    assert!(job(&db, "fulltext-build/", 0));

    run(
        &db,
        "CREATE FULLTEXT INDEX plain FOR (t:Ticket) ON EACH [t.title] \
         OPTIONS {indexProvider: 'fulltext-1.0', \
         indexConfig: {`fulltext.analyzer`: 'standard-no-stop-words', \
         `fulltext.eventually_consistent`: false}}",
    );
    assert_eq!(
        fulltext(&db, "Ticket")[1],
        index(1, "plain", &["title"], Analyzer::StandardNoStopWords, false)
    );

    let before = db.catalog().unwrap().unwrap();
    run(
        &db,
        "CREATE FULLTEXT INDEX tickets IF NOT EXISTS FOR (a:Agent) ON EACH [a.name]",
    );
    assert_eq!(db.catalog().unwrap().unwrap(), before);
}

#[test]
fn ddl_refusals_are_stable() {
    let (_dir, db) = open();
    run(&db, "CREATE INDEX by_body FOR (t:Ticket) ON (t.body)");
    let fields: Vec<String> = (0..17).map(|i| format!("t.f{i}")).collect();
    let many = format!(
        "CREATE FULLTEXT INDEX x FOR (t:Ticket) ON EACH [{}]",
        fields.join(", ")
    );
    for (query, message) in [
        (
            "CREATE FULLTEXT INDEX x FOR (t:Ticket|Agent) ON EACH [t.title]",
            "full-text indexes on several labels are not supported",
        ),
        (
            "CREATE FULLTEXT INDEX x FOR ()-[r:T]-() ON EACH [r.title]",
            "full-text indexes on relationships are not supported",
        ),
        (
            "CREATE FULLTEXT INDEX x FOR (t:Ticket) ON EACH [t.acl_allow]",
            "property acl_allow is reserved",
        ),
        (
            "CREATE FULLTEXT INDEX x FOR (t:Ticket) ON EACH [t.entity_id]",
            "entity_id cannot be in a full-text index",
        ),
        (
            many.as_str(),
            "a full-text index covers at most 16 properties",
        ),
        (
            "CREATE FULLTEXT INDEX x FOR (t:Ticket) ON EACH [t.title, t.title]",
            "duplicate property title in a full-text index",
        ),
        (
            "CREATE FULLTEXT INDEX x FOR (t:Ticket) ON EACH [t.title] \
             OPTIONS {indexConfig: {`fulltext.eventually_consistent`: true}}",
            "fulltext.eventually_consistent is not supported; full-text indexes are consistent at commit",
        ),
        (
            "CREATE FULLTEXT INDEX x FOR (t:Ticket) ON EACH [t.title] \
             OPTIONS {indexConfig: {`fulltext.eventually_consistent`: 'no'}}",
            "fulltext.eventually_consistent must be a boolean",
        ),
        (
            "CREATE FULLTEXT INDEX x FOR (a)-[r:T]-(b) ON EACH [r.title]",
            "full-text indexes on relationships are not supported",
        ),
        (
            "CREATE FULLTEXT INDEX x FOR (t:Ticket) ON EACH [t.title] \
             OPTIONS {indexConfig: {`fulltext.analyzer`: 'english'}}",
            "unknown full-text analyzer english; available: standard-folding, standard-no-stop-words, standard-emoji",
        ),
        (
            "CREATE FULLTEXT INDEX by_body FOR (t:Ticket) ON EACH [t.title]",
            "an index named by_body already exists",
        ),
        (
            "CALL db.index.fulltext.createNodeIndex('x', ['Ticket'], ['title'])",
            "db.index.fulltext.createNodeIndex is not supported; use CREATE FULLTEXT INDEX <name> FOR (n:Label) ON EACH [n.property]",
        ),
        (
            "CALL db.index.fulltext.createRelationshipIndex('x', ['T'], ['p'])",
            "full-text indexes on relationships are not supported",
        ),
        (
            "CALL db.index.fulltext.queryRelationships('x', 'a')",
            "full-text indexes on relationships are not supported",
        ),
    ] {
        let error = refusal(&db, query);
        assert!(error.contains(message), "{query}: {error}");
    }

    // A scalar index cannot take a full-text name either.
    run(
        &db,
        "CREATE FULLTEXT INDEX words FOR (t:Ticket) ON EACH [t.title]",
    );
    let error = refusal(&db, "CREATE INDEX words FOR (t:Ticket) ON (t.title)");
    assert!(
        error.ends_with("an index named words already exists"),
        "{error}"
    );

    for i in 1..32 {
        run(
            &db,
            &format!("CREATE FULLTEXT INDEX words{i} FOR (t:Ticket) ON EACH [t.title]"),
        );
    }
    let error = refusal(
        &db,
        "CREATE FULLTEXT INDEX words32 FOR (t:Ticket) ON EACH [t.title]",
    );
    assert!(
        error.ends_with("a graph has at most 32 full-text indexes"),
        "{error}"
    );

    let ddl = "CREATE FULLTEXT INDEX y FOR (t:Ticket) ON EACH [t.body]";
    for (write, instance_admin) in [(false, false), (true, false), (false, true)] {
        let mut tx = QueryTransaction::begin(&db).unwrap();
        let error = tx
            .run_with_access(
                ddl,
                &BTreeMap::new(),
                QueryAccess {
                    write,
                    instance_admin,
                },
            )
            .unwrap_err()
            .to_string();
        assert!(
            error
                .ends_with("catalog changes require graph write and instance administrator access"),
            "{error}"
        );
    }
    let mut tx = QueryTransaction::begin(&db).unwrap().with_replicated_ids();
    let error = tx.run(ddl, &BTreeMap::new()).unwrap_err().to_string();
    assert!(
        error.contains("full-text indexes are not supported on cluster graphs yet"),
        "{error}"
    );
    assert!(
        error.ends_with("catalog changes are not replicated; apply them to a standalone server"),
        "{error}"
    );
}

#[test]
fn drop_frees_the_name_and_reuses_the_id_only_after_cleanup() {
    let (_dir, db) = open();
    run(
        &db,
        "CREATE FULLTEXT INDEX tickets FOR (t:Ticket) ON EACH [t.title]",
    );
    run(&db, "DROP INDEX tickets");
    assert!(fulltext(&db, "Ticket").is_empty());
    assert!(job(&db, "fulltext-drop/", 0));
    assert!(!job(&db, "fulltext-build/", 0));
    run(&db, "DROP INDEX tickets IF EXISTS");
    assert!(refusal(&db, "DROP INDEX tickets").ends_with("no index named tickets"));

    run(
        &db,
        "CREATE FULLTEXT INDEX tickets FOR (t:Ticket) ON EACH [t.body]",
    );
    assert_eq!(
        fulltext(&db, "Ticket"),
        vec![index(
            1,
            "tickets",
            &["body"],
            Analyzer::StandardFolding,
            false
        )]
    );
    // Once the drop job has removed id 0's keys, the id is free again.
    db.build_pending_indexes().unwrap();
    assert!(!job(&db, "fulltext-drop/", 0));
    run(
        &db,
        "CREATE FULLTEXT INDEX titles FOR (t:Ticket) ON EACH [t.title]",
    );
    assert_eq!(fulltext(&db, "Ticket")[1].id, 0);
}

#[test]
fn drop_property_is_refused_while_covered() {
    let (_dir, db) = open();
    run(
        &db,
        "CREATE FULLTEXT INDEX tickets FOR (t:Ticket) ON EACH [t.title, t.body]",
    );
    let error = refusal(&db, "CALL db.dropProperty('Ticket', 'body')");
    assert!(
        error.ends_with("drop index tickets before dropping Ticket.body"),
        "{error}"
    );
    run(&db, "DROP INDEX tickets");
    run(&db, "CALL db.dropProperty('Ticket', 'body')");
}

#[test]
fn ontology_fulltext_fields_reconcile() {
    let (_dir, db) = open();
    let declared = |fields: &str| {
        mapping(&format!(
            r#"{{"label":"Ticket","properties":["title","body"],"fulltext_fields":{fields}}}"#
        ))
    };
    db.apply_ontology(&declared(r#"["title","body"]"#)).unwrap();
    let first = index(
        0,
        "fulltext_Ticket",
        &["title", "body"],
        Analyzer::StandardFolding,
        true,
    );
    assert_eq!(fulltext(&db, "Ticket"), vec![first.clone()]);
    assert!(job(&db, "fulltext-build/", 0));

    db.apply_ontology(&declared(r#"["title","body"]"#)).unwrap();
    assert_eq!(fulltext(&db, "Ticket"), vec![first]);
    assert!(!job(&db, "fulltext-drop/", 0));

    db.apply_ontology(&declared(r#"["title"]"#)).unwrap();
    assert_eq!(
        fulltext(&db, "Ticket"),
        vec![index(
            1,
            "fulltext_Ticket",
            &["title"],
            Analyzer::StandardFolding,
            true
        )]
    );
    assert!(job(&db, "fulltext-drop/", 0) && !job(&db, "fulltext-build/", 0));
    assert!(job(&db, "fulltext-build/", 1));

    // Two specs of one label: union in first-appearance order.
    let split: GraphMapping = serde_json::from_str(
        r#"{"version":"1","nodes":[
            {"label":"Ticket","properties":["title"],"fulltext_fields":["title"]},
            {"label":"Ticket","properties":["body"],"fulltext_fields":["body","title"]}]}"#,
    )
    .unwrap();
    db.apply_ontology(&split).unwrap();
    assert_eq!(fulltext(&db, "Ticket")[0].fields, ["title", "body"]);

    db.apply_ontology(&mapping(TICKET)).unwrap();
    assert!(fulltext(&db, "Ticket").is_empty());

    run(
        &db,
        "CREATE FULLTEXT INDEX mine FOR (t:Ticket) ON EACH [t.body]",
    );
    db.apply_ontology(&declared(r#"["title"]"#)).unwrap();
    db.apply_ontology(&mapping(TICKET)).unwrap();
    let kept = fulltext(&db, "Ticket");
    assert_eq!(kept.len(), 1);
    assert_eq!(kept[0].name, "mine");

    // A DDL index already holding the ontology name is a clash.
    run(
        &db,
        "CREATE FULLTEXT INDEX fulltext_Agent FOR (a:Agent) ON EACH [a.name]",
    );
    let agent: GraphMapping = serde_json::from_str(
        r#"{"version":"1","nodes":[{"label":"Agent","properties":["name"],"fulltext_fields":["name"]}]}"#,
    )
    .unwrap();
    let error = db.apply_ontology(&agent).unwrap_err().to_string();
    assert_eq!(error, "an index named fulltext_Agent already exists");

    // An ontology scalar index cannot take a full-text index's name.
    run(
        &db,
        "CREATE FULLTEXT INDEX index_Ticket_title FOR (t:Ticket) ON EACH [t.title]",
    );
    let error = db
        .apply_ontology(&mapping(
            r#"{"label":"Ticket","properties":["title","body"],"indexed_fields":["title"]}"#,
        ))
        .unwrap_err()
        .to_string();
    assert_eq!(error, "an index named index_Ticket_title already exists");
}

#[test]
fn stored_catalogs_without_fulltext_still_load() {
    let (_dir, db) = open();
    let catalog = db.catalog().unwrap().unwrap();
    let json = serde_json::to_string(&catalog).unwrap();
    assert!(!json.contains("fulltext"));
    let ontology_flag_absent =
        r#"{"id":3,"name":"n","fields":["a"],"analyzer":"standard-folding","state":"ready"}"#;
    let parsed: FulltextIndex = serde_json::from_str(ontology_flag_absent).unwrap();
    assert!(!parsed.ontology && parsed.state == FulltextState::Ready);
}
