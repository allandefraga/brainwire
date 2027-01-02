use super::*;
use serde_json::Value as Json;

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        (z ^ (z >> 31)) % n
    }
    fn pick(&mut self, items: &[&str]) -> String {
        items[self.below(items.len() as u64) as usize].into()
    }
    /// Some of `items`, each with one chance in `n`.
    fn some(&mut self, items: &[&str], n: u64) -> Vec<String> {
        let some = items.iter().filter(|_| self.below(n) == 0);
        some.map(|item| item.to_string()).collect()
    }
}

/// A data directory with the graph `g`, and the policy of the login `reader`.
struct Fixture {
    dir: tempfile::TempDir,
    config: Config,
}

impl Fixture {
    fn new(load: impl FnOnce(&Database)) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut config = Config::default();
        config.server.data_dir = dir.path().join("data");
        config.server.auth_file = Some(dir.path().join("policy.json"));
        config.memory.cache = crate::size::ByteSize(64 << 20);
        config.memory.memtables = crate::size::ByteSize(16 << 20);
        std::fs::create_dir(&config.server.data_dir).unwrap();
        let path = config.server.data_dir.join("g");
        let mut db = Database::open(&path, &resources(&config).unwrap()).unwrap();
        db.enable_relationship_index_format(&resources(&config).unwrap())
            .unwrap();
        load(&db);
        db.build_pending_indexes().unwrap();
        drop(db);
        Self { dir, config }
    }

    fn policy(&self, policy: &Json) {
        let file = json!({"principals": [{"id": "reader", "token_sha256": "a".repeat(64),
            "graphs": {"g": "read"}, "instance_admin": false, "node_visibility": policy}]});
        std::fs::write(self.dir.path().join("policy.json"), file.to_string()).unwrap();
    }

    fn verify(&self, policy: &Json, queries: Option<&str>) -> Result<Report, String> {
        self.verify_with(policy, queries, None)
    }

    fn verify_with(
        &self,
        policy: &Json,
        queries: Option<&str>,
        instead: Option<ReadVisibility>,
    ) -> Result<Report, String> {
        self.policy(policy);
        let file = queries.map(|text| {
            let path = self.dir.path().join("queries.cypher");
            std::fs::write(&path, text).unwrap();
            path
        });
        let report = verify(&self.config, "g", "reader", None, file.as_deref(), instead);
        let left = std::fs::read_dir(&self.config.server.data_dir).unwrap();
        let left: Vec<_> = left.map(|e| e.unwrap().file_name()).collect();
        assert_eq!(left, ["g"], "the work directory is still there");
        report
    }

    /// Every record of every column family.
    fn dump(&self) -> Vec<(String, Vec<u8>, Vec<u8>)> {
        let path = self.config.server.data_dir.join("g");
        let options = rocksdb::Options::default();
        let families = rocksdb::DB::list_cf(&options, &path).unwrap();
        let db = rocksdb::DB::open_cf_for_read_only(&options, &path, &families, false).unwrap();
        let mut all = vec![];
        for name in families {
            let family = db.cf_handle(&name).unwrap();
            for record in db.iterator_cf(&family, rocksdb::IteratorMode::Start) {
                let (key, value) = record.unwrap();
                all.push((name.clone(), key.into(), value.into()));
            }
        }
        all
    }
}

fn run(db: &Database, query: &str, rows: Json) {
    fn value(json: &Json) -> Value {
        match json {
            Json::Null => Value::Null,
            Json::Bool(b) => Value::Bool(*b),
            Json::Number(n) => n
                .as_i64()
                .map_or_else(|| Value::Float(n.as_f64().unwrap()), Value::Int),
            Json::String(s) => Value::Str(s.clone()),
            Json::Array(items) => Value::List(items.iter().map(value).collect()),
            Json::Object(o) => Value::Map(o.iter().map(|(k, v)| (k.clone(), value(v))).collect()),
        }
    }
    let params = BTreeMap::from([("rows".to_string(), value(&rows))]);
    brainwire_cypher::execute(db, query, &params).unwrap_or_else(|e| panic!("{query}: {e}"));
}

const LABELS: [&str; 2] = ["A", "B"];
const TABLES: [&str; 3] = ["crm.clients", "erp.orders", "hr.people"];
/// The same, as other writers spell them.
const SPELLED: [&str; 6] = [
    "crm.clients",
    "CRM/Clients",
    "\"erp\".\"orders\"",
    "erp.orders",
    " hr.people",
    "`hr`.people",
];
const CONNECTORS: [&str; 2] = ["crm:1", "erp:1"];
const PEOPLE: [&str; 3] = ["ana", "bo", "group:x"];
const GRANT: &str =
    "knowledge-doc:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

fn schema(db: &Database) {
    let props = ["x", "text", "v", "title", "title_from", "document_id"];
    let nodes = LABELS.map(|l| json!({"label": l, "properties": props, "indexed_fields": ["x"]}));
    let mut edges = vec![];
    for (from, to) in [("A", "A"), ("A", "B"), ("B", "A"), ("B", "B")] {
        edges.push(
            json!({"type": "R", "from": {"label": from}, "to": {"label": to},
            "properties": ["w", "title", "title_from"]}),
        );
    }
    let mapping = json!({"version": "1", "nodes": nodes, "edges": edges});
    db.apply_ontology(&serde_json::from_value(mapping).unwrap())
        .unwrap();
    for ddl in [
        "CREATE FULLTEXT INDEX words FOR (n:A) ON EACH [n.text, n.title]",
        "CREATE VECTOR INDEX near FOR (n:A) ON (n.v) OPTIONS \
         {indexConfig: {`vector.dimensions`: 2, `vector.similarity_function`: 'euclidean'}}",
        "CREATE INDEX r_w FOR ()-[r:R]-() ON (r.w)",
    ] {
        run(db, ddl, json!([]));
    }
}

fn random_graph(db: &Database, rng: &mut Rng, count: u64) {
    schema(db);
    let words = ["alpha", "beta", "gamma", "delta"];
    for label in LABELS {
        let (mut nodes, mut acls) = (vec![], vec![]);
        for i in 0..count {
            let id = format!("{label}{i}");
            let text = format!("{} {}", rng.pick(&words), rng.pick(&words));
            let mut props = json!({"x": rng.below(4), "text": text, "title": rng.pick(&words),
                "z": rng.below(3), "v": [rng.below(9) as f64 + 0.5, rng.below(9) as f64]});
            if rng.below(4) > 0 {
                props["title_from"] = json!(rng.pick(&SPELLED));
            }
            let mut allow = rng.some(&PEOPLE, 2);
            if rng.below(6) == 0 {
                props["document_id"] = json!("d");
                allow.extend((rng.below(2) == 0).then(|| GRANT.to_string()));
            }
            let mut sources = rng.some(&SPELLED, 3);
            sources.extend((rng.below(12) == 0).then(|| "*".to_string()));
            nodes.push(json!({"id": id, "p": props}));
            acls.push(json!({"label": label, "entityId": id, "allow": allow,
                "deny": rng.some(&PEOPLE, 12), "connectorIds": rng.some(&CONNECTORS, 2),
                "sources": sources}));
        }
        let create =
            format!("UNWIND $rows AS r CREATE (n:{label} {{entity_id: r.id}}) SET n += r.p");
        run(db, &create, json!(nodes));
        // Some nodes have no ACL.
        acls.truncate(count as usize - 2);
        run(
            db,
            "CALL db.setNodeAcls($rows) YIELD updated RETURN updated",
            json!(acls),
        );
    }
    for (from, to) in [("A", "A"), ("A", "B"), ("B", "A"), ("B", "B")] {
        // Those that declare their tables, and those that do not.
        for (rows, declared) in [(count, ", acl_sources: r.t"), (count / 3, "")] {
            let rows: Vec<_> = (0..rows)
                .map(|_| {
                    json!({"a": format!("{from}{}", rng.below(count)),
                        "b": format!("{to}{}", rng.below(count)), "w": rng.below(5),
                        "title": rng.pick(&words), "by": rng.pick(&SPELLED),
                        "t": rng.some(&SPELLED, 3)})
                })
                .collect();
            run(
                db,
                &format!(
                    "UNWIND $rows AS r MATCH (a:{from} {{entity_id: r.a}}), \
                     (b:{to} {{entity_id: r.b}}) CREATE (a)-[e:R {{w: r.w, title: r.title, \
                     title_from: r.by{declared}}}]->(b)"
                ),
                json!(rows),
            );
        }
    }
}

fn random_policy(rng: &mut Rng) -> Json {
    let mut policy = json!({"principals": rng.some(&PEOPLE, 2), "allow_all": rng.below(3) == 0});
    if rng.below(2) == 0 {
        policy["principals"] = json!(["ana"]);
    }
    if rng.below(3) == 0 {
        policy["allowed_connectors"] = json!(rng.some(&CONNECTORS, 2));
        policy["entry_strict"] = json!(rng.below(2) == 0);
    }
    if rng.below(2) == 0 {
        policy["open_connectors"] = json!(rng.some(&CONNECTORS, 2));
    }
    if rng.below(3) == 0 {
        policy["knowledge_grants"] = json!(rng.some(&[GRANT], 2));
    }
    if rng.below(2) == 0 {
        policy["table_scope"] = json!({"names": rng.some(&SPELLED, 2), "allow": rng.below(2) == 0});
    }
    if rng.below(4) == 0 {
        policy["denied_tables"] = json!([rng.pick(&TABLES)]);
    }
    if rng.below(2) == 0 {
        policy["property_scope"] = json!({"x": {"tables": [rng.pick(&TABLES)]},
            "text": {"tables": [rng.pick(&SPELLED)]}, "w": {"tables": [rng.pick(&TABLES)]},
            "title": {"writer": "title_from"}});
    }
    if Judge::new(policy.clone()).unwrap().reads_everything() {
        policy["principals"] = json!(["bo"]);
    }
    policy
}

const MORE: &str = "
    // Comments and ; inside 'a string' are not the end of a query.
    MATCH (n) RETURN n, ';';
    MATCH (a)-[r]->(b) RETURN a.x, r, b.title;
    MATCH (n:A) WHERE n.x > 1 RETURN n.entity_id ORDER BY n.entity_id;
    MATCH (n) RETURN n.z, count(*), collect(n.title);
    MATCH (a:A) WHERE EXISTS { MATCH (a)-[:R]->(b) WHERE b.x > 1 } RETURN a.entity_id;
    MATCH p = (a:A)-[*1..2]->(b) RETURN p;
    MATCH (n:A) RETURN sum(12 / n.x);
    CALL graph.pagerank() YIELD node, score RETURN node.entity_id, score;
    CALL graph.wcc() YIELD node, component RETURN node.entity_id, component;
    EXPLAIN MATCH (n:A {x: 1})-->(m) RETURN m";

#[test]
fn random_graphs_and_policies_show_no_difference_and_notice_hidden_data() {
    let first = std::env::var("ACL_VERIFY_SEED").map_or(1, |s| s.parse().unwrap());
    let cases = std::env::var("ACL_VERIFY_CASES").map_or(4, |s| s.parse().unwrap());
    let (mut asked, mut sensitive) = (0, 0);
    for seed in first..first + cases {
        let mut rng = Rng(seed);
        let fixture = Fixture::new(|db| random_graph(db, &mut rng, 20));
        for _ in 0..3 {
            let policy = random_policy(&mut rng);
            for queries in [None, Some(MORE)] {
                let report = fixture.verify(&policy, queries).unwrap();
                assert_eq!(
                    report.different(),
                    0,
                    "seed {seed} {policy}\n{}",
                    report.text()
                );
                asked += report.results.len();
                sensitive += report.count(|r| r.sensitive);
            }
        }
    }
    eprintln!("{asked} asked, {sensitive} sensitive");
    assert!(sensitive * 3 > asked, "{sensitive} of {asked}");
}

/// Two nodes a reader sees, joined through one that is hidden, and by a hidden relationship.
fn small() -> Fixture {
    Fixture::new(|db| {
        schema(db);
        run(
            db,
            "UNWIND $rows AS r CREATE (n:A {entity_id: r.id, x: r.x, text: r.t, title: 'plain'})",
            json!([{"id": "a", "x": 1, "t": "alpha"}, {"id": "b", "x": 2, "t": "beta"},
                {"id": "secret-node", "x": 7, "t": "secretword"}]),
        );
        run(
            db,
            "UNWIND $rows AS r MATCH (a:A {entity_id: r.a}), (b:A {entity_id: r.b}) \
             CREATE (a)-[e:R {w: r.w, acl_sources: [r.t]}]->(b)",
            json!([{"a": "a", "b": "secret-node", "w": 1, "t": "crm.clients"},
                {"a": "secret-node", "b": "b", "w": 1, "t": "crm.clients"},
                {"a": "a", "b": "b", "w": 5, "t": "hr.people"},
                {"a": "b", "b": "a", "w": 2, "t": "crm.clients"}]),
        );
        let acl = |id: &str, who: &str, tables: &[&str]| json!({"label": "A", "entityId": id, "allow": [who], "sources": tables});
        run(
            db,
            "CALL db.setNodeAcls($rows) YIELD updated RETURN updated",
            json!([
                acl("a", "ana", &["crm.clients"]),
                acl("b", "ana", &["crm.clients", "hr.people"]),
                acl("secret-node", "bo", &["crm.clients"])
            ]),
        );
    })
}

#[test]
fn a_hidden_node_relationship_and_property_are_each_noticed() {
    let fixture = small();
    let all = json!({"allow_all": true, "principals": ["ana"]});
    let with = |field: &str, value: Json| {
        let mut policy = all.clone();
        policy[field] = value;
        policy
    };
    for (policy, hidden) in [
        (json!({"principals": ["ana"]}), (1, 2, 0)),
        (
            with(
                "table_scope",
                json!({"names": ["hr.people"], "allow": false}),
            ),
            (0, 1, 0),
        ),
        // On `b`, and on the relationship of that table.
        (
            with("property_scope", json!({"x": {"tables": ["hr.people"]}})),
            (0, 0, 1),
        ),
        (
            with("property_scope", json!({"w": {"tables": ["hr.people"]}})),
            (0, 0, 1),
        ),
        (with("denied_tables", json!(["hr.people"])), (1, 3, 0)),
    ] {
        let report = fixture.verify(&policy, None).unwrap();
        let found = (report.nodes.1, report.edges.1, report.properties);
        assert_eq!(found, hidden, "{policy}");
        assert_eq!(report.code(), 0, "{policy}\n{}", report.text());
        for output in [report.text(), report.json().to_string()] {
            assert!(!output.contains("secret"), "{output}");
        }
    }
}

#[test]
fn an_engine_that_shows_too_much_or_too_little_is_noticed() {
    let fixture = small();
    let ana = json!({"principals": ["ana"]});
    let engine = |policy: Json| Some(serde_json::from_value(policy).unwrap());
    let wide = engine(json!({"principals": ["ana", "bo"]}));
    let report = fixture.verify_with(&ana, None, wide).unwrap();
    assert_eq!(report.code(), DIFFERENT);
    assert!(report.text().contains("DIFFERENT"), "{}", report.text());
    assert!(!report.text().contains("secret"), "{}", report.text());
    let narrow = engine(json!({"principals": ["nobody"]}));
    assert_eq!(
        fixture.verify_with(&ana, None, narrow).unwrap().code(),
        DIFFERENT
    );
    // One query is enough, and only what it asks for counts.
    let all_but = json!({"allow_all": true, "property_scope": {"x": {"tables": ["hr.people"]}}});
    let query = Some("MATCH (n) RETURN n.x; MATCH (n) RETURN n.text");
    let report = fixture
        .verify_with(
            &all_but,
            query,
            engine(json!({"allow_all": true, "principals": ["ana"]})),
        )
        .unwrap();
    assert_eq!(report.different(), 1, "{}", report.text());
}

#[test]
fn a_caller_of_a_delegate_is_tested_as_a_login_with_that_policy() {
    let fixture = small();
    let ana = json!({"principals": ["ana"]});
    let own = fixture.verify(&ana, None).unwrap();
    let file = json!({"principals": [{"id": "app", "token_sha256": "b".repeat(64),
        "graphs": {"g": "read"}, "instance_admin": false, "visibility_delegate": true}]});
    std::fs::write(fixture.dir.path().join("policy.json"), file.to_string()).unwrap();
    let path = fixture.dir.path().join("caller.json");
    let ask = |visibility: &str, instead| {
        std::fs::write(&path, visibility).unwrap();
        verify(&fixture.config, "g", "app", Some(&path), None, instead)
    };
    let sent = ask(&ana.to_string(), None).unwrap();
    assert_eq!(
        (sent.code(), sent.policy, sent.nodes),
        (0, own.policy, own.nodes)
    );
    // An engine that shows this caller too much.
    let all = serde_json::from_value(json!({"allow_all": true, "principals": ["ana"]})).unwrap();
    assert_eq!(ask(&ana.to_string(), Some(all)).unwrap().code(), DIFFERENT);
    // What the server refuses in a transaction, and what hides nothing.
    for (visibility, message) in [
        (r#"{"a_new_field": 1}"#, "a_new_field"),
        (r#"{"principals": ["ana"], "principals": []}"#, "duplicate"),
        (r#"{"principals": [""]}"#, "visibility"),
        (r#"{"allow_all": true}"#, "reads everything"),
        ("", "visibility"),
    ] {
        let error = ask(visibility, None).err().unwrap();
        assert!(error.contains(message), "{visibility}: {error}");
    }
    // A login with a policy of its own may not send one.
    fixture.policy(&ana);
    let error = verify(&fixture.config, "g", "reader", Some(&path), None, None);
    assert!(error.err().unwrap().contains("may not send"));
}

#[test]
fn the_graph_is_not_changed() {
    let mut rng = Rng(7);
    let fixture = Fixture::new(|db| random_graph(db, &mut rng, 20));
    let before = fixture.dump();
    fixture
        .verify(&json!({"principals": ["ana"]}), None)
        .unwrap();
    let after = fixture.dump();
    assert!(before.len() > 100);
    assert!(
        before == after,
        "{} records, then {}",
        before.len(),
        after.len()
    );
}

#[test]
fn queries_that_do_not_depend_on_hidden_data_test_nothing() {
    let fixture = small();
    let report = fixture
        .verify(
            &json!({"principals": ["ana"]}),
            Some("MATCH (n:A {entity_id: 'a'}) RETURN n.x"),
        )
        .unwrap();
    assert_eq!(report.code(), NOTHING_TESTED);
    assert!(report.text().contains("NOTHING WAS TESTED"));
}

#[test]
fn what_is_not_defined_is_not_compared() {
    let fixture = small();
    let queries = "MATCH (n) RETURN n.x LIMIT 1; MATCH (n) WITH n LIMIT 1 RETURN n.x ORDER BY n.x;
        MATCH (a) RETURN COLLECT { MATCH (b) RETURN b.x LIMIT 1 }; CALL db.labels();
        MATCH (n) RETURN rand(); RETURN randomUUID(); MATCH (n) RETURN n.x ORDER BY n.x LIMIT 1";
    let report = fixture
        .verify(&json!({"principals": ["ana"]}), Some(queries))
        .unwrap();
    let open = |r: &Asked| matches!(r.verdict, Verdict::Open(_));
    assert_eq!(report.count(open), 6, "{}", report.text());
    assert!(!open(report.results.last().unwrap()), "{}", report.text());
}

#[test]
fn refusals_say_why_and_leave_nothing_behind() {
    let fixture = small();
    let ana = json!({"principals": ["ana"]});
    let error = |policy: &Json, queries| fixture.verify(policy, queries).err().unwrap();
    for write in [
        "MATCH (n) SET n.x = 1",
        "MATCH (n) RETURN n; MATCH (n) DETACH DELETE n",
        "CREATE INDEX i FOR (n:A) ON (n.text)",
        "CALL db.setNodeAcl({label: 'A', entityId: 'a', allow: []})",
    ] {
        assert!(error(&ana, Some(write)).contains("it writes"), "{write}");
    }
    assert!(error(&ana, Some("MATCH (n {x: $x}) RETURN n")).contains("parameters"));
    assert!(error(&ana, Some(" // none")).contains("no query"));
    assert!(Judge::new(json!({"a_new_field": 1}))
        .err()
        .unwrap()
        .contains("a_new_field"));
    // A failure half way: the copies were made already.
    let path = fixture.config.server.data_dir.join("g");
    let resources = resources(&fixture.config).unwrap();
    let db = Database::open(&path, &resources).unwrap();
    let mapping = json!({"version": "1", "nodes": [], "edges": [{"type": "K", "from": {"label": "A"},
        "to": {"label": "A"}, "properties": ["key"], "merge_key_fields": ["key"]}]});
    db.apply_ontology(&serde_json::from_value(mapping).unwrap())
        .unwrap();
    run(
        &db,
        "MATCH (a:A {entity_id: 'a'}) MERGE (a)-[:K {key: 'k'}]->(a)",
        json!([]),
    );
    drop(db);
    let policy = json!({"allow_all": true, "property_scope": {"key": {"tables": ["hr.people"]}}});
    assert!(error(&policy, None).contains("cannot delete what is hidden"));
    assert!(error(&json!({"allow_all": true}), None).contains("reads everything"));
    // Not in the policy file, or no policy of its own.
    fixture.policy(&ana);
    let of = |login| reader(&fixture.config, "g", login, None).err().unwrap();
    assert!(of("somebody").contains("no login"));
    let file = json!({"principals": [{"id": "all", "token_sha256": "a".repeat(64),
        "graphs": {"g": "read"}, "instance_admin": false, "legacy_unrestricted": true},
        {"id": "app", "token_sha256": "b".repeat(64), "graphs": {"g": "read"},
        "instance_admin": false, "visibility_delegate": true}]});
    std::fs::write(fixture.dir.path().join("policy.json"), file.to_string()).unwrap();
    assert!(of("all").contains("reads everything"));
    assert!(of("app").contains("with each transaction"));
    let hybrid = brainwire_virtual::hybrid::definitions_dir(&fixture.config.server.data_dir);
    std::fs::create_dir_all(&hybrid).unwrap();
    std::fs::write(hybrid.join("g.json"), "{}").unwrap();
    let error = verify(&fixture.config, "g", "reader", None, None, None)
        .err()
        .unwrap();
    assert!(error.contains("hybrid"), "{error}");
}
