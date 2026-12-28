//! `db.bulk.*` through the engine as a Bolt session drives it.
use super::*;
use crate::engine::DbEngine;
use brainwire_bolt::auth::{AccessContext, GraphAccess, Principal};
use brainwire_bolt::session::{EngineError, QueryEngine};
use brainwire_core::acl::ReadVisibility;
use brainwire_core::schema::GraphMapping;
use brainwire_store::txn::Cf;

const MAPPING: &str = r#"{"version":"1",
  "nodes":[{"label":"Person","properties":["name","age"],"indexed_fields":["name"]},
           {"label":"City","properties":["title"]}],
  "edges":[{"type":"LIVES_IN","from":{"label":"Person"},"to":{"label":"City"},
            "properties":["edge_key","since"],"merge_key_fields":["edge_key"]},
           {"type":"VISITED","from":{"label":"Person"},"to":{"label":"City"},
            "properties":["since","note"]}]}"#;

struct Fx {
    dir: tempfile::TempDir,
    dbs: Arc<Databases>,
}

fn fixture(tune: impl FnOnce(&mut crate::config::Config)) -> Fx {
    let dir = tempfile::tempdir().unwrap();
    let mut config = crate::config::Config::default();
    config.server.data_dir = dir.path().join("data");
    config.memory.cache = crate::size::ByteSize(64 << 20);
    config.memory.memtables = crate::size::ByteSize(16 << 20);
    tune(&mut config);
    let dbs = Arc::new(Databases::open_all(&config).unwrap());
    let mapping: GraphMapping = serde_json::from_str(MAPPING).unwrap();
    for name in ["default", "twin"] {
        // The handle is let go before any publish waits for one owner.
        let db = dbs.create(name).unwrap();
        db.apply_ontology(&mapping).unwrap();
    }
    Fx { dir, dbs }
}

fn engine(fx: &Fx) -> DbEngine {
    DbEngine::new(Arc::clone(&fx.dbs), "default".into())
}

fn s(x: &str) -> PackValue {
    PackValue::String(x.into())
}

fn map(pairs: &[(&str, PackValue)]) -> PackValue {
    PackValue::Map(
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect(),
    )
}

fn list(items: Vec<PackValue>) -> PackValue {
    PackValue::List(items)
}

type Rows = Vec<Vec<PackValue>>;

/// One autocommit statement on `db`.
fn q(
    e: &mut DbEngine,
    db: &str,
    query: &str,
    p: &[(&str, PackValue)],
) -> Result<Rows, EngineError> {
    e.begin(Some(db))?;
    match e.run(Some(db), query, &map(p)) {
        Ok(result) => {
            let mut rows = result.rows;
            while e.deferred_rows() > 0 {
                rows.extend(e.pull(1000, false)?);
            }
            e.commit()?;
            Ok(rows)
        }
        Err(error) => {
            let _ = e.abort();
            Err(error)
        }
    }
}

fn ok(e: &mut DbEngine, db: &str, query: &str, p: &[(&str, PackValue)]) -> Rows {
    q(e, db, query, p).unwrap_or_else(|x| panic!("{query}: {} {}", x.code, x.message))
}

fn begin(
    e: &mut DbEngine,
    db: &str,
    labels: &[&str],
    rels: &[&str],
) -> Result<String, EngineError> {
    let names = |v: &[&str]| list(v.iter().map(|x| s(x)).collect());
    q(
        e,
        db,
        "CALL db.bulk.begin($labels, $rels, $budget) YIELD session",
        &[
            ("labels", names(labels)),
            ("rels", names(rels)),
            ("budget", PackValue::Int(0)),
        ],
    )
    .map(|rows| match &rows[0][0] {
        PackValue::String(id) => id.clone(),
        other => panic!("{other:?}"),
    })
}

fn person(key: &str, name: &str, age: i64, allow: Option<&str>) -> PackValue {
    map(&[
        ("key", s(key)),
        (
            "props",
            map(&[("name", s(name)), ("age", PackValue::Int(age))]),
        ),
        (
            "acl",
            match allow {
                Some(u) => map(&[("allow", list(vec![s(&format!("user:{u}"))]))]),
                None => PackValue::Null,
            },
        ),
    ])
}

fn nodes(e: &mut DbEngine, db: &str, session: &str, label: &str, rows: Vec<PackValue>) -> Rows {
    ok(
        e,
        db,
        "CALL db.bulk.nodes($session, $label, $rows) YIELD accepted",
        &[
            ("session", s(session)),
            ("label", s(label)),
            ("rows", list(rows)),
        ],
    )
}

fn edge(key: &str, src: &str, dst: &str, since: i64) -> PackValue {
    map(&[
        ("src", s(src)),
        ("dst", s(dst)),
        (
            "props",
            map(&[("edge_key", s(key)), ("since", PackValue::Int(since))]),
        ),
    ])
}

fn publish(e: &mut DbEngine, db: &str, session: &str) -> Result<Rows, EngineError> {
    q(
        e,
        db,
        "CALL db.bulk.publish($session) YIELD nodes, edges, millis",
        &[("session", s(session))],
    )
}

fn reader(fx: &Fx, db: &str, visible_to: &str) -> DbEngine {
    let mut e = DbEngine::new_protected(Arc::clone(&fx.dbs), "default".into());
    e.set_access(AccessContext::Authenticated(Principal {
        id: "reader".into(),
        graphs: BTreeMap::from([
            ("default".into(), GraphAccess::Write),
            ("twin".into(), GraphAccess::Write),
            (db.into(), GraphAccess::Write),
        ]),
        instance_admin: false,
        node_visibility: Some(ReadVisibility {
            principals: vec![format!("user:{visible_to}")],
            ..ReadVisibility::default()
        }),
        visibility_delegate: false,
    }))
    .unwrap();
    e
}

const PEOPLE: &str =
    "MATCH (p:Person) RETURN p.entity_id AS id, p.name AS name, p.age AS age ORDER BY id";
const LIVES: &str = "MATCH (a:Person)-[e:LIVES_IN]->(c:City) RETURN a.entity_id AS p, c.entity_id AS c, e.edge_key AS k, e.since AS since ORDER BY k";

#[test]
fn a_bulk_session_loads_what_merge_and_set_node_acls_write() {
    let fx = fixture(|_| {});
    let mut admin = engine(&fx);
    let people = [
        person("p1", "Ann", 30, Some("a")),
        person("p2", "Bo", 40, Some("b")),
        person("p3", "Cy", 1, None),
        person("p4", "Di", 7, Some("a")),
        person("p5", "Ed", 9, None),
    ];

    // The session: two labels, three batches of people, one of cities, then edges.
    let session = begin(&mut admin, "default", &["Person", "City"], &["LIVES_IN"]).unwrap();
    for batch in people.chunks(2) {
        nodes(&mut admin, "default", &session, "Person", batch.to_vec());
    }
    nodes(
        &mut admin,
        "default",
        &session,
        "City",
        vec![
            map(&[("key", s("c1")), ("props", map(&[("title", s("Rio"))]))]),
            map(&[("key", s("c2")), ("props", map(&[("title", s("Sao"))]))]),
        ],
    );
    let edges = vec![
        edge("e1", "p1", "c1", 2020),
        edge("e2", "p2", "c1", 2021),
        edge("e3", "p3", "c2", 2022),
        // Its source exists nowhere: counted, skipped.
        edge("e4", "nobody", "c1", 1),
    ];
    let rows = ok(
        &mut admin,
        "default",
        "CALL db.bulk.edges($session, 'LIVES_IN', 'Person', 'City', $rows) YIELD accepted, missing, missingIndex",
        &[("session", s(&session)), ("rows", list(edges))],
    );
    assert_eq!(
        rows,
        vec![vec![
            PackValue::Int(3),
            PackValue::Int(1),
            list(vec![PackValue::Int(3)])
        ]]
    );
    let status = ok(&mut admin, "default", "CALL db.bulk.status()", &[]);
    assert_eq!(status.len(), 1);
    assert_eq!(
        status[0][4],
        PackValue::Int(10),
        "rows: 5 people, 2 cities, 3 edges"
    );
    let published = publish(&mut admin, "default", &session).unwrap();
    assert_eq!(published[0][..2], [PackValue::Int(7), PackValue::Int(3)]);
    assert!(ok(&mut admin, "default", "CALL db.bulk.status()", &[]).is_empty());

    // The same data through MERGE and db.setNodeAcls in another database.
    let rows: Vec<PackValue> = people
        .iter()
        .map(|p| {
            let PackValue::Map(m) = p else { unreachable!() };
            let get = |k: &str| m.iter().find(|(n, _)| n == k).unwrap().1.clone();
            let PackValue::Map(props) = get("props") else {
                unreachable!()
            };
            let prop = |k: &str| props.iter().find(|(n, _)| n == k).unwrap().1.clone();
            map(&[
                ("key", get("key")),
                ("name", prop("name")),
                ("age", prop("age")),
            ])
        })
        .collect();
    ok(
        &mut admin,
        "twin",
        "UNWIND $rows AS r MERGE (n:Person {entity_id: r.key}) SET n.name = r.name, n.age = r.age",
        &[("rows", list(rows))],
    );
    ok(
        &mut admin,
        "twin",
        "UNWIND ['c1','c2'] AS k MERGE (c:City {entity_id: k}) SET c.title = CASE k WHEN 'c1' THEN 'Rio' ELSE 'Sao' END",
        &[],
    );
    let acls = ["p1", "p2", "p4"].map(|k| {
        let user = match k {
            "p2" => "b",
            _ => "a",
        };
        map(&[
            ("label", s("Person")),
            ("entityId", s(k)),
            ("allow", list(vec![s(&format!("user:{user}"))])),
        ])
    });
    ok(
        &mut admin,
        "twin",
        "CALL db.setNodeAcls($acls)",
        &[("acls", list(acls.to_vec()))],
    );
    for (k, a, c, since) in [
        ("e1", "p1", "c1", 2020),
        ("e2", "p2", "c1", 2021),
        ("e3", "p3", "c2", 2022),
    ] {
        ok(
            &mut admin,
            "twin",
            "MATCH (a:Person {entity_id: $a}), (c:City {entity_id: $c}) MERGE (a)-[e:LIVES_IN {edge_key: $k}]->(c) SET e.since = $since",
            &[("a", s(a)), ("c", s(c)), ("k", s(k)), ("since", PackValue::Int(since))],
        );
    }

    // Same keys, properties and edges, unfiltered and as a governed reader sees them.
    for query in [
        PEOPLE,
        LIVES,
        "MATCH (c:City) RETURN c.entity_id AS id, c.title AS t ORDER BY id",
    ] {
        let bulk = ok(&mut admin, "default", query, &[]);
        assert!(!bulk.is_empty(), "{query}");
        assert_eq!(bulk, ok(&mut admin, "twin", query, &[]), "{query}");
    }
    for user in ["a", "b"] {
        let mut r = reader(&fx, "twin", user);
        let bulk = ok(&mut r, "default", PEOPLE, &[]);
        assert_eq!(bulk, ok(&mut r, "twin", PEOPLE, &[]), "user {user}");
        assert!(bulk.len() < 5, "the ACL filters: {bulk:?}");
        assert_eq!(
            ok(&mut r, "default", LIVES, &[]),
            ok(&mut r, "twin", LIVES, &[]),
            "user {user}"
        );
    }

    // A label with data is refused, with the store's words, and nothing changes.
    let refused = begin(&mut admin, "default", &["Person"], &[]).unwrap_err();
    assert!(
        refused.message.starts_with("bulk load not possible:"),
        "{}",
        refused.message
    );
    assert!(ok(&mut admin, "default", "CALL db.bulk.status()", &[]).is_empty());
}

#[test]
fn one_session_per_database_and_abort_frees_it() {
    let fx = fixture(|_| {});
    let mut admin = engine(&fx);
    let first = begin(&mut admin, "default", &["Person"], &[]).unwrap();
    let second = begin(&mut admin, "default", &["City"], &[]).unwrap_err();
    assert!(second.message.contains(&first), "{}", second.message);
    // Another database is not in the way, and lists only its own.
    assert!(ok(&mut admin, "twin", "CALL db.bulk.status()", &[]).is_empty());
    let other = begin(&mut admin, "twin", &["City"], &[]).unwrap();
    ok(
        &mut admin,
        "twin",
        "CALL db.bulk.abort($s)",
        &[("s", s(&other))],
    );
    // A session answers only on its own database.
    let wrong = q(
        &mut admin,
        "twin",
        "CALL db.bulk.abort($s)",
        &[("s", s(&first))],
    )
    .unwrap_err();
    assert!(
        wrong.message.contains("belongs to database"),
        "{}",
        wrong.message
    );
    ok(
        &mut admin,
        "default",
        "CALL db.bulk.abort($s)",
        &[("s", s(&first))],
    );
    assert!(!fx.dir.path().join("data/default/bulk-load.tmp").exists());
    let again = begin(&mut admin, "default", &["Person"], &[]).unwrap();
    assert_ne!(again, first);
}

#[test]
fn an_abandoned_session_expires_and_frees_the_database() {
    let fx = fixture(|_| {});
    let mut admin = engine(&fx);
    let first = begin(&mut admin, "default", &["Person"], &[]).unwrap();
    nodes(
        &mut admin,
        "default",
        &first,
        "Person",
        vec![person("p1", "Ann", 1, None)],
    );
    assert!(fx.dir.path().join("data/default/bulk-load.tmp").exists());
    assert_eq!(fx.dbs.bulk().expire(Duration::from_secs(3600)), 0);
    assert_eq!(fx.dbs.bulk().expire(Duration::ZERO), 1);
    assert!(!fx.dir.path().join("data/default/bulk-load.tmp").exists());
    let gone = q(
        &mut admin,
        "default",
        "CALL db.bulk.abort($s)",
        &[("s", s(&first))],
    )
    .unwrap_err();
    assert!(
        gone.message.contains("ended or expired"),
        "{}",
        gone.message
    );
    begin(&mut admin, "default", &["Person"], &[]).unwrap();
}

#[test]
fn only_an_instance_admin_may_load() {
    let fx = fixture(|_| {});
    let mut user = reader(&fx, "default", "a");
    let denied = q(
        &mut user,
        "default",
        "CALL db.bulk.begin(['Person'], [], 0)",
        &[],
    )
    .unwrap_err();
    assert_eq!(denied.code, "Neo.ClientError.Security.Forbidden");
    let mut admin = engine(&fx);
    assert!(ok(&mut admin, "default", "CALL db.bulk.status()", &[]).is_empty());
}

#[test]
fn a_publish_that_cannot_drain_leaves_the_database_untouched_and_other_databases_serving() {
    let fx = fixture(|c| c.housekeeping.bulk_publish_drain_timeout_secs = 1);
    let mut admin = engine(&fx);
    let session = begin(&mut admin, "default", &["Person"], &[]).unwrap();
    nodes(
        &mut admin,
        "default",
        &session,
        "Person",
        vec![person("p1", "Ann", 30, None)],
    );

    // A transaction that stays open on the database: the publish cannot get it alone.
    let mut held = engine(&fx);
    held.begin(Some("default")).unwrap();
    let id = session.clone();
    let publisher = std::thread::spawn(move || {
        let result = publish(&mut admin, "default", &id);
        (admin, result)
    });
    let mut other = engine(&fx);
    std::thread::sleep(Duration::from_millis(300));
    let transient = q(&mut other, "default", "RETURN 1", &[]).unwrap_err();
    assert_eq!(
        transient.code,
        "Neo.TransientError.Database.DatabaseUnavailable"
    );
    assert!(transient.message.contains("bulk publish in progress"));
    assert_eq!(
        ok(&mut other, "twin", "RETURN 1 AS one", &[]),
        vec![vec![PackValue::Int(1)]]
    );

    let (mut admin, result) = publisher.join().unwrap();
    let failed = result.unwrap_err();
    assert!(failed.message.contains("waited 1 s"), "{}", failed.message);
    // Back in service, nothing written, the session still there.
    assert!(ok(&mut other, "default", PEOPLE, &[]).is_empty());
    assert_eq!(
        ok(&mut other, "default", "CALL db.bulk.status()", &[]).len(),
        1
    );

    // The blocker lets go; the same session publishes.
    held.abort().unwrap();
    let rows = publish(&mut admin, "default", &session).unwrap();
    assert_eq!(rows[0][0], PackValue::Int(1));
    assert_eq!(
        ok(&mut other, "default", PEOPLE, &[]),
        vec![vec![s("p1"), s("Ann"), PackValue::Int(30)]]
    );
}

#[test]
fn publish_does_not_discard_an_explicit_transaction_and_needs_an_admin() {
    let fx = fixture(|_| {});
    let mut admin = engine(&fx);
    let session = begin(&mut admin, "default", &["Person"], &[]).unwrap();
    nodes(
        &mut admin,
        "default",
        &session,
        "Person",
        vec![person("p1", "Ann", 30, None)],
    );
    // An explicit transaction that already ran a statement: refused, the transaction intact.
    admin.begin(Some("default")).unwrap();
    admin
        .run(
            Some("default"),
            "MERGE (:City {entity_id: 'c9'})",
            &map(&[]),
        )
        .unwrap();
    let refused = admin
        .run(
            Some("default"),
            "CALL db.bulk.publish($s)",
            &map(&[("s", s(&session))]),
        )
        .err()
        .unwrap();
    assert!(
        refused.message.contains("first statement"),
        "{}",
        refused.message
    );
    admin.commit().unwrap();
    assert_eq!(
        ok(
            &mut admin,
            "default",
            "MATCH (c:City) RETURN c.entity_id",
            &[]
        ),
        vec![vec![s("c9")]]
    );
    // A non-admin is refused before anything is rolled back.
    let mut user = reader(&fx, "default", "a");
    user.begin(Some("default")).unwrap();
    let denied = user
        .run(
            Some("default"),
            "CALL db.bulk.publish($s)",
            &map(&[("s", s(&session))]),
        )
        .err()
        .unwrap();
    assert_eq!(denied.code, "Neo.ClientError.Security.Forbidden");
    let _ = user.abort();
    assert_eq!(
        ok(&mut admin, "default", "CALL db.bulk.status()", &[]).len(),
        1
    );
    // The session is still publishable by an admin.
    publish(&mut admin, "default", &session).unwrap();
}

#[test]
fn calls_on_a_publishing_session_fail_fast_and_the_publish_completes() {
    let fx = fixture(|c| c.housekeeping.bulk_publish_drain_timeout_secs = 5);
    let mut admin = engine(&fx);
    let session = begin(&mut admin, "default", &["Person"], &[]).unwrap();
    nodes(
        &mut admin,
        "default",
        &session,
        "Person",
        vec![person("p1", "Ann", 30, None)],
    );
    let mut held = engine(&fx);
    held.begin(Some("default")).unwrap();
    let id = session.clone();
    let publisher = std::thread::spawn(move || publish(&mut admin, "default", &id));
    std::thread::sleep(Duration::from_millis(300));
    // A call already past the engine's database check reaches the procedure directly.
    let started = Instant::now();
    let args = [
        Value::Str(session.clone()),
        Value::Str("Person".into()),
        Value::List(vec![]),
    ]
    .map(Cow::Owned);
    let nodes_call = procedure("db.bulk.nodes", &args, &fx.dbs, "default");
    assert!(matches!(nodes_call, Err(Failed(m)) if m.contains("not open for rows")));
    let abort = procedure("db.bulk.abort", &args[..1], &fx.dbs, "default");
    assert!(matches!(abort, Err(Failed(m)) if m.contains("publishing")));
    assert!(started.elapsed() < Duration::from_millis(250));
    held.abort().unwrap();
    let rows = publisher.join().unwrap().unwrap();
    assert_eq!(rows[0][0], PackValue::Int(1));
}

/// What a Bolt session does for a publish: RUN, then PULL (which first checks the transaction),
/// then COMMIT. The caller must get the row and no error after the swap.
#[test]
fn publish_answers_a_bolt_pull_and_commit_in_both_transaction_shapes() {
    let fx = fixture(|_| {});
    let mut admin = engine(&fx);
    // A label loads once, so each shape publishes its own.
    for (autocommit, label) in [(true, "City"), (false, "Person")] {
        let session = begin(&mut admin, "default", &[label], &[]).unwrap();
        let row = if label == "Person" {
            person("p1", "Ann", 30, None)
        } else {
            map(&[("key", s("c1")), ("props", map(&[("title", s("Rio"))]))])
        };
        nodes(&mut admin, "default", &session, label, vec![row]);
        if autocommit {
            admin
                .begin_autocommit_with_timeout(Some("default"), false, None, None, None)
                .unwrap();
        } else {
            admin.begin(Some("default")).unwrap();
        }
        let result = admin
            .run(
                Some("default"),
                "CALL db.bulk.publish($s) YIELD nodes, edges, millis",
                &map(&[("s", s(&session))]),
            )
            .unwrap();
        assert_eq!(result.rows[0][..2], [PackValue::Int(1), PackValue::Int(0)]);
        assert_eq!(admin.deferred_rows(), 0);
        // The PULL's first step, then the commit that closes the transaction.
        admin.check_transaction().unwrap();
        admin.commit().unwrap();
        // The connection is usable afterwards.
        ok(&mut admin, "default", "RETURN 1", &[]);
    }
}

fn visit(src: &str, dst: &str, since: i64, repeated: bool) -> PackValue {
    map(&[
        ("src", s(src)),
        ("dst", s(dst)),
        ("props", map(&[("since", PackValue::Int(since))])),
        ("repeated", PackValue::Bool(repeated)),
    ])
}

const VISITS: &str = "MATCH (a:Person)-[e:VISITED]->(c:City) RETURN a.entity_id AS p, c.entity_id AS c, e.since AS since ORDER BY p, c";

/// A relationship type without a merge key is accepted by begin and edges: one relationship per
/// pair, the last write's props, and the same graph the online MERGE builds.
#[test]
fn a_keyless_relationship_type_loads_like_the_online_merge() {
    let fx = fixture(|_| {});
    let mut admin = engine(&fx);
    let session = begin(&mut admin, "default", &["Person", "City"], &["VISITED"]).unwrap();
    nodes(
        &mut admin,
        "default",
        &session,
        "Person",
        vec![person("p1", "Ann", 30, None), person("p2", "Bob", 31, None)],
    );
    nodes(
        &mut admin,
        "default",
        &session,
        "City",
        vec![map(&[
            ("key", s("c1")),
            ("props", map(&[("title", s("Rio"))])),
        ])],
    );
    let rows = ok(
        &mut admin,
        "default",
        "CALL db.bulk.edges($session, 'VISITED', 'Person', 'City', $rows) YIELD accepted, missing, missingIndex",
        &[
            ("session", s(&session)),
            (
                "rows",
                list(vec![
                    visit("p1", "c1", 1, true),
                    visit("p2", "c1", 2, false),
                    visit("p1", "c1", 3, true),
                    visit("nobody", "c1", 9, false),
                ]),
            ),
        ],
    );
    assert_eq!(
        rows,
        vec![vec![
            PackValue::Int(3),
            PackValue::Int(1),
            list(vec![PackValue::Int(3)])
        ]]
    );
    publish(&mut admin, "default", &session).unwrap();
    let bulk = ok(&mut admin, "default", VISITS, &[]);
    assert_eq!(
        bulk,
        vec![
            vec![s("p1"), s("c1"), PackValue::Int(3)],
            vec![s("p2"), s("c1"), PackValue::Int(2)],
        ]
    );
    // The same writes online, in another database.
    for (name, label) in [("p1", "Ann"), ("p2", "Bob")] {
        ok(
            &mut admin,
            "twin",
            "MERGE (:Person {entity_id: $k, name: $n})",
            &[("k", s(name)), ("n", s(label))],
        );
    }
    ok(
        &mut admin,
        "twin",
        "MERGE (:City {entity_id: 'c1', title: 'Rio'})",
        &[],
    );
    for (p, since) in [("p1", 1), ("p2", 2), ("p1", 3)] {
        ok(
            &mut admin,
            "twin",
            "MATCH (a:Person {entity_id: $a}), (c:City {entity_id: 'c1'}) MERGE (a)-[e:VISITED]->(c) SET e.since = $since",
            &[("a", s(p)), ("since", PackValue::Int(since))],
        );
    }
    assert_eq!(ok(&mut admin, "twin", VISITS, &[]), bulk);
}

/// An online write to a loaded label while a session is open makes publish refuse; the online
/// row stays, the load is lost, and the database serves as before.
#[test]
fn an_online_write_during_a_session_makes_publish_refuse() {
    let fx = fixture(|_| {});
    let mut admin = engine(&fx);
    let session = begin(&mut admin, "default", &["Person"], &[]).unwrap();
    nodes(
        &mut admin,
        "default",
        &session,
        "Person",
        vec![person("p1", "Ann", 30, None)],
    );
    ok(
        &mut admin,
        "default",
        "CREATE (:Person {entity_id: 'online', name: 'Zed', age: 1})",
        &[],
    );
    let refused = publish(&mut admin, "default", &session).unwrap_err();
    assert!(
        refused.message.contains("changed during the load"),
        "{}",
        refused.message
    );
    // The load never landed; the online row did; the database is writable again.
    assert_eq!(
        ok(&mut admin, "default", PEOPLE, &[]),
        vec![vec![s("online"), s("Zed"), PackValue::Int(1)]]
    );
    ok(
        &mut admin,
        "default",
        "CREATE (:Person {entity_id: 'later', name: 'Yan', age: 2})",
        &[],
    );
}

/// A keyless pair sent twice without `repeated` is refused rather than shadowed.
#[test]
fn a_keyless_pair_sent_twice_without_the_flag_is_refused() {
    let fx = fixture(|_| {});
    let mut admin = engine(&fx);
    let session = begin(&mut admin, "default", &["Person", "City"], &["VISITED"]).unwrap();
    nodes(
        &mut admin,
        "default",
        &session,
        "Person",
        vec![person("p1", "Ann", 30, None)],
    );
    nodes(
        &mut admin,
        "default",
        &session,
        "City",
        vec![map(&[
            ("key", s("c1")),
            ("props", map(&[("title", s("Rio"))])),
        ])],
    );
    let sent = q(
        &mut admin,
        "default",
        "CALL db.bulk.edges($session, 'VISITED', 'Person', 'City', $rows) YIELD accepted, missing, missingIndex",
        &[
            ("session", s(&session)),
            (
                "rows",
                list(vec![visit("p1", "c1", 1, false), visit("p1", "c1", 2, false)]),
            ),
        ],
    );
    let refused = match sent {
        Err(e) => e,
        Ok(_) => publish(&mut admin, "default", &session).unwrap_err(),
    };
    assert!(
        refused.message.to_lowercase().contains("repeated")
            || refused.message.to_lowercase().contains("twice")
            || refused.message.to_lowercase().contains("duplicate"),
        "{}",
        refused.message
    );
    assert!(ok(&mut admin, "default", VISITS, &[]).is_empty());
}

/// Near the memory limit no call is admitted, so a session must give its rows back by itself; and
/// a small container gets a small budget unless the call asks for one.
#[test]
fn a_session_writes_its_rows_to_disk_when_memory_is_short() {
    const PEOPLE: i64 = 3000;
    let fx = fixture(|_| {});
    let mut admin = engine(&fx);
    let session = begin(&mut admin, "default", &["Person"], &[]).unwrap();
    let long = "n".repeat(8 << 10);
    let load = |e: &mut DbEngine, from: i64| {
        for from in (from..from + PEOPLE / 2).step_by(500) {
            let rows = (from..from + 500).map(|i| person(&format!("p{i}"), &long, i, None));
            nodes(e, "default", &session, "Person", rows.collect());
        }
    };
    load(&mut admin, 0);
    let bulk = fx.dbs.bulk();
    let full = bulk.held();
    assert!(full.0 > super::WORTH_FLUSHING && full.1 == 1, "{full:?}");
    // Read while another session starts, which keeps the map's lock.
    {
        let _starts = bulk.map();
        assert_eq!(bulk.held(), full);
    }
    // A flush that panics does not end the relief for ever.
    let relieving = &bulk.relieving;
    relieving.store(true, std::sync::atomic::Ordering::Release);
    let guard = super::Relieving(std::sync::Arc::clone(bulk));
    let panics = std::thread::spawn(move || {
        let _guard = guard;
        panic!("a flush that fails");
    });
    assert!(panics.join().is_err());
    assert!(!relieving.load(std::sync::atomic::Ordering::Acquire));
    bulk.relieve();
    let started = std::time::Instant::now();
    while bulk.held().0 >= super::WORTH_FLUSHING {
        assert!(started.elapsed().as_secs() < 60, "{:?}", bulk.held());
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    load(&mut admin, PEOPLE / 2);
    publish(&mut admin, "default", &session).unwrap();
    let found = ok(
        &mut admin,
        "default",
        "MATCH (p:Person) WHERE size(p.name) = 8192 RETURN count(p)",
        &[],
    );
    assert_eq!(found, [[PackValue::Int(PEOPLE)]]);
    assert_eq!(bulk.held(), (0, 0));

    let container = |mib: u64| Some(mib << 20);
    assert_eq!(super::default_budget(container(460)), (460 << 20) / 3);
    assert_eq!(super::default_budget(container(3686)), 1 << 30);
    assert_eq!(super::default_budget(None), 1 << 30);
}

/// Several connections feed one session with the least budget there is, far under its rows. A client that calls
/// `db.bulk.begin` without YIELD learns that no size is too big for it.
#[test]
fn several_connections_feed_one_session_of_any_size() {
    const PEOPLE: i64 = 4000;
    let fx = fixture(|_| {});
    let mut admin = engine(&fx);
    admin.begin(Some("default")).unwrap();
    let begun = admin
        .run(
            Some("default"),
            "CALL db.bulk.begin(['Person', 'City'], ['LIVES_IN', 'VISITED'], 1)",
            &map(&[]),
        )
        .unwrap();
    admin.commit().unwrap();
    assert_eq!(begun.fields, ["session", "boundedMemory"]);
    let (PackValue::String(session), PackValue::Bool(true)) =
        (&begun.rows[0][0], &begun.rows[0][1])
    else {
        panic!("{:?}", begun.rows)
    };
    let each = |work: &(dyn Fn(&mut DbEngine, i64) + Sync)| {
        std::thread::scope(|threads| {
            for thread in 0..4 {
                let fx = &fx;
                threads.spawn(move || {
                    let mut e = engine(fx);
                    (thread * 100..PEOPLE)
                        .step_by(400)
                        .for_each(|from| work(&mut e, from));
                });
            }
        });
    };
    each(&|e, from| {
        let rows = (from..from + 100).map(|i| person(&format!("p{i}"), "x", i, None));
        nodes(e, "default", session, "Person", rows.collect());
        let city = map(&[("key", s(&format!("c{from}")))]);
        nodes(e, "default", session, "City", vec![city]);
    });
    each(&|e, from| {
        for rel in ["LIVES_IN", "VISITED"] {
            let rows = (from..from + 100)
                // The last one of each call has no city.
                .map(|i| {
                    let city = if i % 100 == 99 { -1 } else { i / 100 * 100 };
                    edge(&format!("e{i}"), &format!("p{i}"), &format!("c{city}"), i)
                })
                .collect();
            let told = ok(
                e,
                "default",
                "CALL db.bulk.edges($session, $rel, 'Person', 'City', $rows) YIELD accepted, missing, missingIndex",
                &[("session", s(session)), ("rel", s(rel)), ("rows", list(rows))],
            );
            let missing = list(vec![PackValue::Int(99)]);
            assert_eq!(told[0], [PackValue::Int(99), PackValue::Int(1), missing]);
        }
    });
    let status = ok(
        &mut admin,
        "default",
        "CALL db.bulk.status() YIELD rows, heldBytes, scratchBytes",
        &[],
    );
    let [PackValue::Int(rows), PackValue::Int(held), PackValue::Int(scratch)] = status[0][..]
    else {
        panic!("{status:?}")
    };
    let edges = 2 * (PEOPLE - PEOPLE / 100);
    assert_eq!(rows, PEOPLE + PEOPLE / 100 + edges);
    assert!(held <= 1 << 20 && scratch > 0, "{held} {scratch}");
    publish(&mut admin, "default", session).unwrap();
    let found = ok(
        &mut admin,
        "default",
        "MATCH (p:Person)-[e]->(c:City) WHERE e.since = p.age RETURN count(e)",
        &[],
    );
    assert_eq!(found, [[PackValue::Int(edges)]]);
}

/// Person p1 and City c1, and the LIVES_IN row `key` between them.
fn one_edge(e: &mut DbEngine, db: &str, session: &str, key: &str, repeated: bool) -> bool {
    let mut row = edge(key, "p1", "c1", 1);
    if let PackValue::Map(m) = &mut row {
        m.push(("repeated".into(), PackValue::Bool(repeated)));
    }
    let sent = q(
        e,
        db,
        "CALL db.bulk.edges($session, 'LIVES_IN', 'Person', 'City', $rows) YIELD accepted",
        &[("session", s(session)), ("rows", list(vec![row]))],
    );
    sent.is_ok()
}

const ENDS: &str = "CREATE (:Person {entity_id: 'p1'}), (:City {entity_id: 'c1'})";

/// What takes the name of a dropped database never gets the rows meant for the old one.
#[test]
fn dropping_the_database_ends_its_session() {
    let fx = fixture(|_| {});
    let mut admin = engine(&fx);
    ok(&mut admin, "twin", ENDS, &[]);
    let other = begin(&mut admin, "default", &["Person"], &[]).unwrap();
    let session = begin(&mut admin, "twin", &[], &["LIVES_IN"]).unwrap();
    assert!(one_edge(&mut admin, "twin", &session, "k1", false));
    assert!(fx.dbs.drop_online("twin").unwrap());
    assert!(fx.dbs.create_online("twin").unwrap());
    let mapping: GraphMapping = serde_json::from_str(MAPPING).unwrap();
    fx.dbs
        .get("twin")
        .unwrap()
        .apply_ontology(&mapping)
        .unwrap();
    one_edge(&mut admin, "twin", &session, "k1", true);
    let refused = publish(&mut admin, "twin", &session).unwrap_err();
    assert!(refused.message.contains("ended"), "{}", refused.message);
    brainwire_store::graph::check_invariants(&fx.dbs.get("twin").unwrap()).unwrap();
    // The new database takes a session of its own, and the other one still has its own.
    begin(&mut admin, "twin", &["Person"], &[]).unwrap();
    publish(&mut admin, "default", &other).unwrap();
}

/// The wait for the database counts as use: the retry the message asks for must be possible.
#[test]
fn a_session_kept_for_a_retry_does_not_expire_at_the_next_sweep() {
    let fx = fixture(|c| c.housekeeping.bulk_publish_drain_timeout_secs = 1);
    let mut admin = engine(&fx);
    let session = begin(&mut admin, "default", &["Person"], &[]).unwrap();
    let mut held = engine(&fx);
    held.begin(Some("default")).unwrap();
    assert!(publish(&mut admin, "default", &session).is_err());
    assert_eq!(fx.dbs.bulk().expire(Duration::from_millis(900)), 0);
    held.abort().unwrap();
    publish(&mut admin, "default", &session).unwrap();
}

#[test]
fn a_panic_while_finishing_ends_the_session() {
    let fx = fixture(|_| {});
    let mut admin = engine(&fx);
    let session = begin(&mut admin, "default", &["Person"], &[]).unwrap();
    fx.dbs.bulk().fail.store(1, Ordering::SeqCst);
    let sent = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        publish(&mut engine(&fx), "default", &session).map(drop)
    }));
    assert!(ok(&mut admin, "default", "CALL db.bulk.status()", &[]).is_empty());
    assert!(sent.unwrap().unwrap_err().message.contains("panicked"));
    let session = begin(&mut admin, "default", &["Person"], &[]).unwrap();
    publish(&mut admin, "default", &session).unwrap();
}

/// The store may ask to be opened again after a publish that landed: the rows are there, and
/// so is the database.
#[test]
fn a_publish_that_landed_leaves_a_database_that_takes_writes() {
    let fx = fixture(|_| {});
    let mut admin = engine(&fx);
    let session = begin(&mut admin, "default", &["Person"], &[]).unwrap();
    let row = person("p1", "Ann", 1, None);
    nodes(&mut admin, "default", &session, "Person", vec![row]);
    fx.dbs.bulk().fail.store(2, Ordering::SeqCst);
    publish(&mut admin, "default", &session).unwrap();
    assert_eq!(fx.dbs.bulk().fail.load(Ordering::SeqCst), 0);
    ok(
        &mut admin,
        "default",
        "CREATE (:Person {entity_id: 'p2'})",
        &[],
    );
    assert_eq!(ok(&mut admin, "default", PEOPLE, &[]).len(), 2);
}

/// What docs/online-bulk-load.md tells an operator to run against two relationships of one
/// merge key, which versions up to 0.45 could write.
#[test]
fn the_documented_repair_leaves_one_relationship_per_merge_key() {
    let doc = include_str!("../../../docs/online-bulk-load.md");
    let repair = doc
        .split("```cypher\n")
        .find(|q| q.contains("AS extra"))
        .unwrap();
    let repair = repair.split("```").next().unwrap();
    let repair = repair
        .replace("PAID", "LIVES_IN")
        .replace("payment_key", "edge_key");
    let fx = fixture(|_| {});
    let mut admin = engine(&fx);
    ok(&mut admin, "default", ENDS, &[]);
    for key in ["k1", "k2"] {
        let merge = "MATCH (p:Person), (c:City) MERGE (p)-[:LIVES_IN {edge_key: $k}]->(c)";
        ok(&mut admin, "default", merge, &[("k", s(key))]);
    }
    // k1 once more under another id, as such a load wrote it.
    let db = fx.dbs.get("default").unwrap();
    let mut txn = db.begin();
    let person = db
        .catalog()
        .unwrap()
        .unwrap()
        .node_type("Person")
        .unwrap()
        .id;
    let p1 = brainwire_store::graph::find_typed_entity_id(&txn, "p1", person)
        .unwrap()
        .unwrap();
    let edge = brainwire_store::graph::out_edges(&txn, p1).unwrap()[0];
    let key = |a: u64, b: u64, id: u64| {
        let (a, ty) = (a.to_be_bytes(), edge.edge_type.0.to_be_bytes());
        [&a[..], &ty, &b.to_be_bytes(), &id.to_be_bytes()].concat()
    };
    let (src, dst, id) = (p1.0, edge.other.0, edge.id.0);
    let row = txn.get(Cf::Out, &key(src, dst, id)).unwrap().unwrap();
    txn.put(Cf::Out, key(src, dst, id + 1000), row.to_vec());
    txn.put(Cf::In, key(dst, src, id + 1000), Vec::new());
    txn.commit().unwrap();
    drop(db);
    let again = "MATCH (p:Person), (c:City) MERGE (p)-[:LIVES_IN {edge_key: 'k1'}]->(c)";
    let twice = q(&mut admin, "default", again, &[]).unwrap_err().message;
    assert!(
        twice.contains("matches multiple stored relationships"),
        "{twice}"
    );
    assert_eq!(ok(&mut admin, "default", LIVES, &[]).len(), 3);
    for _ in 0..2 {
        for statement in repair.split(';').filter(|q| !q.trim().is_empty()) {
            ok(&mut admin, "default", statement, &[]);
        }
        assert_eq!(ok(&mut admin, "default", LIVES, &[]).len(), 2);
    }
    ok(&mut admin, "default", again, &[]);
}

/// A load decides who sees its rows, for a reader that already asked too: a key sent again without
/// an `acl` keeps the one it had, and the same key loaded again for other readers is theirs only.
#[test]
fn a_loaded_node_keeps_its_permission_and_a_second_load_replaces_it() {
    let fx = fixture(|_| {});
    let mut admin = engine(&fx);
    let mut ann = reader(&fx, "default", "ann");
    let mut bo = reader(&fx, "default", "bo");
    let count = "MATCH (p:Person) RETURN count(p)";
    let mut sees = || {
        [&mut ann, &mut bo].map(|e| match ok(e, "default", count, &[])[0][0] {
            PackValue::Int(n) => n,
            ref other => panic!("{other:?}"),
        })
    };
    for (who, expected) in [("ann", [2, 0]), ("bo", [0, 2])] {
        assert_eq!(sees(), [0, 0]);
        let session = begin(&mut admin, "default", &["Person"], &[]).unwrap();
        let repeated = |row| match row {
            PackValue::Map(mut m) => {
                m.push(("repeated".into(), PackValue::Bool(true)));
                PackValue::Map(m)
            }
            other => other,
        };
        let rows = vec![
            repeated(person("p1", "Ann", 1, Some(who))),
            repeated(person("p1", "Anna", 2, None)),
            person("p2", "Bo", 3, Some(who)),
        ];
        nodes(&mut admin, "default", &session, "Person", rows);
        assert_eq!(sees(), [0, 0]);
        publish(&mut admin, "default", &session).unwrap();
        assert_eq!(sees(), expected, "{who}");
        ok(
            &mut admin,
            "default",
            "MATCH (p:Person) DETACH DELETE p",
            &[],
        );
    }
}
