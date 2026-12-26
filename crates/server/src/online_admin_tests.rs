//! `dbms.vgraph.*` and `db.hybrid.*` (docs/hybrid-graphs.md, Online administration), through
//! the engine as a Bolt session drives it.
use super::super::DbEngine;
use super::*;
use brainwire_bolt::auth::{AccessContext, GraphAccess, Principal};
use brainwire_bolt::packstream::PackValue;
use brainwire_bolt::session::{EngineError, QueryEngine};

fn params(p: &[(&str, &str)]) -> PackValue {
    PackValue::Map(
        p.iter()
            .map(|(k, v)| (k.to_string(), PackValue::String(v.to_string())))
            .collect(),
    )
}

/// Every row of a query in the open transaction, deferred ones pulled.
fn all_rows(
    engine: &mut DbEngine,
    db: Option<&str>,
    q: &str,
    p: &[(&str, &str)],
) -> Result<Vec<String>, EngineError> {
    let mut rows = engine.run(db, q, &params(p))?.rows;
    while engine.deferred_rows() > 0 {
        rows.extend(engine.pull(1000, false)?);
    }
    Ok(rows.iter().map(|r| format!("{r:?}")).collect())
}

/// One autocommit query on `db` (the engine's default when `None`).
fn call(
    engine: &mut DbEngine,
    db: Option<&str>,
    q: &str,
    p: &[(&str, &str)],
) -> Result<Vec<String>, EngineError> {
    engine.begin(db)?;
    match all_rows(engine, db, q, p) {
        Ok(rows) => {
            engine.commit()?;
            Ok(rows)
        }
        Err(e) => {
            let _ = engine.abort();
            Err(e)
        }
    }
}

fn ok(engine: &mut DbEngine, db: Option<&str>, q: &str, p: &[(&str, &str)]) -> Vec<String> {
    call(engine, db, q, p).unwrap_or_else(|e| panic!("{q}: {} {}", e.code, e.message))
}

/// A server restart: the engines' workers let go of the registry, then it is opened again.
fn restart(fx: &mut Fx) -> Arc<Databases> {
    let old = fx.dbs.take().unwrap();
    let start = Instant::now();
    while Arc::strong_count(&old) > 1 {
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "an engine kept the registry"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    drop(old);
    let dbs = Arc::new(Databases::open_all(&fx.config).unwrap());
    fx.dbs = Some(Arc::clone(&dbs));
    dbs
}

const ORDERS: &str = "MATCH (o:Order) RETURN count(o) AS n";

/// A DuckDB file with `n` orders (`o1`..), no payments and no order events, and the lake
/// mapping over it (the labels and link tables the fixture's links name).
fn small_lake(dir: &Path, name: &str, n: usize) -> String {
    let file = dir.join(format!("{name}.duckdb"));
    let mut sql = "CREATE TABLE orders(order_id VARCHAR, customer_id VARCHAR, status VARCHAR, \
                   amount BIGINT, acl_allow VARCHAR[]);
                   CREATE TABLE payments(payment_id VARCHAR, account_id BIGINT);
                   CREATE TABLE order_events(order_id VARCHAR, customer_id VARCHAR, \
                   placed_at VARCHAR, shipped_at VARCHAR);"
        .to_string();
    for i in 1..=n {
        sql += &format!("INSERT INTO orders VALUES ('o{i}', 'c1', 'ok', {i}, NULL);");
    }
    duckdb::Connection::open(&file)
        .unwrap()
        .execute_batch(&sql)
        .unwrap();
    format!(
        r#"{{"version":"1","source":{{"kind":"duckdb","path":{}}},
 "nodes":[{{"label":"Order","table":"orders","key":["order_id"],"properties":{{"status":"status"}}}},
          {{"label":"Payment","table":"payments","key":["payment_id"],"properties":{{}}}}]}}"#,
        json(&file)
    )
}

#[test]
fn online_admin_changes_graphs_while_a_session_reads() {
    let mut fx = fixture(Kind::File).unwrap();
    let dir = fx._dir.path().to_path_buf();
    let mut admin = DbEngine::new(Arc::clone(fx.dbs()), "crm".into()).unwrap();
    // A session with a transaction open on the hybrid graph, before any change.
    let mut reader = DbEngine::new(Arc::clone(fx.dbs()), "crm".into()).unwrap();
    reader.begin(None).unwrap();
    let count = |e: &mut DbEngine| all_rows(e, None, ORDERS, &[]).unwrap().join("");
    assert_eq!(count(&mut reader), "[Int(9)]");

    // create: stored, served, listed.
    let two = small_lake(&dir, "two", 2);
    assert_eq!(
        ok(
            &mut admin,
            None,
            "CALL dbms.vgraph.create('lake2', $m) YIELD name, status",
            &[("m", &two)]
        ),
        [r#"[String("lake2"), String("ok")]"#]
    );
    assert_eq!(ok(&mut admin, Some("lake2"), ORDERS, &[]), ["[Int(2)]"]);
    // show: what create takes back.
    admin.begin_read_only(None).unwrap();
    let shown = admin
        .run(
            None,
            "CALL dbms.vgraph.show('lake2') YIELD mapping",
            &PackValue::Map(vec![]),
        )
        .unwrap();
    let PackValue::String(shown) = &shown.rows[0][0] else {
        panic!("{:?}", shown.rows)
    };
    admin.abort().unwrap();
    let again = [("m", shown.as_str())];
    let copy = "CALL dbms.vgraph.create('copy', $m) YIELD status";
    assert_eq!(ok(&mut admin, None, copy, &again), [r#"[String("ok")]"#]);
    assert_eq!(ok(&mut admin, Some("copy"), ORDERS, &[]), ["[Int(2)]"]);
    ok(&mut admin, None, "CALL dbms.vgraph.drop('copy')", &[]);
    let digest = |e: &mut DbEngine| {
        let list = ok(e, None, "CALL dbms.vgraph.list()", &[]);
        let row = list
            .iter()
            .find(|r| r.starts_with(r#"[String("lake2"), String("duckdb"), String("ok"), String("not_needed"), String(""#))
            .unwrap_or_else(|| panic!("{list:?}"))
            .clone();
        let d = row
            .rsplit("String(\"")
            .next()
            .unwrap()
            .trim_end_matches("\")]")
            .to_string();
        assert!(
            d.len() == 64 && d.chars().all(|c| c.is_ascii_hexdigit()),
            "{row}"
        );
        d
    };
    let first = digest(&mut admin);
    // The same mapping again (whitespace aside) is a no-op: nothing reopened or checked.
    let spaced = format!("  {two}\n");
    let same = "CALL dbms.vgraph.create('lake2', $m, {replace: true}) YIELD status";
    assert_eq!(
        ok(&mut admin, None, same, &[("m", &spaced)]),
        [r#"[String("unchanged")]"#]
    );
    assert_eq!(digest(&mut admin), first);
    // Another mapping is replaced as before, with another digest.
    let renamed = two.replace(
        r#""properties":{"status":"status"}"#,
        r#""properties":{"state":"status"}"#,
    );
    assert_ne!(renamed, two);
    assert_eq!(
        ok(&mut admin, None, same, &[("m", &renamed)]),
        [r#"[String("ok")]"#]
    );
    assert_ne!(digest(&mut admin), first);
    assert_eq!(
        ok(&mut admin, None, same, &[("m", &two)]),
        [r#"[String("ok")]"#]
    );
    assert_eq!(digest(&mut admin), first);
    assert_eq!(ok(&mut admin, Some("lake2"), ORDERS, &[]), ["[Int(2)]"]);
    // An existing name needs replace; a stored graph's name is refused.
    let again = call(
        &mut admin,
        None,
        "CALL dbms.vgraph.create('lake2', $m)",
        &[("m", &two)],
    );
    assert!(again.unwrap_err().message.contains("replace"));
    assert!(call(
        &mut admin,
        None,
        "CALL dbms.vgraph.create('crm', $m)",
        &[("m", &two)]
    )
    .is_err());

    // replace the attached graph: the open transaction keeps what it began with, new ones
    // read the replacement through the attachment.
    let three = small_lake(&dir, "three", 3);
    ok(
        &mut admin,
        None,
        "CALL dbms.vgraph.create('lake', $m, {replace: true}) YIELD status",
        &[("m", &three)],
    );
    assert_eq!(count(&mut reader), "[Int(9)]");
    assert_eq!(ok(&mut admin, None, ORDERS, &[]), ["[Int(3)]"]);

    // drop is refused while attached; detach, then attach another graph online.
    let refused = call(&mut admin, None, "CALL dbms.vgraph.drop('lake')", &[]).unwrap_err();
    assert!(refused.message.contains("detach"), "{}", refused.message);
    assert_eq!(
        ok(
            &mut admin,
            None,
            "CALL db.hybrid.status() YIELD vgraph, status",
            &[]
        ),
        [r#"[String("lake"), String("ok")]"#]
    );
    assert_eq!(
        ok(
            &mut admin,
            None,
            "CALL db.hybrid.detach('lake') YIELD graph, attached",
            &[]
        ),
        [r#"[String("crm"), List([])]"#]
    );
    assert!(ok(&mut admin, None, "CALL db.hybrid.status()", &[]).is_empty());
    let def = r#"{"version":"1","attach":["lake2"],"links":[
        {"type":"PLACED_BY","virtual":"lake2","table":"orders","key":["order_id"],
         "source":{"label":"Order","columns":["order_id"]},
         "target":{"label":"Customer","columns":["customer_id"]}}]}"#;
    assert_eq!(
        ok(
            &mut admin,
            None,
            "CALL db.hybrid.attach($d) YIELD graph, attached AS a",
            &[("d", def)]
        ),
        [r#"[String("crm"), List([String("lake2")])]"#]
    );
    assert_eq!(
        ok(
            &mut admin,
            None,
            "MATCH (:Customer {entity_id:'c1'})<-[:PLACED_BY]-(o:Order) RETURN count(o)",
            &[]
        ),
        ["[Int(2)]"]
    );
    // A definition naming a label the stored catalog lacks is refused, as by `hgraph attach`.
    let bad = def.replace(r#""label":"Customer""#, r#""label":"Nobody""#);
    assert!(call(
        &mut admin,
        None,
        "CALL db.hybrid.attach($d)",
        &[("d", &bad)]
    )
    .is_err());
    assert_eq!(
        ok(
            &mut admin,
            None,
            "CALL dbms.vgraph.drop('lake') YIELD name",
            &[]
        ),
        [r#"[String("lake")]"#]
    );
    assert!(call(&mut admin, Some("lake"), ORDERS, &[]).is_err());
    // The reader's transaction still ends cleanly with the graph it began with.
    assert_eq!(count(&mut reader), "[Int(9)]");
    reader.abort().unwrap();
    drop((admin, reader));

    // A restart reloads the definitions stored online.
    let mut admin = DbEngine::new(restart(&mut fx), "crm".into()).unwrap();
    let list = ok(
        &mut admin,
        None,
        "CALL dbms.vgraph.list() YIELD name, status",
        &[],
    );
    assert_eq!(list, [r#"[String("lake2"), String("ok")]"#]);
    assert_eq!(ok(&mut admin, None, ORDERS, &[]), ["[Int(2)]"]);
}

/// One row with a NULL key once kept the whole source closed, and blamed the credentials.
#[test]
fn a_row_without_a_key_is_left_out_and_reported() {
    let fx = fixture(Kind::File).unwrap();
    let dir = fx._dir.path().to_path_buf();
    let mut admin = DbEngine::new(Arc::clone(fx.dbs()), "crm".into()).unwrap();
    let lake = small_lake(&dir, "gaps", 2);
    let change = |sql: &str| {
        duckdb::Connection::open(dir.join("gaps.duckdb"))
            .unwrap()
            .execute_batch(sql)
            .unwrap();
    };
    change("INSERT INTO orders VALUES (NULL, 'c1', 'ok', 7, NULL), (NULL, 'c1', 'ok', 8, NULL);");
    assert_eq!(
        ok(
            &mut admin,
            None,
            "CALL dbms.vgraph.create('gaps', $m)",
            &[("m", &lake)]
        ),
        [r#"[String("gaps"), String("ok"), String("rows left out (NULL in the key): Order 2")]"#]
    );
    assert_eq!(ok(&mut admin, Some("gaps"), ORDERS, &[]), ["[Int(2)]"]);

    // `setCredentials` runs the same check, and a repeated key is the source's fault, not theirs.
    let parquet = dir.join("orders.parquet");
    let export = |select: &str| {
        duckdb::Connection::open_in_memory()
            .unwrap()
            .execute_batch(&format!(
                "COPY ({select}) TO '{}' (FORMAT parquet);",
                parquet.display()
            ))
            .unwrap();
    };
    export("SELECT * FROM (VALUES ('o1'), (NULL)) AS t(order_id)");
    let files = format!(
        r#"{{"version":"1","source":{{"kind":"files","tables":{{"orders":{{"format":"parquet","path":{}}}}}}},
 "nodes":[{{"label":"Order","table":"orders","key":["order_id"]}}]}}"#,
        json(&parquet)
    );
    ok(
        &mut admin,
        None,
        "CALL dbms.vgraph.create('files', $m)",
        &[("m", &files)],
    );
    let set = "CALL dbms.vgraph.setCredentials('files', \
               {access_key_id: 'synthetic', secret_access_key: 'synthetic-secret'})";
    assert_eq!(
        ok(&mut admin, None, set, &[]),
        [r#"[String("files"), String("ok"), String("rows left out (NULL in the key): Order 1")]"#]
    );
    export("SELECT * FROM (VALUES ('o1'), ('o1')) AS t(order_id)");
    let e = call(&mut admin, None, set, &[]).unwrap_err().message;
    assert!(e.contains("duplicate values in key (order_id)"), "{e}");
    assert!(!e.contains("credentials"), "{e}");
}

#[test]
fn online_admin_needs_an_instance_admin() {
    let fx = fixture(Kind::File).unwrap();
    let mut engine = DbEngine::new_protected(Arc::clone(fx.dbs()), "crm".into()).unwrap();
    let principal = |instance_admin| {
        AccessContext::Authenticated(Principal {
            id: "synthetic-user".into(),
            graphs: [("crm".to_string(), GraphAccess::Write)].into(),
            instance_admin,
            node_visibility: None,
            visibility_delegate: false,
        })
    };
    engine.set_access(principal(false)).unwrap();
    for q in [
        "CALL dbms.vgraph.list()",
        "CALL dbms.vgraph.show('lake')",
        "CALL dbms.vgraph.create('x', '{}')",
        "CALL dbms.vgraph.drop('lake')",
        "CALL dbms.vgraph.setCredentials('lake', {token: 't'})",
        "CALL db.hybrid.attach('{}')",
        "CALL db.hybrid.detach('lake')",
        "CALL db.hybrid.status() YIELD status",
    ] {
        let e = call(&mut engine, None, q, &[]).unwrap_err();
        assert_eq!(
            e.code, "Neo.ClientError.Security.Forbidden",
            "{q}: {}",
            e.message
        );
    }
    // Nothing changed.
    assert!(fx.dbs().hybrid("crm").is_some());
    engine.set_access(principal(true)).unwrap();
    assert_eq!(
        ok(&mut engine, None, "CALL dbms.vgraph.list() YIELD name", &[]),
        [r#"[String("lake")]"#]
    );
    // Only one CALL: the procedures do not compose with other clauses.
    let e = call(
        &mut engine,
        None,
        "CALL dbms.vgraph.list() YIELD name RETURN name",
        &[],
    )
    .unwrap_err();
    assert_eq!(e.code, "Neo.ClientError.Statement.NotSupported");
}

/// An observer (instance admin, read grant) and a read-only transaction change nothing.
#[test]
fn online_changes_need_a_write_grant_and_a_write_transaction() {
    let fx = fixture(Kind::File).unwrap();
    let mut engine = DbEngine::new_protected(Arc::clone(fx.dbs()), "crm".into()).unwrap();
    let principal = |access| {
        AccessContext::Authenticated(Principal {
            id: "synthetic-user".into(),
            graphs: [("crm".to_string(), access)].into(),
            instance_admin: true,
            node_visibility: None,
            visibility_delegate: false,
        })
    };
    let changes = [
        "CALL dbms.vgraph.create('x', '{}')",
        "CALL dbms.vgraph.drop('lake')",
        "CALL dbms.vgraph.setCredentials('lake', {token: 't'})",
        "CALL db.hybrid.attach('{}')",
        "CALL db.hybrid.detach('lake')",
        "CALL db.bulk.begin(['Fresh'], [])",
        "CALL db.bulk.publish('x')",
        "CALL dbms.housekeeping.run()",
    ];
    let denied = |engine: &mut DbEngine, q: &str| {
        let e = engine.run(None, q, &PackValue::Map(vec![])).err().unwrap();
        assert_eq!(
            e.code, "Neo.ClientError.Security.Forbidden",
            "{q}: {}",
            e.message
        );
        engine.abort().unwrap();
    };
    engine.set_access(principal(GraphAccess::Read)).unwrap();
    for q in changes {
        engine.begin(None).unwrap();
        denied(&mut engine, q);
    }
    for q in [
        "CALL dbms.vgraph.list()",
        "CALL dbms.vgraph.show('lake')",
        "CALL db.hybrid.status()",
        "CALL db.bulk.status()",
        "CALL dbms.housekeeping.status()",
    ] {
        ok(&mut engine, None, q, &[]);
    }
    engine.set_access(principal(GraphAccess::Write)).unwrap();
    for q in changes {
        engine.begin_read_only(None).unwrap();
        denied(&mut engine, q);
    }
    assert!(fx.dbs().hybrid("crm").is_some());
    // The same admin in a write transaction is not refused.
    ok(&mut engine, None, "CALL dbms.housekeeping.run()", &[]);
}

/// `scripts/warehouse_it.sh`: credentials set online, per graph, never stored.
#[test]
fn warehouse_online_credentials_per_graph_and_after_a_restart() {
    let Some(mut fx) = fixture(Kind::Redshift) else {
        eprintln!("skipped: BRAINWIRE_WAREHOUSE_IT is not set (run scripts/warehouse_it.sh)");
        return;
    };
    let var = |k: &str| std::env::var(k).unwrap();
    let schema = fx.schema.clone().unwrap();
    // A role PGPASSWORD (postgres's) does not open: only its own password does.
    let role = format!("bw_online_{schema}");
    let password = format!("pw-{}", std::process::id());
    sh(
        std::process::Command::new("docker").args([
            "exec", "-i", &var("WH_PG_CONTAINER"), "psql", "-q", "-U", "postgres", "-v", "ON_ERROR_STOP=1",
        ]),
        &format!(
            "CREATE ROLE {role} LOGIN PASSWORD '{password}'; GRANT USAGE ON SCHEMA {schema} TO {role};
             GRANT SELECT ON ALL TABLES IN SCHEMA {schema} TO {role};"
        ),
    );
    let redshift = format!(
        r#"{{"version":"1","source":{{"kind":"redshift","host":"127.0.0.1","port":{},"database":"postgres",
  "user":"{role}","tables":{{"orders":"{schema}.orders"}}}},
 "nodes":[{{"label":"Order","table":"orders","key":["order_id"],"properties":{{"status":"status"}}}}]}}"#,
        var("PGPORT")
    );
    let mut admin = DbEngine::new(Arc::clone(fx.dbs()), "crm".into()).unwrap();
    assert_eq!(
        ok(
            &mut admin,
            None,
            "CALL dbms.vgraph.create('rs', $m) YIELD status",
            &[("m", &redshift)]
        ),
        [r#"[String("credentials_required")]"#]
    );
    let required = |e: EngineError| {
        assert_eq!(
            e.code, "Neo.TransientError.Database.DatabaseUnavailable",
            "{}",
            e.message
        );
        assert!(
            e.message
                .starts_with("credentials required for virtual graph rs"),
            "{}",
            e.message
        );
    };
    required(call(&mut admin, Some("rs"), ORDERS, &[]).unwrap_err());
    let wrong = call(
        &mut admin,
        None,
        "CALL dbms.vgraph.setCredentials('rs', {user: $u, password: 'pw-not-this-one'})",
        &[("u", &role)],
    )
    .unwrap_err();
    assert!(
        !wrong.message.contains("pw-not-this-one"),
        "{}",
        wrong.message
    );
    assert!(
        wrong
            .message
            .contains("the credentials did not open it: warehouse: redshift rejected the login"),
        "{}",
        wrong.message
    );
    assert_eq!(
        ok(
            &mut admin,
            None,
            "CALL dbms.vgraph.setCredentials('rs', {user: $u, password: $p}) YIELD name, status",
            &[("u", &role), ("p", &password)]
        ),
        [r#"[String("rs"), String("ok")]"#]
    );
    assert_eq!(ok(&mut admin, Some("rs"), ORDERS, &[]), ["[Int(9)]"]);
    let list = ok(&mut admin, None, "CALL dbms.vgraph.list()", &[]);
    assert!(
        list.iter().any(|r| r.starts_with(
            r#"[String("rs"), String("redshift"), String("ok"), String("present"), String(""#
        )),
        "{list:?}"
    );
    // Never on disk.
    let defs = brainwire_virtual::catalog::definitions_dir(&fx.config.server.data_dir);
    for f in std::fs::read_dir(&defs).unwrap() {
        let p = f.unwrap().path();
        if p.is_file() {
            assert!(
                !std::fs::read_to_string(&p)
                    .unwrap_or_default()
                    .contains(&password),
                "{p:?}"
            );
        }
    }

    // Two Databricks workspaces with two tokens: the stand-in wants another token for requests
    // addressed to `localhost`, and the environment's goes only to DATABRICKS_HOST.
    let host = var("WH_DATABRICKS_HOST");
    let port = host.rsplit(':').next().unwrap().to_string();
    let other = format!("localhost:{port}");
    let second = format!("dapi-second-{}", std::process::id());
    sh(
        std::process::Command::new("curl").args([
            "-fsS",
            "--data-binary",
            "@-",
            &format!("http://{host}/mock/config"),
        ]),
        &serde_json::json!({"host_tokens": {other.clone(): second.clone()}}).to_string(),
    );
    let dbx = |h: &str| {
        format!(
            r#"{{"version":"1","source":{{"kind":"databricks","host":"{h}","warehouse_id":"wh1",
  "tables":{{"orders":"{schema}.orders"}}}},
 "nodes":[{{"label":"Order","table":"orders","key":["order_id"],"properties":{{"status":"status"}}}}]}}"#
        )
    };
    // The Redshift fixture loaded nothing into the stand-in: load the same rows.
    let file = fx._dir.path().join("dbx.duckdb");
    duckdb::Connection::open(&file)
        .unwrap()
        .execute_batch(&lake_sql(""))
        .unwrap();
    sh(
        std::process::Command::new("curl").args([
            "-fsS",
            "--data-binary",
            "@-",
            &format!("http://{host}/mock/load"),
        ]),
        &serde_json::json!({"path": file, "schema": schema}).to_string(),
    );
    ok(
        &mut admin,
        None,
        "CALL dbms.vgraph.create('dbx_a', $m)",
        &[("m", &dbx(&host))],
    );
    assert_eq!(
        ok(
            &mut admin,
            None,
            "CALL dbms.vgraph.create('dbx_b', $m) YIELD status",
            &[("m", &dbx(&other))]
        ),
        [r#"[String("credentials_required")]"#]
    );
    let token = var("DATABRICKS_TOKEN");
    assert!(call(
        &mut admin,
        None,
        "CALL dbms.vgraph.setCredentials('dbx_b', {token: $t})",
        &[("t", &token)]
    )
    .is_err());
    ok(
        &mut admin,
        None,
        "CALL dbms.vgraph.setCredentials('dbx_b', {token: $t})",
        &[("t", &second)],
    );
    ok(
        &mut admin,
        None,
        "CALL dbms.vgraph.setCredentials('dbx_a', {token: $t})",
        &[("t", &token)],
    );
    assert_eq!(ok(&mut admin, Some("dbx_a"), ORDERS, &[]), ["[Int(9)]"]);
    assert_eq!(ok(&mut admin, Some("dbx_b"), ORDERS, &[]), ["[Int(9)]"]);
    // Pushing the same mapping again keeps the graph and its online credentials as they are.
    assert_eq!(
        ok(
            &mut admin,
            None,
            "CALL dbms.vgraph.create('dbx_b', $m, {replace: true}) YIELD status",
            &[("m", &dbx(&other))]
        ),
        [r#"[String("unchanged")]"#]
    );
    assert_eq!(ok(&mut admin, Some("dbx_b"), ORDERS, &[]), ["[Int(9)]"]);
    let list = ok(
        &mut admin,
        None,
        "CALL dbms.vgraph.list() YIELD name, credentials",
        &[],
    );
    assert!(
        list.contains(&r#"[String("dbx_b"), String("present")]"#.to_string()),
        "{list:?}"
    );
    // A token of the wrong shape is refused by name, the value never echoed.
    let shape = call(
        &mut admin,
        None,
        "CALL dbms.vgraph.setCredentials('rs', {token: 'tok-secret'})",
        &[],
    )
    .unwrap_err();
    assert!(!shape.message.contains("tok-secret"), "{}", shape.message);
    drop(admin);

    // After a restart the credentials are gone: the graphs that need them say so.
    let mut admin = DbEngine::new(restart(&mut fx), "crm".into()).unwrap();
    let list = ok(
        &mut admin,
        None,
        "CALL dbms.vgraph.list() YIELD name, status, credentials",
        &[],
    );
    for want in [
        r#"[String("rs"), String("credentials_required"), String("required")]"#,
        r#"[String("dbx_b"), String("credentials_required"), String("required")]"#,
        // The environment's token still opens the workspace DATABRICKS_HOST names.
        r#"[String("dbx_a"), String("ok"), String("not_needed")]"#,
    ] {
        assert!(list.contains(&want.to_string()), "{want}: {list:?}");
    }
    required(call(&mut admin, Some("rs"), ORDERS, &[]).unwrap_err());
    ok(
        &mut admin,
        None,
        "CALL dbms.vgraph.setCredentials('rs', {user: $u, password: $p})",
        &[("u", &role), ("p", &password)],
    );
    assert_eq!(ok(&mut admin, Some("rs"), ORDERS, &[]), ["[Int(9)]"]);
}
