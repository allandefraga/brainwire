//! Hybrid graphs M1 (docs/design/2026-12-04-hybrid-graphs.md): the oracle and the engine tests.
//!
//! The oracle loads the hybrid fixture's rows into one stored graph and compares every query of
//! the corpus row for row, for an unrestricted, a restricted and a deny-all reader, against a
//! DuckDB file, a directory of DuckDB files and (when `BRAINWIRE_TEST_DUCKLAKE_EXTENSION_DIR`
//! is set) a DuckLake catalog.
use crate::databases::Databases;
use brainwire_core::acl::ReadVisibility;
use brainwire_core::value::Value;
use brainwire_cypher::{ExecError, ExecutionLimits, Out, QueryTransaction};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    File,
    Dir,
    Lake,
}

// (customer, name, segment, acl)
const CUSTOMERS: &[(&str, &str, &str, Option<&[&str]>)] = &[
    ("c1", "Ana", "retail", Some(&["alice"])),
    ("c2", "Bo", "retail", Some(&["alice", "bob"])),
    ("c3", "Cy", "smb", Some(&["bob"])),
    ("c4", "Di", "smb", Some(&["alice"])),
    ("c5", "Ed", "retail", None),
];
// (order, customer, status, amount, acl)
type OrderRow = (
    &'static str,
    Option<&'static str>,
    &'static str,
    Option<i64>,
    Acl,
);
type Acl = Option<&'static [&'static str]>;
const ORDERS: &[OrderRow] = &[
    ("o1", Some("c1"), "late", Some(10), Some(&["alice"])),
    ("o2", Some("c1"), "ok", Some(20), Some(&["alice"])),
    ("o3", Some("c2"), "late", Some(30), Some(&["bob"])),
    ("o4", Some("c3"), "ok", Some(40), Some(&["alice"])),
    ("o5", Some("c4"), "late", Some(50), Some(&["alice", "bob"])),
    ("o6", Some("c9"), "late", Some(60), Some(&["alice"])),
    ("o7", Some("c2"), "ok", None, Some(&["alice"])),
    ("o8", None, "late", Some(5), Some(&["alice"])),
    ("o9", Some("c5"), "ok", Some(70), None),
];
// (item, order, sku, acl)
const ITEMS: &[(&str, &str, &str, Option<&[&str]>)] = &[
    ("i1", "o1", "A", Some(&["alice"])),
    ("i2", "o1", "B", Some(&["bob"])),
    ("i3", "o3", "A", Some(&["alice"])),
    ("i4", "o5", "C", Some(&["alice"])),
    ("i5", "o2", "A", Some(&["alice"])),
];

fn sql_list(acl: Option<&[&str]>) -> String {
    match acl {
        None => "NULL".into(),
        Some(l) => format!(
            "[{}]",
            l.iter()
                .map(|s| format!("'{s}'"))
                .collect::<Vec<_>>()
                .join(",")
        ),
    }
}

fn sql_opt<T: std::fmt::Display>(v: Option<T>, quote: bool) -> String {
    match v {
        None => "NULL".into(),
        Some(v) if quote => format!("'{v}'"),
        Some(v) => v.to_string(),
    }
}

/// The lake tables, as SQL run on `prefix` (empty, or `lk.` for DuckLake).
fn lake_sql(prefix: &str) -> String {
    let mut sql = format!(
        "CREATE TABLE {prefix}orders(order_id VARCHAR, customer_id VARCHAR, status VARCHAR, amount BIGINT, acl_allow VARCHAR[]);
         CREATE TABLE {prefix}items(item_id VARCHAR, order_id VARCHAR, sku VARCHAR, acl_allow VARCHAR[]);"
    );
    for (o, c, s, a, acl) in ORDERS {
        sql += &format!(
            "INSERT INTO {prefix}orders VALUES ('{o}', {}, '{s}', {}, {});",
            sql_opt(*c, true),
            sql_opt(*a, false),
            sql_list(*acl)
        );
    }
    for (i, o, s, acl) in ITEMS {
        sql += &format!(
            "INSERT INTO {prefix}items VALUES ('{i}', '{o}', '{s}', {});",
            sql_list(*acl)
        );
    }
    sql
}

struct Fx {
    _dir: tempfile::TempDir,
    config: crate::config::Config,
    dbs: Option<Arc<Databases>>,
    /// DuckLake: the writer connection and its catalog name.
    lake_writer: Option<duckdb::Connection>,
}

impl Fx {
    fn dbs(&self) -> &Arc<Databases> {
        self.dbs.as_ref().expect("open")
    }
}

fn ext_dir() -> Option<String> {
    std::env::var("BRAINWIRE_TEST_DUCKLAKE_EXTENSION_DIR").ok()
}

fn run_stored(db: &brainwire_store::db::Database, q: &str) {
    let mut t = QueryTransaction::begin(db).unwrap();
    t.run(q, &BTreeMap::new()).unwrap();
    t.commit().unwrap();
}

fn acl_call(label: &str, id: &str, acl: Option<&[&str]>) -> Option<String> {
    acl.map(|l| {
        format!(
            "CALL db.setNodeAcl({{label:'{label}', entityId:'{id}', allow:[{}]}})",
            l.iter()
                .map(|s| format!("'{s}'"))
                .collect::<Vec<_>>()
                .join(",")
        )
    })
}

/// The stored `crm` graph (customers), the `oracle` graph (everything stored) and the `lake`
/// virtual graph attached to `crm`.
fn fixture(kind: Kind) -> Option<Fx> {
    let dir = tempfile::tempdir().unwrap();
    let mut config = crate::config::Config::default();
    config.server.data_dir = dir.path().join("data");
    config.memory.cache = crate::size::ByteSize(64 << 20);
    config.memory.memtables = crate::size::ByteSize(16 << 20);
    let mut lake_writer = None;
    let (source, table): (String, fn(&str) -> String) = match kind {
        Kind::File => {
            let file = dir.path().join("lake.duckdb");
            duckdb::Connection::open(&file)
                .unwrap()
                .execute_batch(&lake_sql(""))
                .unwrap();
            (
                format!(r#"{{"kind":"duckdb","path":{}}}"#, json(&file)),
                |t: &str| t.to_string(),
            )
        }
        Kind::Dir => {
            let src = dir.path().join("lakedir");
            std::fs::create_dir_all(&src).unwrap();
            duckdb::Connection::open(src.join("sales.duckdb"))
                .unwrap()
                .execute_batch(&lake_sql(""))
                .unwrap();
            (
                format!(r#"{{"kind":"duckdb","path":{}}}"#, json(&src)),
                |t: &str| format!("sales.main.{t}"),
            )
        }
        Kind::Lake => {
            let ext = ext_dir()?;
            let meta_file = dir.path().join("meta.sqlite");
            std::process::Command::new("python3")
                .args([
                    "-c",
                    "import sqlite3,sys; sqlite3.connect(sys.argv[1]).execute('PRAGMA journal_mode=WAL')",
                ])
                .arg(&meta_file)
                .status()
                .unwrap();
            let meta = format!("sqlite:{}", meta_file.display());
            let data = dir.path().join("lakedata");
            std::fs::create_dir_all(&data).unwrap();
            let w = duckdb::Connection::open_in_memory().unwrap();
            w.execute_batch(&format!(
                "SET extension_directory='{ext}'; LOAD ducklake; LOAD sqlite;
                 ATTACH 'ducklake:{meta}' AS lk (DATA_PATH '{}');",
                data.display()
            ))
            .unwrap();
            w.execute_batch(&lake_sql("lk.")).unwrap();
            lake_writer = Some(w);
            config.server.virtual_duckdb_extension_dir = Some(PathBuf::from(&ext));
            (
                format!(
                    r#"{{"kind":"ducklake","catalog":"{meta}","data_path":"{}","snapshot":"latest"}}"#,
                    data.display()
                ),
                |t: &str| t.to_string(),
            )
        }
    };
    let acl = r#""acl":{"allow":"acl_allow"}"#;
    let mapping = format!(
        r#"{{"version":"1","source":{source},"governed":true,
 "nodes":[{{"label":"Order","table":"{o}","key":["order_id"],"properties":{{"status":"status","amount":"amount"}},{acl}}},
          {{"label":"Item","table":"{i}","key":["item_id"],"properties":{{"sku":"sku"}},{acl}}}],
 "edges":[{{"type":"CONTAINS","table":"{i}","key":["item_id"],
   "source":{{"label":"Order","columns":["order_id"]}},"target":{{"label":"Item","columns":["item_id"]}}}}]}}"#,
        o = table("orders"),
        i = table("items"),
    );
    brainwire_virtual::catalog::save(
        &config.server.data_dir,
        "lake",
        &brainwire_virtual::mapping::VirtualMapping::from_json(&mapping).unwrap(),
    )
    .unwrap();
    {
        let dbs = Databases::open_all(&config).unwrap();
        let crm = dbs.create("crm").unwrap();
        let oracle = dbs.create("oracle").unwrap();
        let ontology = |json: &str| -> brainwire_core::schema::GraphMapping {
            serde_json::from_str(json).unwrap()
        };
        let customer = r#"{"label":"Customer","properties":["name","segment","flag"]}"#;
        let knows = r#"{"type":"KNOWS","from":{"label":"Customer"},"to":{"label":"Customer"}}"#;
        crm.apply_ontology(&ontology(&format!(
            r#"{{"version":"1","nodes":[{customer}],"edges":[{knows}]}}"#
        )))
        .unwrap();
        oracle
            .apply_ontology(&ontology(&format!(
                r#"{{"version":"1","nodes":[{customer},
                {{"label":"Order","properties":["order_id","status","amount"]}},
                {{"label":"Item","properties":["item_id","sku"]}}],
              "edges":[{knows},{{"type":"PLACED_BY","from":{{"label":"Order"}},"to":{{"label":"Customer"}},"properties":["order_id"]}},
                       {{"type":"CONTAINS","from":{{"label":"Order"}},"to":{{"label":"Item"}},"properties":["item_id"]}}]}}"#
            )))
            .unwrap();
        for (c, n, s, acl) in CUSTOMERS {
            let create =
                format!("CREATE (:Customer {{entity_id:'{c}', name:'{n}', segment:'{s}'}})");
            run_stored(&crm, &create);
            run_stored(&oracle, &create);
            if let Some(call) = acl_call("Customer", c, *acl) {
                run_stored(&crm, &call);
                run_stored(&oracle, &call);
            }
        }
        // A stored relationship: c1 knows c2 and c3.
        for g in [&crm, &oracle] {
            run_stored(
                g,
                "MATCH (a:Customer {entity_id:'c1'}), (b:Customer) WHERE b.entity_id IN ['c2','c3'] CREATE (a)-[:KNOWS]->(b)",
            );
        }
        for (o, c, s, a, acl) in ORDERS {
            let amount = a.map_or(String::new(), |a| format!(", amount:{a}"));
            run_stored(
                &oracle,
                &format!(
                    "CREATE (:Order {{entity_id:'{o}', order_id:'{o}', status:'{s}'{amount}}})"
                ),
            );
            if let Some(c) = c {
                run_stored(
                    &oracle,
                    &format!(
                        "MATCH (o:Order {{entity_id:'{o}'}}) MATCH (c:Customer {{entity_id:'{c}'}}) CREATE (o)-[:PLACED_BY {{order_id:'{o}'}}]->(c)"
                    ),
                );
            }
            if let Some(call) = acl_call("Order", o, *acl) {
                run_stored(&oracle, &call);
            }
        }
        for (i, o, s, acl) in ITEMS {
            run_stored(
                &oracle,
                &format!(
                    "MATCH (o:Order {{entity_id:'{o}'}}) CREATE (o)-[:CONTAINS {{item_id:'{i}'}}]->(:Item {{entity_id:'{i}', item_id:'{i}', sku:'{s}'}})"
                ),
            );
            if let Some(call) = acl_call("Item", i, *acl) {
                run_stored(&oracle, &call);
            }
        }
    }
    let def = brainwire_virtual::hybrid::HybridDefinition::from_json(&format!(
        r#"{{"version":"1","attach":["lake"],"links":[
            {{"type":"PLACED_BY","virtual":"lake","table":"{o}","key":["order_id"],
              "source":{{"label":"Order","columns":["order_id"]}},
              "target":{{"label":"Customer","columns":["customer_id"]}}}}]}}"#,
        o = table("orders")
    ))
    .unwrap();
    brainwire_virtual::hybrid::save(&config.server.data_dir, "crm", &def).unwrap();
    let dbs = Arc::new(Databases::open_all(&config).unwrap());
    assert!(dbs.hybrid("crm").is_some());
    Some(Fx {
        _dir: dir,
        config,
        dbs: Some(dbs),
        lake_writer,
    })
}

fn json(p: &Path) -> String {
    serde_json::to_string(&p.display().to_string()).unwrap()
}

fn norm_value(v: &Value) -> String {
    match v {
        Value::Float(f) if f.fract() == 0.0 => format!("{}", *f as i64),
        other => format!("{other:?}"),
    }
}

/// A row as text: nodes and relationships by label (type) and properties, not by id.
fn norm(o: &Out) -> String {
    match o {
        Out::Value(v) => norm_value(v),
        Out::Node(n) => format!("({}:{:?})", n.label, n.props),
        Out::Relationship(r) => format!("[{}:{:?}]", r.rel_type, r.props),
        Out::Path(p) => format!("path{}", p.nodes.len()),
        Out::List(l) => format!("[{}]", l.iter().map(norm).collect::<Vec<_>>().join(",")),
        Out::Map(m) => format!(
            "{{{}}}",
            m.iter()
                .map(|(k, v)| format!("{k}:{}", norm(v)))
                .collect::<Vec<_>>()
                .join(",")
        ),
    }
}

fn readers() -> Vec<(&'static str, Option<ReadVisibility>)> {
    let restricted = ReadVisibility {
        allow_all: false,
        deny_all: false,
        principals: vec!["alice".into()],
        allowed_connectors: None,
        open_connectors: vec![],
        entry_strict: false,
        knowledge_grants: None,
    };
    let deny = ReadVisibility {
        deny_all: true,
        ..restricted.clone()
    };
    vec![
        ("unrestricted", None),
        ("restricted", Some(restricted)),
        ("deny-all", Some(deny)),
    ]
}

fn hybrid_txn<'db>(
    fx: &Fx,
    db: &'db brainwire_store::db::Database,
    visibility: Option<ReadVisibility>,
    limits: ExecutionLimits,
) -> QueryTransaction<'db> {
    let attached = fx.dbs().hybrid("crm").unwrap();
    let filtered = visibility.clone().filter(|v| !v.sees_everything());
    let mut t = QueryTransaction::begin_with_limits(db, limits)
        .unwrap()
        .with_attachments(Box::new(attached.begin(filtered, true)));
    if let Some(v) = visibility {
        t = t.with_read_visibility(v).unwrap();
    }
    t
}

fn rows(output: brainwire_cypher::QueryOutput) -> Vec<String> {
    output
        .rows
        .iter()
        .map(|r| r.iter().map(norm).collect::<Vec<_>>().join(" | "))
        .collect()
}

fn run(
    fx: &Fx,
    graph: &str,
    q: &str,
    params: &BTreeMap<String, Value>,
    visibility: Option<ReadVisibility>,
) -> Result<Vec<String>, ExecError> {
    let db = fx.dbs().get(graph).unwrap();
    let mut t = if graph == "crm" {
        hybrid_txn(fx, &db, visibility, ExecutionLimits::default())
    } else {
        let mut t = QueryTransaction::begin(&db).unwrap();
        if let Some(v) = visibility {
            t = t.with_read_visibility(v).unwrap();
        }
        t
    };
    t.run(q, params).map(rows)
}

/// Every query of the corpus has a total `ORDER BY` (or one row), so rows compare in order.
const CORPUS: &[&str] = &[
    // bind join from an entity-id anchor
    "MATCH (c:Customer {entity_id:'c1'})<-[:PLACED_BY]-(o:Order) RETURN o.entity_id AS o, o.status AS s ORDER BY o",
    // bind join from a label scan, local aggregation
    "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) RETURN c.entity_id AS c, count(o) AS n, sum(o.amount) AS total ORDER BY c",
    // virtual anchor (a pushed filter), probe of the stored key
    "MATCH (o:Order)-[:PLACED_BY]->(c:Customer) WHERE o.status = 'late' RETURN c.name AS name, o.amount AS amount ORDER BY name, amount",
    // OPTIONAL MATCH over a bound stored node
    "MATCH (c:Customer) WHERE c.entity_id IN ['c1','c2','c3','c5'] OPTIONAL MATCH (c)<-[:PLACED_BY]-(o:Order) RETURN c.entity_id AS c, o.entity_id AS o ORDER BY c, o",
    // an island of two virtual labels and a named link
    "MATCH (c:Customer)<-[r:PLACED_BY]-(o:Order)-[:CONTAINS]->(i:Item) RETURN c.entity_id AS c, type(r) AS t, r.order_id AS ro, i.sku AS sku ORDER BY c, ro, sku",
    // whole nodes and relationships
    "MATCH (o:Order {status:'late'})-[r:PLACED_BY]->(c:Customer) RETURN o, r, c ORDER BY o.entity_id LIMIT 2",
    // a local filter (arithmetic is not pushed)
    "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) WHERE o.amount * 2 > 50 RETURN sum(o.amount) AS total",
    // a filter across both sides
    "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) WHERE c.segment = 'retail' AND o.amount >= 20 RETURN c.entity_id AS c, o.entity_id AS o ORDER BY c, o",
    // parameters
    "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) WHERE o.status IN $st RETURN count(*) AS n",
    // functions on virtual values
    "MATCH (c:Customer {entity_id:'c1'})<-[:PLACED_BY]-(o:Order) RETURN labels(o) AS l, keys(o) AS k, properties(o) AS p, o:Order AS is_order, o {.status} AS m ORDER BY p.order_id",
    // WITH and collect
    "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) WITH c, collect(o.entity_id) AS os RETURN c.entity_id AS c, size(os) AS n ORDER BY c",
    // DISTINCT and ORDER BY ... LIMIT locally
    "MATCH (o:Order)-[:PLACED_BY]->(c:Customer) RETURN DISTINCT c.segment AS seg ORDER BY seg DESC LIMIT 1",
    // the whole query on the attached graph (rule 5)
    "MATCH (o:Order)-[:CONTAINS]->(i:Item) RETURN o.entity_id AS o, count(i) AS n ORDER BY o",
    // stored only
    "MATCH (c:Customer) RETURN c.entity_id AS c, c.name AS n ORDER BY c",
    // a stored anchor by IN, then the bind join
    "MATCH (c:Customer) WHERE c.entity_id IN ['c2','c4'] MATCH (c)<-[:PLACED_BY]-(o:Order) RETURN c.entity_id AS c, o.amount AS a ORDER BY c, a",
    // no match on the stored side
    "MATCH (c:Customer {entity_id:'missing'})<-[:PLACED_BY]-(o:Order) RETURN count(o) AS n",
];

fn oracle(kind: Kind) {
    let Some(fx) = fixture(kind) else {
        eprintln!("skipped: BRAINWIRE_TEST_DUCKLAKE_EXTENSION_DIR is not set");
        return;
    };
    let params = BTreeMap::from([(
        "st".to_string(),
        Value::List(vec![Value::Str("late".into())]),
    )]);
    let mut checked = 0;
    for (reader, visibility) in readers() {
        for q in CORPUS {
            let want = run(&fx, "oracle", q, &params, visibility.clone())
                .unwrap_or_else(|e| panic!("oracle {reader}: {q}: {e}"));
            let got = run(&fx, "crm", q, &params, visibility.clone())
                .unwrap_or_else(|e| panic!("hybrid {reader}: {q}: {e}"));
            assert_eq!(got, want, "{reader}: {q}");
            checked += 1;
        }
    }
    assert_eq!(checked, CORPUS.len() * 3);
}

#[test]
fn oracle_duckdb_file() {
    oracle(Kind::File);
}

#[test]
fn oracle_duckdb_directory() {
    oracle(Kind::Dir);
}

#[test]
fn oracle_ducklake() {
    oracle(Kind::Lake);
}

#[test]
fn acl_matrix_hides_a_link_when_either_endpoint_is_invisible() {
    let fx = fixture(Kind::File).unwrap();
    let alice = readers()[1].1.clone();
    let p = BTreeMap::new();
    // c3 is bob's: alice cannot see o4's link to it although o4 is hers.
    let q = "MATCH (o:Order {status:'ok'})-[:PLACED_BY]->(c:Customer) RETURN o.entity_id AS o ORDER BY o";
    assert_eq!(
        run(&fx, "crm", q, &p, alice.clone()).unwrap(),
        ["Str(\"o2\")", "Str(\"o7\")"]
    );
    // o3 is bob's: c2's count for alice leaves it out.
    let q = "MATCH (c:Customer {entity_id:'c2'})<-[:PLACED_BY]-(o:Order) RETURN count(o) AS n";
    assert_eq!(run(&fx, "crm", q, &p, alice).unwrap(), ["Int(1)"]);
    assert_eq!(run(&fx, "crm", q, &p, None).unwrap(), ["Int(2)"]);
}

#[test]
fn explain_shows_the_fragments_without_key_values() {
    let fx = fixture(Kind::File).unwrap();
    let out = run(
        &fx,
        "crm",
        "EXPLAIN MATCH (c:Customer {entity_id:'c1'})<-[:PLACED_BY]-(o:Order) RETURN count(o)",
        &BTreeMap::new(),
        None,
    )
    .unwrap();
    let text = out.join("\n");
    assert!(
        text.contains("Anchor") && text.contains("EntityEq"),
        "{text}"
    );
    assert!(
        text.contains("BindJoin") && text.contains("bw_keys") && text.contains("keys 65536"),
        "{text}"
    );
    assert!(!text.contains("'c1'"), "{text}");
    let out = run(
        &fx,
        "crm",
        "EXPLAIN MATCH (o:Order)-[:PLACED_BY]->(c:Customer) WHERE o.status = 'late' RETURN c",
        &BTreeMap::new(),
        None,
    )
    .unwrap()
    .join("\n");
    assert!(
        out.contains("VirtualAnchor") && out.contains("probe Customer"),
        "{out}"
    );
}

#[test]
fn writes_that_read_virtual_labels_are_refused() {
    let fx = fixture(Kind::File).unwrap();
    let p = BTreeMap::new();
    for (q, needle) in [
        (
            "CREATE (:Order {entity_id:'x'})",
            "label Order is virtual (graph lake)",
        ),
        (
            "MATCH (c:Customer {entity_id:'c1'})<-[:PLACED_BY]-(o:Order) SET c.flag = true",
            "writes in a statement that reads a virtual label",
        ),
    ] {
        match run(&fx, "crm", q, &p, None) {
            Err(ExecError::External { code, message }) => {
                assert_eq!(code, "Neo.ClientError.Statement.NotSupported");
                assert!(message.contains(needle), "{message}");
            }
            other => panic!("{q}: {other:?}"),
        }
    }
    // Stored writes still work in a hybrid graph.
    run(&fx, "crm", "CREATE (:Customer {entity_id:'c8'})", &p, None).unwrap();
}

#[test]
fn ambiguous_patterns_are_refused() {
    let fx = fixture(Kind::File).unwrap();
    let e = run(
        &fx,
        "crm",
        "MATCH (n) RETURN count(n)",
        &BTreeMap::new(),
        None,
    )
    .unwrap_err();
    assert!(e.to_string().contains("without a label or type"), "{e}");
}

#[test]
fn a_bind_join_batches_more_than_64_keys_through_the_key_table() {
    let fx = fixture(Kind::File).unwrap();
    let db = fx.dbs().get("crm").unwrap();
    // 200 more customers, each with no orders, plus the fixture's.
    let mut t = QueryTransaction::begin(&db).unwrap();
    t.run(
        "UNWIND range(1, 200) AS i CREATE (:Customer {entity_id: 'x' + toString(i)})",
        &BTreeMap::new(),
    )
    .unwrap();
    t.commit().unwrap();
    let q = "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) RETURN count(o) AS n";
    assert_eq!(
        run(&fx, "crm", q, &BTreeMap::new(), None).unwrap(),
        ["Int(7)"]
    );
}

#[test]
fn a_lake_that_failed_to_load_leaves_stored_queries_working() {
    let fx = fixture(Kind::File).unwrap();
    let mut fx = fx;
    fx.dbs = None;
    std::fs::remove_file(fx._dir.path().join("lake.duckdb")).unwrap();
    fx.dbs = Some(Arc::new(Databases::open_all(&fx.config).unwrap()));
    let p = BTreeMap::new();
    let db = fx.dbs().get("crm").unwrap();
    let mut t = hybrid_txn(&fx, &db, None, ExecutionLimits::default());
    let stored = t
        .run("MATCH (c:Customer) RETURN count(c) AS n", &p)
        .map(rows)
        .unwrap();
    assert_eq!(stored, ["Int(5)"]);
    match t.run(
        "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) RETURN count(o)",
        &p,
    ) {
        Err(ExecError::External { code, message }) => {
            assert_eq!(code, "Neo.TransientError.General.DatabaseUnavailable");
            assert!(message.contains("'lake'"), "{message}");
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_deadline_interrupts_a_running_fragment() {
    let fx = fixture(Kind::File).unwrap();
    let db = fx.dbs().get("crm").unwrap();
    let limits = ExecutionLimits {
        timeout: Some(Duration::from_millis(300)),
        ..ExecutionLimits::default()
    };
    let mut t = hybrid_txn(&fx, &db, None, limits);
    // A fragment joining the order table with itself many times over: slow in DuckDB.
    let slow = "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order), (a:Order), (b:Order), (d:Order), (e:Order), (f:Order), (g:Order), (h:Order), (k:Order) \
                WHERE a.status = 'late' RETURN count(*)";
    let started = Instant::now();
    let e = t.run(slow, &BTreeMap::new()).unwrap_err();
    assert!(matches!(e, ExecError::TimedOut), "{e:?}");
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "{:?}",
        started.elapsed()
    );
}

#[test]
fn a_transaction_reads_one_snapshot_on_both_sides() {
    let Some(fx) = fixture(Kind::Lake) else {
        eprintln!("skipped: BRAINWIRE_TEST_DUCKLAKE_EXTENSION_DIR is not set");
        return;
    };
    let db = fx.dbs().get("crm").unwrap();
    let p = BTreeMap::new();
    let q = "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) RETURN count(o) AS n";
    let mut t = hybrid_txn(&fx, &db, None, ExecutionLimits::default());
    assert_eq!(t.run(q, &p).map(rows).unwrap(), ["Int(7)"]);
    // A lake commit and a stored commit after the first read.
    fx.lake_writer
        .as_ref()
        .unwrap()
        .execute_batch("INSERT INTO lk.orders VALUES ('o10', 'c6', 'ok', 1, ['alice']), ('o11', 'c1', 'ok', 1, ['alice']);")
        .unwrap();
    run_stored(&db, "CREATE (:Customer {entity_id:'c6'})");
    assert_eq!(t.run(q, &p).map(rows).unwrap(), ["Int(7)"]);
    drop(t);
    let mut fresh = hybrid_txn(&fx, &db, None, ExecutionLimits::default());
    assert_eq!(fresh.run(q, &p).map(rows).unwrap(), ["Int(9)"]);
}

fn not_supported(r: Result<Vec<String>, ExecError>, needle: &str) {
    match r {
        Err(ExecError::External { code, message }) => {
            assert_eq!(code, "Neo.ClientError.Statement.NotSupported", "{message}");
            assert!(message.contains(needle), "{message}");
        }
        other => panic!("expected NotSupported ({needle}), got {other:?}"),
    }
}

#[test]
fn pattern_predicates_with_a_virtual_part_are_refused_and_delete_nothing() {
    let fx = fixture(Kind::File).unwrap();
    let p = BTreeMap::new();
    for q in [
        "MATCH (c:Customer) WHERE (c)<-[:PLACED_BY]-(:Order) RETURN c.entity_id AS c",
        "MATCH (c:Customer) WHERE exists((c)<-[:PLACED_BY]-(:Order {status:'late'})) RETURN c.entity_id AS c",
        "MATCH (o:Order) WHERE (o)-[:CONTAINS]->(:Item) RETURN o.entity_id AS o",
        "MATCH (c:Customer) RETURN c.entity_id AS c, exists((c)<-[:PLACED_BY]-()) AS e",
        "MATCH (c:Customer) WITH c ORDER BY exists((c)<-[:PLACED_BY]-()) RETURN c.entity_id AS c",
        "MATCH (c:Customer) WHERE (c)--() RETURN count(c) AS n",
        "MATCH (c:Customer) WHERE NOT (c)<-[:PLACED_BY]-(:Order) SET c.flag = true RETURN count(*) AS n",
        "MATCH (c:Customer) WHERE NOT (c)<-[:PLACED_BY]-(:Order) DETACH DELETE c RETURN count(*) AS n",
        "MATCH (c:Customer) SET c.flag = exists((c)<-[:PLACED_BY]-()) RETURN count(*) AS n",
    ] {
        not_supported(run(&fx, "crm", q, &p, None), "pattern predicates with a virtual part");
    }
    let count = "MATCH (c:Customer) WHERE c.flag IS NULL RETURN count(c) AS n";
    assert_eq!(run(&fx, "crm", count, &p, None).unwrap(), ["Int(5)"]);
    // Over stored parts only, pattern predicates still work, also beside a virtual MATCH.
    for q in [
        "MATCH (c:Customer) WHERE (c)-[:KNOWS]->(:Customer) RETURN c.entity_id AS c ORDER BY c",
        "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) WHERE NOT (c)<-[:KNOWS]-(:Customer) RETURN o.entity_id AS o ORDER BY o",
    ] {
        for (reader, v) in readers() {
            let want = run(&fx, "oracle", q, &p, v.clone()).unwrap();
            assert_eq!(run(&fx, "crm", q, &p, v).unwrap(), want, "{reader}: {q}");
        }
    }
}

/// Reopens the fixture's server state after `damage` changed the data directory, and checks
/// that the attachment is kept in a failed state: stored-only queries run, queries reading
/// the attached graph fail with DatabaseUnavailable (never match nothing).
fn reopen_failed(damage: impl FnOnce(&Path)) {
    let mut fx = fixture(Kind::File).unwrap();
    fx.dbs = None;
    damage(&fx.config.server.data_dir);
    fx.dbs = Some(Arc::new(Databases::open_all(&fx.config).unwrap()));
    assert!(
        fx.dbs().hybrid("crm").is_some(),
        "the attachment disappeared"
    );
    let p = BTreeMap::new();
    for q in [
        "MATCH (c:Customer) RETURN count(c) AS n",
        "MATCH (c:Customer)-[:KNOWS]->(d:Customer) RETURN count(d) AS n",
    ] {
        run(&fx, "crm", q, &p, None).unwrap();
    }
    for q in [
        "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) RETURN count(o) AS n",
        // A bind join with no keys still names the attached graph.
        "MATCH (c:Customer {entity_id:'missing'})<-[:PLACED_BY]-(o:Order) RETURN count(o) AS n",
        "MATCH (o:Order) RETURN count(o) AS n",
    ] {
        match run(&fx, "crm", q, &p, None) {
            Err(ExecError::External { code, .. }) => {
                assert_eq!(
                    code, "Neo.TransientError.General.DatabaseUnavailable",
                    "{q}"
                )
            }
            other => panic!("{q}: {other:?}"),
        }
    }
}

#[test]
fn an_invalid_virtual_definition_keeps_the_attachment_failed() {
    reopen_failed(|data| {
        let dir = brainwire_virtual::catalog::definitions_dir(data);
        std::fs::write(dir.join("lake.json"), b"{ not json").unwrap();
    });
}

#[test]
fn a_removed_virtual_definition_keeps_the_attachment_failed() {
    reopen_failed(|data| {
        brainwire_virtual::catalog::remove(data, "lake").unwrap();
    });
}

#[test]
fn an_unreadable_hybrid_definition_keeps_the_attachment_failed() {
    reopen_failed(|data| {
        let dir = brainwire_virtual::hybrid::definitions_dir(data);
        std::fs::write(dir.join("crm.json"), b"{ not json").unwrap();
    });
}

#[test]
fn an_entity_id_anchor_in_where_plans_a_bind_join() {
    let fx = fixture(Kind::File).unwrap();
    let p = BTreeMap::from([("k".to_string(), Value::Str("c1".into()))]);
    for q in [
        "EXPLAIN MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) WHERE c.entity_id = $k AND o.status = 'late' RETURN o",
        "EXPLAIN MATCH (c:Customer {entity_id: $k})<-[:PLACED_BY]-(o:Order) WHERE o.status = 'late' RETURN o",
    ] {
        let text = run(&fx, "crm", q, &p, None).unwrap().join("\n");
        assert!(text.contains("EntityEq") && text.contains("BindJoin"), "{q}\n{text}");
        assert!(!text.contains("VirtualAnchor"), "{q}\n{text}");
    }
    let q = "MATCH (c:Customer)<-[:PLACED_BY]-(o:Order) WHERE c.entity_id = $k AND o.status = 'late' RETURN o.entity_id AS o";
    for (reader, v) in readers() {
        let want = run(&fx, "oracle", q, &p, v.clone()).unwrap();
        assert_eq!(run(&fx, "crm", q, &p, v).unwrap(), want, "{reader}");
    }
}

/// The session's cancellation flag (set by the server when it gives up on a RUN) interrupts a
/// running fragment, and a query run whole on the attached graph (rule 5).
#[test]
fn a_cancellation_interrupts_a_running_fragment_and_a_whole_query() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let fx = fixture(Kind::File).unwrap();
    let db = fx.dbs().get("crm").unwrap();
    let many = (0..12)
        .map(|i| format!("(x{i}:Order)"))
        .collect::<Vec<_>>()
        .join(", ");
    for q in [
        // A virtual anchor (pushed filter), then the stored probe.
        format!("MATCH (c:Customer)<-[:PLACED_BY]-(o:Order), {many} WHERE x0.status = 'late' RETURN count(*)"),
        // Rule 5: the whole query on the attached graph.
        format!("MATCH {many} RETURN count(*)"),
    ] {
        let mut t = hybrid_txn(&fx, &db, None, ExecutionLimits::default());
        let cancel = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&cancel);
        let setter = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(300));
            flag.store(true, Ordering::Release);
        });
        let started = Instant::now();
        let result = t.run_lazy_leased_with_access(
            &q,
            &BTreeMap::new(),
            brainwire_cypher::QueryAccess::UNRESTRICTED,
            &mut |_| true,
            cancel,
            &mut |_, _, _| true,
        );
        setter.join().unwrap();
        assert!(matches!(result, Err(ExecError::TimedOut)), "{q}: {result:?}");
        assert!(started.elapsed() < Duration::from_secs(5), "{q}: {:?}", started.elapsed());
    }
}
