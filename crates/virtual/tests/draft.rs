#![cfg(feature = "duckdb-engine")]
//! `vgraph draft`: proposed mappings against schemas whose relationships are known.
use brainwire_cypher::{ExecutionLimits, ExternalQueryBudget, Out, QueryMemoryPool};
use brainwire_virtual::check::check_source;
use brainwire_virtual::draft::{draft, Draft};
use brainwire_virtual::duck::{DuckOptions, DuckSource};
use brainwire_virtual::graph::VirtualGraph;
use brainwire_virtual::mapping::{SnapshotSpec, SourceSpec, VirtualMapping};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

fn options() -> DuckOptions {
    DuckOptions {
        memory_limit_mib: 512,
        threads: 2,
        extension_dir: None,
        spill: None,
    }
}

/// The draft of a DuckDB file made by `sql`: the same twice, accepted by the check `vgraph
/// create` runs once it went through text, and free of the values given.
fn drafted(sql: &str) -> (tempfile::TempDir, Draft) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("s.duckdb");
    duckdb::Connection::open(&path)
        .unwrap()
        .execute_batch(sql)
        .unwrap();
    let spec = SourceSpec::DuckDb { path };
    let d = draft(&spec, &options()).unwrap();
    let again = draft(&spec, &options()).unwrap();
    assert_eq!((&d.mapping, &d.notes), (&again.mapping, &again.notes));
    let json = serde_json::to_string_pretty(&d.mapping).unwrap();
    let parsed = VirtualMapping::from_json(&json).unwrap();
    parsed.validate().unwrap();
    let source = DuckSource::open(&parsed.source, &options()).unwrap();
    check_source(&parsed, &source).unwrap();
    let notes = d.notes.join("\n");
    assert!(!json.contains("ZZZ") && !notes.contains("ZZZ"), "{notes}");
    (dir, d)
}

/// `table(columns)->target` per link of the draft; a table of pairs gives one per end.
fn links(d: &Draft) -> BTreeSet<String> {
    let table = |label: &str| &d.mapping.vertex(label).unwrap().table;
    let mut out = BTreeSet::new();
    for e in &d.mapping.edges {
        let ends = match d.mapping.nodes.iter().any(|n| n.table == e.table) {
            true => vec![&e.target],
            false => vec![&e.source, &e.target],
        };
        for end in ends {
            let columns = end.columns.join(",");
            out.insert(format!("{}({columns})->{}", e.table, table(&end.label)));
        }
    }
    out
}

fn run(d: &Draft, q: &str) -> i64 {
    let g = VirtualGraph::open("d", d.mapping.clone(), &options()).unwrap();
    let mut budget = ExternalQueryBudget::begin(
        &ExecutionLimits::default(),
        &Arc::new(QueryMemoryPool::new(1 << 30)),
        Arc::new(AtomicBool::new(false)),
    )
    .unwrap();
    let out = g
        .begin(None)
        .unwrap()
        .run(q, &BTreeMap::new(), &mut budget)
        .unwrap();
    match &out.rows[0][0] {
        Out::Value(brainwire_core::value::Value::Int(n)) => *n,
        o => panic!("{o:?}"),
    }
}

fn noted(d: &Draft, all: &[&str]) {
    let hit = d.notes.iter().any(|n| all.iter().all(|a| n.contains(a)));
    assert!(hit, "{all:?} not in {:#?}", d.notes);
}

const DECLARED: &str = "
 CREATE TABLE customers(id INT PRIMARY KEY, name VARCHAR, password_hash VARCHAR, api_token VARCHAR);
 CREATE TABLE products(sku VARCHAR PRIMARY KEY, title VARCHAR, blob BLOB);
 CREATE TABLE orders(id INT PRIMARY KEY, buyer INT REFERENCES customers(id), day DATE);
 CREATE TABLE order_items(order_id INT REFERENCES orders(id), sku VARCHAR REFERENCES products(sku),
   qty INT, PRIMARY KEY(order_id, sku));
 INSERT INTO customers VALUES (1,'ZZZ','ZZZ','ZZZ'),(2,'ZZZ','ZZZ','ZZZ');
 INSERT INTO products VALUES ('a','ZZZ',NULL),('b','ZZZ',NULL);
 INSERT INTO orders VALUES (10,1,'2026-01-01'),(11,1,'2026-01-02'),(12,2,NULL);
 INSERT INTO order_items VALUES (10,'a',1),(10,'b',2),(11,'a',3);";

#[test]
fn declared_keys_are_the_mapping() {
    let (_dir, d) = drafted(DECLARED);
    let want = [
        "order_items(order_id)->orders",
        "order_items(sku)->products",
        "orders(buyer)->customers",
    ];
    assert_eq!(links(&d), want.map(String::from).into());
    // The table of pairs is a relationship with its own property, not a node.
    assert!(d.mapping.vertex("OrderItem").is_none());
    assert_eq!(
        run(
            &d,
            "MATCH (:Order)-[r:ORDER_ITEM]->(:Product) RETURN sum(r.qty)"
        ),
        6
    );
    assert_eq!(
        run(
            &d,
            "MATCH (c:Customer)<-[:BUYER]-(o:Order) WHERE c.id = 1 RETURN count(o)"
        ),
        2
    );
    let json = serde_json::to_string(&d.mapping).unwrap();
    assert!(!json.contains("password") && !json.contains("token"));
    noted(&d, &["customers.password_hash", "looks like a secret"]);
    noted(&d, &["products.blob", "type is not supported"]);
    noted(&d, &["high confidence", "BUYER", "declared foreign key"]);
}

/// No keys declared, names as most people write them.
const NAMED: &str = "
 CREATE TABLE customers AS SELECT i AS id, 'ZZZ' AS name FROM range(1, 101) t(i);
 CREATE TABLE employees AS SELECT i AS employee_id, CASE WHEN i > 1 THEN i // 2 END AS manager_id
   FROM range(1, 31) t(i);
 CREATE TABLE orders AS SELECT i AS id, 1 + i % 100 AS customer_id, 1 + i % 30 AS employee_id
   FROM range(1, 501) t(i);
 CREATE TABLE shipments AS SELECT o AS order_id, s AS seq_no, 'ZZZ' AS carrier
   FROM range(1, 201) a(o), range(1, 4) b(s);
 CREATE TABLE shipment_events AS SELECT row_number() OVER () AS id, order_id, seq_no
   FROM shipments, range(2);
 CREATE TABLE imported_notes AS SELECT i AS id, 90000 + i AS customer_id FROM range(1, 51) t(i);
 CREATE TABLE returns(id INT, order_id BIGINT, reason VARCHAR);
 CREATE TABLE log AS SELECT 'ZZZ' AS line FROM range(5);";
const NAMED_TRUTH: [&str; 6] = [
    "employees(manager_id)->employees",
    "orders(customer_id)->customers",
    "orders(employee_id)->employees",
    "shipments(order_id)->orders",
    "shipment_events(order_id,seq_no)->shipments",
    "returns(order_id)->orders",
];

#[test]
fn undeclared_keys_are_found_by_name_and_checked_in_the_data() {
    let (_dir, d) = drafted(NAMED);
    let found = links(&d);
    for want in NAMED_TRUTH {
        assert!(found.contains(want), "{want} not in {found:#?}");
    }
    assert!(!found.contains("imported_notes(customer_id)->customers"));
    noted(&d, &["left out imported_notes(customer_id)", "0 of 50"]);
    noted(&d, &["low confidence", "returns(order_id)", "no values"]);
    noted(&d, &["skipped table log"]);
    noted(&d, &["key shipments(order_id, seq_no)"]);
    assert_eq!(
        run(
            &d,
            "MATCH (:Order)-[r:ORDER_CUSTOMER|CUSTOMER]->(:Customer) RETURN count(r)"
        ),
        500
    );
}

/// Prefixes, other languages, columns without a hint, stale rows, a column that lies.
const MESSY: &str = "
 CREATE TABLE tb_cliente AS SELECT i AS cod_cliente, 'ZZZ' AS nome FROM range(1, 201) t(i);
 CREATE TABLE tb_vendedor AS SELECT i AS id, 'ZZZ' AS nome FROM range(1, 21) t(i);
 CREATE TABLE tb_pedido AS SELECT i AS id, 1 + i % 200 AS id_cliente, 1 + i % 20 AS vendedor,
   'r' || (i % 5) AS regiao_ref FROM range(1, 1001) t(i);
 CREATE TABLE regions AS SELECT 'r' || i AS code, 'ZZZ' AS label FROM range(5) t(i);
 CREATE TABLE \"Invoice\" AS SELECT i AS \"InvoiceId\", i AS \"PedidoId\",
   1 + i % 250 AS billing_cliente_id FROM range(1, 801) t(i);
 CREATE TABLE tasks AS SELECT i AS id, 1 + i % 20 AS owner_id, CASE WHEN i > 9 THEN i // 10 END AS parent_id,
   i % 4 AS status_id FROM range(1, 101) t(i);
 CREATE TABLE devices AS SELECT 'd-' || md5(i::VARCHAR) AS serial FROM range(50) t(i);
 CREATE TABLE readings AS SELECT i AS id, 'd-' || md5((i % 50)::VARCHAR) AS source_key, i * 1.5 AS v
   FROM range(400) t(i);
 CREATE TABLE archive AS SELECT i AS id, 5000 + i AS invoice_id FROM range(1, 41) t(i);";
/// Written from the statements above, before any run.
const MESSY_TRUTH: [&str; 8] = [
    "tb_pedido(id_cliente)->tb_cliente",
    "tb_pedido(vendedor)->tb_vendedor",
    "tb_pedido(regiao_ref)->regions",
    "Invoice(PedidoId)->tb_pedido",
    "Invoice(billing_cliente_id)->tb_cliente",
    "tasks(owner_id)->tb_vendedor",
    "tasks(parent_id)->tasks",
    "readings(source_key)->devices",
];

#[test]
fn precision_and_recall_on_known_schemas() {
    let declared = [
        "order_items(order_id)->orders",
        "order_items(sku)->products",
        "orders(buyer)->customers",
    ];
    // The fewest relationships it finds and the most it gets wrong.
    for (name, sql, truth, (least, most)) in [
        ("declared", DECLARED, &declared[..], (3, 0)),
        ("named", NAMED, &NAMED_TRUTH[..], (6, 1)),
        ("messy", MESSY, &MESSY_TRUTH[..], (7, 0)),
    ] {
        let (_dir, d) = drafted(sql);
        let found = links(&d);
        let truth: BTreeSet<String> = truth.iter().map(|s| s.to_string()).collect();
        let hit = found.intersection(&truth).count();
        println!(
            "{name}: precision {hit}/{} recall {hit}/{}; wrong {:?}; missed {:?}\n  {}",
            found.len(),
            truth.len(),
            found.difference(&truth).collect::<Vec<_>>(),
            truth.difference(&found).collect::<Vec<_>>(),
            d.notes.join("\n  ")
        );
        assert!(hit >= least, "{name}: {hit} found");
        assert!(found.len() - hit <= most, "{name}: {found:#?}");
    }
}

#[test]
fn a_ducklake_is_drafted_and_other_sources_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let e = draft(
        &SourceSpec::DuckDb {
            path: dir.path().into(),
        },
        &options(),
    );
    assert!(e.err().unwrap().to_string().contains("one DuckDB file"));
    let Ok(ext) = std::env::var("BRAINWIRE_TEST_DUCKLAKE_EXTENSION_DIR") else {
        // CI must never turn a missing extension directory into a silent pass.
        assert!(
            std::env::var_os("CI").is_none(),
            "BRAINWIRE_TEST_DUCKLAKE_EXTENSION_DIR must be set in CI"
        );
        eprintln!("skipped: BRAINWIRE_TEST_DUCKLAKE_EXTENSION_DIR is not set");
        return;
    };
    let at = |n: &str| dir.path().join(n).display().to_string();
    std::fs::create_dir_all(at("data")).unwrap();
    duckdb::Connection::open_in_memory()
        .unwrap()
        .execute_batch(&format!(
            "SET extension_directory='{ext}'; LOAD ducklake; LOAD sqlite;
             ATTACH 'ducklake:sqlite:{}' AS lk (DATA_PATH '{}'); USE lk;
             CREATE SCHEMA crm;
             CREATE TABLE crm.accounts AS SELECT i AS id FROM range(10) t(i);
             CREATE TABLE deals AS SELECT i AS id, i % 10 AS account_id FROM range(40) t(i);",
            at("meta.sqlite"),
            at("data")
        ))
        .unwrap();
    let spec = SourceSpec::DuckLake {
        catalog: format!("sqlite:{}", at("meta.sqlite")),
        data_path: Some(at("data")),
        snapshot: SnapshotSpec::Latest,
        s3: None,
    };
    let options = DuckOptions {
        extension_dir: Some(ext.into()),
        ..options()
    };
    let d = draft(&spec, &options).unwrap();
    assert_eq!(
        links(&d),
        BTreeSet::from(["deals(account_id)->crm.accounts".to_string()])
    );
    check_source(&d.mapping, &DuckSource::open(&spec, &options).unwrap()).unwrap();
}
