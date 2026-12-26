#![cfg(feature = "duckdb-engine")]
use brainwire_core::acl::ReadVisibility;
use brainwire_core::value::Value;
use brainwire_cypher::{ExecutionLimits, ExternalQueryBudget, Out, QueryMemoryPool, QueryOutput};
use brainwire_virtual::duck::{DuckOptions, DuckSource};
use brainwire_virtual::error::VirtualError;
use brainwire_virtual::graph::{VirtualGraph, VirtualTxn};
use brainwire_virtual::mapping::VirtualMapping;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

const SETUP: &str = "
CREATE TABLE customers(customer_id BIGINT, name VARCHAR, segment VARCHAR,
    acl_allow VARCHAR[], acl_deny VARCHAR[], acl_cids VARCHAR[]);
INSERT INTO customers VALUES
 (1, 'Ana', 'smb', ['user:a'], []::VARCHAR[], ['c1']),
 (2, 'Zoë', 'ent', ['user:a','user:b'], ['user:a'], ['c1']),
 (3, NULL, 'smb', ['user:b'], NULL, NULL),
 (4, 'Dan', 'ent', ['user:a'], NULL, ['c9']),
 (5, 'Eve', NULL, NULL, NULL, NULL);
CREATE TABLE products(sku VARCHAR, name VARCHAR, acl_allow VARCHAR[]);
INSERT INTO products VALUES ('A-1','Anvil',['user:a','user:b']), ('B-2','Bolt',['user:a','user:b']), ('é-3','Café',['user:a','user:b']);
CREATE TABLE order_lines(line_id BIGINT, customer_id BIGINT, sku VARCHAR, quantity BIGINT);
INSERT INTO order_lines VALUES (1,1,'A-1',2), (2,1,'A-1',3), (3,2,'B-2',1), (4,1,'B-2',5);
CREATE TABLE regions(country VARCHAR, code BIGINT, title VARCHAR, acl_allow VARCHAR[]);
INSERT INTO regions VALUES ('BR',1,'Sul',['user:a']), ('PT',2,'Açores',['user:a']);
";

/// An ungoverned mapping declares no ACL columns (validation refuses them).
fn mapping_json(governed: bool, extra_col: &str) -> String {
    let acl = |cols: &str| {
        if governed {
            format!(r#","acl":{{{cols}}}"#)
        } else {
            String::new()
        }
    };
    let (c, a) = (
        acl(r#""allow":"acl_allow","deny":"acl_deny","connector_ids":"acl_cids""#),
        acl(r#""allow":"acl_allow""#),
    );
    format!(
        r#"{{"version":"1","source":{{"kind":"duckdb","path":"PATH"}},"governed":{governed},
 "nodes":[
  {{"label":"Customer","table":"customers","key":["customer_id"],
    "properties":{{"name":"name","segment":"segment"{extra_col}}}{c}}},
  {{"label":"Product","table":"products","key":["sku"],"properties":{{"name":"name"}}{a}}},
  {{"label":"Region","table":"regions","key":["country","code"],"properties":{{"title":"title"}}{a}}}],
 "edges":[{{"type":"BOUGHT","table":"order_lines","key":["line_id"],
   "source":{{"label":"Customer","columns":["customer_id"]}},
   "target":{{"label":"Product","columns":["sku"]}},
   "properties":{{"quantity":"quantity"}}}}]}}"#
    )
}

fn options() -> DuckOptions {
    DuckOptions {
        memory_limit_mib: 512,
        threads: 2,
        extension_dir: None,
        spill: None,
    }
}

fn graph_in(dir: &Path, setup: &str, json: &str) -> VirtualGraph {
    let path = dir.join("shop.duckdb");
    let c = duckdb::Connection::open(&path).unwrap();
    c.execute_batch(setup).unwrap();
    drop(c);
    let m = VirtualMapping::from_json(&json.replace("PATH", &path.to_string_lossy())).unwrap();
    VirtualGraph::open("shop", m, &options()).unwrap()
}

fn graph(dir: &Path) -> VirtualGraph {
    graph_in(dir, SETUP, &mapping_json(false, ""))
}

fn governed(dir: &Path) -> VirtualGraph {
    graph_in(dir, SETUP, &mapping_json(true, ""))
}

fn pool() -> Arc<QueryMemoryPool> {
    Arc::new(QueryMemoryPool::new(1 << 30))
}

fn budget() -> ExternalQueryBudget {
    ExternalQueryBudget::begin(
        &ExecutionLimits::default(),
        &pool(),
        Arc::new(AtomicBool::new(false)),
    )
    .unwrap()
}

fn go(
    txn: &mut VirtualTxn,
    q: &str,
    params: &[(&str, Value)],
) -> Result<QueryOutput, VirtualError> {
    let params: BTreeMap<String, Value> = params
        .iter()
        .map(|(k, v)| (k.to_string(), v.clone()))
        .collect();
    txn.run(q, &params, &mut budget())
}

fn rows(g: &VirtualGraph, q: &str) -> Vec<Vec<Out>> {
    go(&mut g.begin(None).unwrap(), q, &[]).unwrap().rows
}

fn int(i: i64) -> Out {
    Out::Value(Value::Int(i))
}

fn st(s: &str) -> Out {
    Out::Value(Value::Str(s.into()))
}

fn vis(principals: &[&str], connectors: Option<&[&str]>) -> ReadVisibility {
    ReadVisibility {
        principals: principals.iter().map(|s| s.to_string()).collect(),
        allowed_connectors: connectors.map(|c| c.iter().map(|s| s.to_string()).collect()),
        ..Default::default()
    }
}

fn count(g: &VirtualGraph, v: &ReadVisibility, q: &str) -> i64 {
    let out = go(&mut g.begin(Some(v)).unwrap(), q, &[]).unwrap();
    match &out.rows[0][0] {
        Out::Value(Value::Int(i)) => *i,
        o => panic!("{o:?}"),
    }
}

#[test]
fn returns_nodes_with_stable_element_ids() {
    let d = tempfile::tempdir().unwrap();
    let g = graph(d.path());
    let r = rows(
        &g,
        "MATCH (c:Customer {customer_id: 1})-[b:BOUGHT]->(p:Product {sku: 'A-1'}) RETURN c, b, p, c ORDER BY b.quantity",
    );
    assert_eq!(r.len(), 2);
    let Out::Node(c) = &r[0][0] else { panic!() };
    assert_eq!(c.label, "Customer");
    assert_eq!(c.element_id.as_deref(), Some("v:Customer:1"));
    assert_eq!(c.id.partition(), 511);
    assert_eq!(c.props["name"], Value::Str("Ana".into()));
    assert_eq!(c.props["entity_id"], Value::Str("1".into()));
    assert_eq!(c.props["customer_id"], Value::Int(1));
    // The same node twice in a RUN is one NodeId; different nodes differ.
    assert_eq!(r[0][0], r[0][3]);
    let Out::Node(c2) = &r[1][0] else { panic!() };
    assert_eq!(c.id, c2.id);
    let Out::Node(p) = &r[0][2] else { panic!() };
    assert_eq!(p.element_id.as_deref(), Some("v:Product:A-1"));
    assert_ne!(p.id, c.id);
    let Out::Relationship(b) = &r[0][1] else {
        panic!()
    };
    assert_eq!(b.rel_type, "BOUGHT");
    assert!(b.element_id.starts_with("v:BOUGHT:"));
    assert_eq!(b.start_element_id.as_deref(), Some("v:Customer:1"));
    assert_eq!(b.end_element_id.as_deref(), Some("v:Product:A-1"));
    assert_eq!(b.start, c.id);
    assert_eq!(b.end, p.id);
    assert_eq!(b.props["quantity"], Value::Int(2).clone());
    // NULL properties are omitted, like stored nodes.
    let r = rows(&g, "MATCH (c:Customer {customer_id: 3}) RETURN c");
    let Out::Node(c) = &r[0][0] else { panic!() };
    assert!(!c.props.contains_key("name"));
    assert_eq!(c.props["segment"], Value::Str("smb".into()));
}

#[test]
fn repeated_pairs_are_distinct_relationships() {
    let d = tempfile::tempdir().unwrap();
    let g = graph(d.path());
    let r = rows(
        &g,
        "MATCH (c:Customer {customer_id: 1})-[b:BOUGHT]->(p:Product {sku: 'A-1'}) RETURN b ORDER BY b.quantity",
    );
    assert_eq!(r.len(), 2);
    let (Out::Relationship(a), Out::Relationship(b)) = (&r[0][0], &r[1][0]) else {
        panic!()
    };
    assert_eq!(a.element_id, "v:BOUGHT:1");
    assert_eq!(b.element_id, "v:BOUGHT:2");
    assert_ne!(a.id, b.id);
    assert_eq!(a.start, b.start);
}

#[test]
fn governed_reader_sees_only_visible_rows() {
    let d = tempfile::tempdir().unwrap();
    let g = governed(d.path());
    let n = "MATCH (c:Customer) RETURN count(c)";
    let e = "MATCH (c:Customer)-[b:BOUGHT]->(p:Product) RETURN count(b)";
    assert_eq!(count(&g, &vis(&["user:a"], None), n), 2); // 1 and 4
    assert_eq!(count(&g, &vis(&["user:b"], None), n), 2); // 2 and 3
    assert_eq!(count(&g, &vis(&["user:a"], Some(&["c1"])), n), 1); // connector c9 filtered
    assert_eq!(count(&g, &vis(&["user:a"], None), e), 3);
    assert_eq!(count(&g, &vis(&["user:b"], None), e), 1);
    let all = ReadVisibility {
        allow_all: true,
        ..Default::default()
    };
    assert_eq!(count(&g, &all, n), 5);
    // Returned nodes are exactly the visible ones.
    let out = go(
        &mut g.begin(Some(&vis(&["user:a"], None))).unwrap(),
        "MATCH (c:Customer) RETURN c ORDER BY c.customer_id",
        &[],
    )
    .unwrap();
    let ids: Vec<_> = out
        .rows
        .iter()
        .map(|r| match &r[0] {
            Out::Node(n) => n.element_id.clone().unwrap(),
            o => panic!("{o:?}"),
        })
        .collect();
    assert_eq!(ids, ["v:Customer:1", "v:Customer:4"]);
    // No visibility means no filter.
    assert_eq!(rows(&g, n), vec![vec![int(5)]]);
}

#[test]
fn ungoverned_graph_is_invisible_to_restricted_readers() {
    // Like a stored graph, rows without ACL metadata are hidden from every restricted policy.
    let d = tempfile::tempdir().unwrap();
    let g = graph(d.path());
    let n = "MATCH (c:Customer) RETURN count(c)";
    let e = "MATCH (c:Customer)-[b:BOUGHT]->(p:Product) RETURN count(b)";
    for v in [vis(&["user:nobody"], None), vis(&["user:a"], Some(&["c1"]))] {
        assert_eq!(count(&g, &v, n), 0);
        assert_eq!(count(&g, &v, e), 0);
        let out = go(
            &mut g.begin(Some(&v)).unwrap(),
            "MATCH (c:Customer) OPTIONAL MATCH (c)-[:BOUGHT]->(p:Product) RETURN c, p",
            &[],
        )
        .unwrap();
        assert!(out.rows.is_empty(), "{:?}", out.rows);
    }
    let all = ReadVisibility {
        allow_all: true,
        ..Default::default()
    };
    assert_eq!(count(&g, &all, n), 5);
    assert_eq!(count(&g, &all, e), 4);
    let out = go(
        &mut g.begin(Some(&all)).unwrap(),
        "MATCH (r:Region) RETURN r ORDER BY r.code",
        &[],
    )
    .unwrap();
    assert_eq!(out.rows.len(), 2);
    assert_eq!(rows(&g, n), vec![vec![int(5)]]);
}

#[test]
fn explain_returns_sql_without_running() {
    let d = tempfile::tempdir().unwrap();
    let g = graph(d.path());
    let out = go(
        &mut g.begin(None).unwrap(),
        "  explain MATCH (c:Customer) WHERE c.customer_id = $id RETURN c.name",
        &[("id", Value::Int(1))],
    )
    .unwrap();
    assert_eq!(out.fields, ["tier", "source", "snapshot", "sql", "cache"]);
    assert_eq!(out.rows.len(), 1);
    assert_eq!(out.rows[0][0], st("pushdown"));
    assert_eq!(out.rows[0][1], st("duckdb"));
    assert_eq!(out.rows[0][2], Out::Value(Value::Null));
    let Out::Value(Value::Str(sql)) = &out.rows[0][3] else {
        panic!()
    };
    assert!(sql.contains("\"customers\""), "{sql}");
}

#[test]
fn writes_are_read_only() {
    let d = tempfile::tempdir().unwrap();
    let g = graph(d.path());
    for q in [
        "CREATE (c:Customer {customer_id: 9})",
        "MATCH (c:Customer) SET c.name = 'x'",
        "MATCH (c:Customer) DETACH DELETE c",
        "MERGE (c:Customer {customer_id: 9})",
    ] {
        let e = go(&mut g.begin(None).unwrap(), q, &[]).unwrap_err();
        assert!(matches!(e, VirtualError::ReadOnly), "{q}: {e:?}");
    }
}

#[test]
fn unsupported_construct_is_named() {
    let d = tempfile::tempdir().unwrap();
    let g = graph(d.path());
    let e = go(
        &mut g.begin(None).unwrap(),
        "MATCH (a:Customer)-[:BOUGHT*1..2]->(b) RETURN a",
        &[],
    )
    .unwrap_err();
    // The refusal names the construct and what to do instead.
    assert!(e.to_string().contains("write each hop"), "{e}");
    match e {
        VirtualError::Unsupported { construct } => assert!(construct.contains("variable-length")),
        o => panic!("{o:?}"),
    }
    let e = go(
        &mut g.begin(None).unwrap(),
        "MATCH (a:Customer) RETURN percentileCont(a.customer_id, 0.5) AS p",
        &[],
    )
    .unwrap_err()
    .to_string();
    assert!(e.contains("aggregate function") && e.contains("SQL"), "{e}");
}

#[test]
fn null_if_is_empty_to_boolean_and_standard_deviations_follow_cypher() {
    let d = tempfile::tempdir().unwrap();
    let g = graph(d.path());
    let r = rows(
        &g,
        "MATCH (c:Customer) WHERE c.customer_id IN [1, 2, 3] \
         RETURN c.customer_id AS id, nullIf(c.segment, 'smb') AS s, isEmpty(c.name) AS e, \
         toBoolean(' TRUE ') AS t, toBoolean('x') AS x, toBoolean(c.customer_id - 1) AS i \
         ORDER BY id",
    );
    let (null, b) = (Out::Value(Value::Null), |v| Out::Value(Value::Bool(v)));
    assert_eq!(
        r,
        vec![
            vec![
                int(1),
                null.clone(),
                b(false),
                b(true),
                null.clone(),
                b(false)
            ],
            vec![int(2), st("ent"), b(false), b(true), null.clone(), b(true)],
            vec![
                int(3),
                null.clone(),
                null.clone(),
                b(true),
                null.clone(),
                b(true)
            ],
        ]
    );
    let r = rows(
        &g,
        "MATCH (c:Customer)-[b:BOUGHT]->(:Product) \
         RETURN c.customer_id AS id, stDev(b.quantity) AS s, stDevP(b.quantity) AS p ORDER BY id",
    );
    let f = |o: &Out| match o {
        Out::Value(Value::Float(f)) => *f,
        o => panic!("{o:?}"),
    };
    // 2, 3, 5 and a single 1: one value has no spread, as on a stored graph.
    assert!((f(&r[0][1]) - (7.0f64 / 3.0).sqrt()).abs() < 1e-12, "{r:?}");
    assert!(
        (f(&r[0][2]) - (14.0f64 / 9.0).sqrt()).abs() < 1e-12,
        "{r:?}"
    );
    assert_eq!((f(&r[1][1]), f(&r[1][2])), (0.0, 0.0));
}

#[test]
fn parse_error_is_a_syntax_error() {
    let d = tempfile::tempdir().unwrap();
    let g = graph(d.path());
    let e = go(&mut g.begin(None).unwrap(), "MATCH (", &[]).unwrap_err();
    assert!(matches!(e, VirtualError::Syntax(_)), "{e:?}");
    assert_eq!(e.code(), "Neo.ClientError.Statement.SyntaxError");
    assert!(e.to_string().contains("at byte"), "{e}");
}

#[test]
fn dropped_column_is_reported_by_name() {
    let d = tempfile::tempdir().unwrap();
    let g = graph_in(
        d.path(),
        SETUP,
        &mapping_json(false, r#","vip":"vip_flag""#),
    );
    let e = go(
        &mut g.begin(None).unwrap(),
        "MATCH (c:Customer) RETURN c",
        &[],
    )
    .unwrap_err();
    let VirtualError::Source(m) = e else {
        panic!("{e:?}")
    };
    assert!(
        m.contains("shop") && m.contains("customers") && m.contains("vip_flag"),
        "{m}"
    );
}

#[test]
fn query_errors_from_the_source_are_client_errors() {
    // Not `Neo.TransientError.*`: a driver would retry these forever.
    let d = tempfile::tempdir().unwrap();
    let g = graph(d.path());
    let err = |q: &str| go(&mut g.begin(None).unwrap(), q, &[]).unwrap_err();
    let e = err("MATCH (c:Customer) RETURN sum(c.customer_id * 9223372036854775807) AS s");
    assert_eq!(
        e.code(),
        "Neo.ClientError.Statement.ArithmeticError",
        "{e:?}"
    );
    let e = err("MATCH (c:Customer) RETURN c, count(*) ORDER BY c.name");
    assert_eq!(e.code(), "Neo.ClientError.Statement.SyntaxError", "{e:?}");
    // Not blamed on a table that is there.
    assert!(!e.to_string().contains("missing"), "{e}");
}

#[test]
fn mismatched_param_type_follows_cypher() {
    let d = tempfile::tempdir().unwrap();
    let g = graph(d.path());
    let out = go(
        &mut g.begin(None).unwrap(),
        "MATCH (c:Customer) WHERE c.customer_id = $id RETURN c",
        &[("id", Value::Str("1".into()))],
    )
    .unwrap();
    assert!(out.rows.is_empty());
}

#[test]
fn oversized_result_is_the_memory_error() {
    let d = tempfile::tempdir().unwrap();
    let g = graph(d.path());
    let mut b = ExternalQueryBudget::begin(
        &ExecutionLimits {
            memory_bytes: 200,
            timeout: None,
        },
        &pool(),
        Arc::new(AtomicBool::new(false)),
    )
    .unwrap();
    let e = g
        .begin(None)
        .unwrap()
        .run("MATCH (c:Customer) RETURN c", &BTreeMap::new(), &mut b)
        .unwrap_err();
    assert!(matches!(e, VirtualError::Memory(_)), "{e:?}");
}

const SLOW: &str = "MATCH (a:Customer), (b:Customer), (c:Customer) WHERE a.name < b.name AND b.name < c.name RETURN count(*)";

fn big_graph(dir: &Path) -> VirtualGraph {
    let setup = "CREATE TABLE customers(customer_id BIGINT, name VARCHAR, segment VARCHAR,
        acl_allow VARCHAR[], acl_deny VARCHAR[], acl_cids VARCHAR[]);
        INSERT INTO customers SELECT i, CAST(i AS VARCHAR), 's', NULL, NULL, NULL FROM range(4000) t(i);
        CREATE TABLE products(sku VARCHAR, name VARCHAR, acl_allow VARCHAR[]);
        CREATE TABLE order_lines(line_id BIGINT, customer_id BIGINT, sku VARCHAR, quantity BIGINT);
        CREATE TABLE regions(country VARCHAR, code BIGINT, title VARCHAR, acl_allow VARCHAR[]);";
    graph_in(dir, setup, &mapping_json(false, ""))
}

/// Runs the slow query; the interrupt fires `after` from now, as the server will on a deadline
/// or a cancellation.
fn interrupted(timeout: Option<std::time::Duration>) -> VirtualError {
    let d = tempfile::tempdir().unwrap();
    let g = big_graph(d.path());
    let mut b = ExternalQueryBudget::begin(
        &ExecutionLimits {
            memory_bytes: usize::MAX,
            timeout,
        },
        &pool(),
        Arc::new(AtomicBool::new(false)),
    )
    .unwrap();
    let mut txn = g.begin(None).unwrap();
    let handle = txn.interrupt_handle();
    let start = std::time::Instant::now();
    let t = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(400));
        handle.interrupt();
    });
    let e = txn.run(SLOW, &BTreeMap::new(), &mut b).unwrap_err();
    t.join().unwrap();
    assert!(start.elapsed() < std::time::Duration::from_secs(5));
    e
}

#[test]
fn timeout_interrupts_the_source() {
    let e = interrupted(Some(std::time::Duration::from_millis(200)));
    assert!(matches!(e, VirtualError::TimedOut), "{e:?}");
    assert_eq!(e.code(), "Neo.ClientError.Statement.ExecutionTimedOut");
}

#[test]
fn cancellation_without_deadline_is_cancelled() {
    let e = interrupted(None);
    assert!(matches!(e, VirtualError::Cancelled), "{e:?}");
    let e = interrupted(Some(std::time::Duration::from_secs(3600)));
    assert!(matches!(e, VirtualError::Cancelled), "{e:?}");
}

#[test]
fn entity_id_anchor_round_trips_unicode_and_composite_keys() {
    let d = tempfile::tempdir().unwrap();
    let g = graph(d.path());
    let r = rows(&g, "MATCH (p:Product) RETURN p.name, p ORDER BY p.sku");
    let Out::Node(p) = &r[2][1] else { panic!() };
    assert_eq!(p.element_id.as_deref(), Some("v:Product:é-3"));
    let r = rows(&g, "MATCH (r:Region) RETURN r ORDER BY r.code");
    let Out::Node(reg) = &r[1][0] else { panic!() };
    assert_eq!(reg.element_id.as_deref(), Some("v:Region:[\"PT\",2]"));
    // The entity_id of a returned node anchors the same node again.
    let Value::Str(id) = reg.props["entity_id"].clone() else {
        panic!()
    };
    let back = go(
        &mut g.begin(None).unwrap(),
        "MATCH (r:Region {entity_id: $e}) RETURN r.title",
        &[("e", Value::Str(id))],
    );
    match back {
        Ok(o) => assert_eq!(o.rows, vec![vec![st("Açores")]]),
        Err(e) => panic!("{e:?}"),
    }
    let r = rows(&g, "MATCH (p:Product {entity_id: 'é-3'}) RETURN p.name");
    assert_eq!(r, vec![vec![st("Café")]]);
}

#[test]
fn zero_row_aggregates_follow_cypher() {
    let d = tempfile::tempdir().unwrap();
    let g = graph(d.path());
    let r = rows(
        &g,
        "MATCH (c:Customer {customer_id: 99})-[b:BOUGHT]->(p:Product) \
         RETURN count(b) AS n, sum(b.quantity) AS s, avg(b.quantity) AS a, collect(p.name) AS l",
    );
    assert_eq!(
        r,
        vec![vec![
            int(0),
            int(0),
            Out::Value(Value::Null),
            Out::Value(Value::List(vec![]))
        ]]
    );
    let r = rows(
        &g,
        "MATCH (c:Customer {customer_id: 99}) RETURN c.segment AS seg, count(c) AS n",
    );
    assert!(r.is_empty());
}

#[test]
fn optional_match_returns_null_for_missing() {
    let d = tempfile::tempdir().unwrap();
    let g = graph(d.path());
    let r = rows(
        &g,
        "MATCH (c:Customer) WHERE c.customer_id IN [1, 3] \
         OPTIONAL MATCH (c)-[b:BOUGHT]->(p:Product {sku: 'A-1'}) \
         RETURN c.customer_id AS id, p, b ORDER BY id, b.quantity",
    );
    assert_eq!(r.len(), 3);
    assert_eq!(r[0][0], int(1));
    assert!(matches!(r[0][1], Out::Node(_)));
    assert!(matches!(r[0][2], Out::Relationship(_)));
    assert_eq!(r[2][0], int(3));
    assert_eq!(r[2][1], Out::Value(Value::Null));
    assert_eq!(r[2][2], Out::Value(Value::Null));
}

#[test]
fn unmatched_optional_variables_are_null_everywhere() {
    let d = tempfile::tempdir().unwrap();
    let g = graph(d.path());
    let null = || Out::Value(Value::Null);
    // Customers 3 and 4 bought nothing; there is no region XX (a composite key).
    let r = rows(
        &g,
        "MATCH (c:Customer) WHERE c.customer_id IN [3, 4] \
         OPTIONAL MATCH (c)-[b:BOUGHT]->(p:Product) \
         OPTIONAL MATCH (x:Region {country: 'XX'}) \
         RETURN c.customer_id AS id, labels(p), type(b), p:Product, elementId(b), \
                labels(x), x:Region, elementId(x), x.entity_id ORDER BY id",
    );
    let unmatched = |id| {
        let mut row = vec![int(id)];
        row.resize(9, null());
        row
    };
    assert_eq!(r, vec![unmatched(3), unmatched(4)]);
    // They group like any other value.
    let r = rows(
        &g,
        "MATCH (c:Customer) OPTIONAL MATCH (c)-[b:BOUGHT]->(p:Product) \
         RETURN type(b) AS t, p:Product AS isp, count(*) AS n ORDER BY t",
    );
    assert_eq!(
        r,
        vec![
            vec![st("BOUGHT"), Out::Value(Value::Bool(true)), int(4)],
            vec![null(), null(), int(3)]
        ]
    );
    // Matched variables keep their values.
    let r = rows(
        &g,
        "MATCH (c:Customer {customer_id: 2}) OPTIONAL MATCH (c)-[b:BOUGHT]->(p:Product) \
         OPTIONAL MATCH (x:Region {country: 'PT'}) \
         RETURN labels(p), type(b), p:Product, elementId(x), x.entity_id",
    );
    assert_eq!(
        r,
        vec![vec![
            Out::Value(Value::List(vec![Value::Str("Product".into())])),
            st("BOUGHT"),
            Out::Value(Value::Bool(true)),
            st("v:Region:[\"PT\",2]"),
            st("[\"PT\",2]"),
        ]]
    );
}

#[test]
fn with_carried_node_rematches() {
    let d = tempfile::tempdir().unwrap();
    let g = governed(d.path());
    let r = rows(
        &g,
        "MATCH (c:Customer {customer_id: 1}) WITH c MATCH (c)-[b:BOUGHT]->(p:Product) \
         RETURN c, count(b) AS n",
    );
    assert_eq!(r.len(), 1);
    let Out::Node(c) = &r[0][0] else { panic!() };
    assert_eq!(c.element_id.as_deref(), Some("v:Customer:1"));
    assert_eq!(r[0][1], int(3));
    // Governed: the carried node is rechecked too.
    let v = vis(&["user:a"], None);
    let out = go(
        &mut g.begin(Some(&v)).unwrap(),
        "MATCH (c:Customer {customer_id: 1}) WITH c MATCH (c)-[b:BOUGHT]->(p:Product) RETURN c, count(b) AS n",
        &[],
    )
    .unwrap();
    assert_eq!(out.rows[0][1], int(3));
}

#[test]
fn names_that_differ_only_by_case_stay_apart() {
    // SQL identifiers are case-insensitive in DuckDB; Cypher names are not.
    let d = tempfile::tempdir().unwrap();
    let g = graph(d.path());
    let r = rows(
        &g,
        "MATCH (c:Customer {customer_id: 1}), (C:Customer {customer_id: 2}) WITH c, C \
         RETURN c.name, C.name",
    );
    assert_eq!(r, vec![vec![st("Ana"), st("Zoë")]]);
    let r = rows(
        &g,
        "MATCH (c:Customer {customer_id: 1}) WITH c.name AS n, c.segment AS N RETURN n, N",
    );
    assert_eq!(r, vec![vec![st("Ana"), st("smb")]]);
    let r = rows(
        &g,
        "MATCH (c:Customer {customer_id: 1}) \
         OPTIONAL MATCH (c)-[b:BOUGHT]->(p:Product {sku: 'A-1'}), (c)-[B:BOUGHT]->(P:Product {sku: 'B-2'}) \
         RETURN p.name, P.name, b.quantity + B.quantity AS q ORDER BY q",
    );
    assert_eq!(
        r,
        vec![
            vec![st("Anvil"), st("Bolt"), int(7)],
            vec![st("Anvil"), st("Bolt"), int(8)]
        ]
    );
}

#[test]
fn a_table_named_like_a_generated_cte_is_still_the_table() {
    // Generated CTE names must never shadow a source table, whatever it is called.
    let d = tempfile::tempdir().unwrap();
    let g = graph_in(
        d.path(),
        "CREATE TABLE dual(id BIGINT, x VARCHAR); INSERT INTO dual VALUES (1, 'one');",
        r#"{"version":"1","source":{"kind":"duckdb","path":"PATH"},
            "nodes":[{"label":"Dual","table":"dual","key":["id"],"properties":{"x":"x"}}]}"#,
    );
    let r = rows(&g, "OPTIONAL MATCH (d:Dual {id: 1}) RETURN d.x");
    assert_eq!(r, vec![vec![st("one")]]);
}

#[test]
fn temporal_columns_read_as_iso_text() {
    // Dates and timestamps are ISO-8601 strings in Cypher, as in a stored graph: every
    // comparison, function, key and entity id sees the same text a returned value carries.
    let d = tempfile::tempdir().unwrap();
    let g = graph_in(
        d.path(),
        "CREATE TABLE events(happened TIMESTAMP, day DATE, seen TIMESTAMPTZ, title VARCHAR);
         INSERT INTO events VALUES
          (TIMESTAMP '2024-03-05 01:02:03.5', DATE '2024-03-05', TIMESTAMPTZ '2024-03-05 01:02:03+02', 'a'),
          (TIMESTAMP '2024-04-01 00:00:00', DATE '2024-04-01', NULL, 'b');
         CREATE TABLE follows(id BIGINT, src TIMESTAMP, dst TIMESTAMP);
         INSERT INTO follows VALUES (1, TIMESTAMP '2024-03-05 01:02:03.5', TIMESTAMP '2024-04-01 00:00:00');",
        r#"{"version":"1","source":{"kind":"duckdb","path":"PATH"},
            "nodes":[{"label":"Event","table":"events","key":["happened"],
                      "properties":{"day":"day","seen":"seen","title":"title"}}],
            "edges":[{"type":"NEXT","table":"follows","key":["id"],
                      "source":{"label":"Event","columns":["src"]},
                      "target":{"label":"Event","columns":["dst"]}}]}"#,
    );
    let q = |q: &str| rows(&g, q);
    assert_eq!(
        q("MATCH (e:Event) WHERE e.day = '2024-03-05' RETURN e.title"),
        vec![vec![st("a")]]
    );
    assert_eq!(
        q("MATCH (e:Event) WHERE e.day STARTS WITH '2024-04' RETURN e.title, toLower(e.day)"),
        vec![vec![st("b"), st("2024-04-01")]]
    );
    assert_eq!(
        q("MATCH (e:Event) WHERE e.seen = '2024-03-04T23:02:03Z' RETURN e.seen, e.happened"),
        vec![vec![
            st("2024-03-04T23:02:03Z"),
            st("2024-03-05T01:02:03.5")
        ]]
    );
    // A TIMESTAMP key: the node's entity id anchors it again, and elementId matches.
    let r = q("MATCH (e:Event {title: 'a'}) RETURN e, elementId(e), e.entity_id");
    let Out::Node(e) = &r[0][0] else {
        panic!("{r:?}")
    };
    assert_eq!(
        e.element_id.as_deref(),
        Some("v:Event:2024-03-05T01:02:03.5")
    );
    assert_eq!(r[0][1], st("v:Event:2024-03-05T01:02:03.5"));
    assert_eq!(r[0][2], st("2024-03-05T01:02:03.5"));
    let back = go(
        &mut g.begin(None).unwrap(),
        "MATCH (e:Event {entity_id: $id}) RETURN e.title",
        &[("id", e.props["entity_id"].clone())],
    )
    .unwrap();
    assert_eq!(back.rows, vec![vec![st("a")]]);
    // Temporal endpoint columns still join temporal keys.
    assert_eq!(
        q("MATCH (a:Event)-[n:NEXT]->(b:Event) RETURN a.title, b.title, b.happened"),
        vec![vec![st("a"), st("b"), st("2024-04-01T00:00:00")]]
    );
}

#[test]
fn union_dedupes() {
    let d = tempfile::tempdir().unwrap();
    let g = graph(d.path());
    let q = |all: &str| {
        format!(
            "MATCH (c:Customer) WHERE c.customer_id <= 2 RETURN c.segment AS s \
             UNION {all} MATCH (c:Customer) WHERE c.customer_id = 3 RETURN c.segment AS s"
        )
    };
    let mut distinct: Vec<_> = rows(&g, &q("")).into_iter().map(|r| r[0].clone()).collect();
    distinct.sort_by_key(|o| format!("{o:?}"));
    assert_eq!(distinct, vec![st("ent"), st("smb")]);
    assert_eq!(rows(&g, &q("ALL")).len(), 3);
}

#[test]
fn virtual_node_ids_fit_a_bolt_integer() {
    let d = tempfile::tempdir().unwrap();
    let g = graph(d.path());
    let r = rows(
        &g,
        "MATCH (c:Customer)-[b:BOUGHT]->(p:Product) RETURN c, b, p",
    );
    assert!(!r.is_empty());
    for row in r {
        let mut ids = vec![];
        match (&row[0], &row[1], &row[2]) {
            (Out::Node(c), Out::Relationship(b), Out::Node(p)) => {
                ids.extend([c.id, p.id, b.start, b.end]);
            }
            o => panic!("{o:?}"),
        }
        for id in ids {
            assert!(i64::try_from(id.0).is_ok(), "{id:?}");
        }
    }
}

#[test]
fn labels_folds_return_constants_and_null_for_absent_variables() {
    let d = tempfile::tempdir().unwrap();
    let g = graph(d.path());
    let r = rows(
        &g,
        "MATCH (c:Customer {customer_id: 3}) OPTIONAL MATCH (c)-[:BOUGHT]->(p:Product) \
         RETURN labels(c)[0], labels(c)[1], size(labels(c)), 'Customer' IN labels(c), \
                any(l IN labels(c) WHERE l = 'Customer'), none(l IN labels(c) WHERE l = 'Customer'), \
                labels(p)[0], size(labels(p)), 'Product' IN labels(p), any(l IN labels(p) WHERE true)",
    );
    let null = || Out::Value(Value::Null);
    let b = |v| Out::Value(Value::Bool(v));
    assert_eq!(
        r,
        vec![vec![
            st("Customer"),
            null(),
            int(1),
            b(true),
            b(true),
            b(false),
            null(),
            null(),
            null(),
            null()
        ]]
    );
}

#[test]
fn undirected_typed_relationship_reads_the_one_possible_orientation() {
    let d = tempfile::tempdir().unwrap();
    let g = graph(d.path());
    let q = "MATCH (p:Product {sku: 'B-2'})-[r:BOUGHT]-(c) RETURN c.customer_id AS id, r.quantity AS q ORDER BY id";
    assert_eq!(
        rows(&g, q),
        vec![vec![int(1), int(5)], vec![int(2), int(1)]]
    );
    // An impossible label pair matches nothing.
    assert!(rows(
        &g,
        "MATCH (a:Customer)-[r:BOUGHT]-(b:Customer) RETURN count(r) AS c"
    )
    .iter()
    .all(|r| r[0] == int(0)));
}

#[test]
fn undirected_self_typed_relationship_returns_a_self_loop_once() {
    let d = tempfile::tempdir().unwrap();
    let setup = "
CREATE TABLE people(id VARCHAR, name VARCHAR);
INSERT INTO people VALUES ('a','Ana'), ('b','Bo'), ('c','Cy');
CREATE TABLE knows(edge_id VARCHAR, from_id VARCHAR, to_id VARCHAR);
INSERT INTO knows VALUES ('k1','a','b'), ('k2','b','a'), ('k3','c','c'), ('k4','a','c');";
    let json = r#"{"version":"1","source":{"kind":"duckdb","path":"PATH"},"governed":false,
 "nodes":[{"label":"Person","table":"people","key":["id"],"properties":{"name":"name"}}],
 "edges":[{"type":"KNOWS","table":"knows","key":["edge_id"],
   "source":{"label":"Person","columns":["from_id"]},
   "target":{"label":"Person","columns":["to_id"]},"properties":{}}]}"#;
    let g = graph_in(d.path(), setup, json);
    let r = rows(
        &g,
        "MATCH (a:Person {id: 'c'})-[r:KNOWS]-(b) RETURN b.id AS b, r.edge_id AS e ORDER BY e",
    );
    assert_eq!(r, vec![vec![st("c"), st("k3")], vec![st("a"), st("k4")]]);
    let r = rows(
        &g,
        "MATCH (a:Person {id: 'a'})-[r:KNOWS]-(b) RETURN b.id AS b, r.edge_id AS e ORDER BY e",
    );
    assert_eq!(
        r,
        vec![
            vec![st("b"), st("k1")],
            vec![st("b"), st("k2")],
            vec![st("c"), st("k4")]
        ]
    );
    // The relationship still reports its stored direction.
    let r = rows(
        &g,
        "MATCH (a:Person {id: 'b'})-[r:KNOWS]-(b {id: 'a'}) RETURN r.edge_id AS e ORDER BY e",
    );
    assert_eq!(r, vec![vec![st("k1")], vec![st("k2")]]);
}

// ---- Phase 2: catalog inspection answered from the mapping

fn names(rows: &[Vec<Out>]) -> Vec<String> {
    rows.iter()
        .map(|r| match &r[0] {
            Out::Value(Value::Str(s)) => s.clone(),
            o => panic!("{o:?}"),
        })
        .collect()
}

#[test]
fn adapter_discovery_calls_answer_from_the_mapping() {
    let d = tempfile::tempdir().unwrap();
    let g = graph(d.path());
    let components = rows(
        &g,
        "CALL dbms.components() YIELD name, versions RETURN name, versions",
    );
    assert_eq!(components.len(), 1);
    assert_eq!(components[0][0], st("Brainwire"));
    assert_eq!(
        components[0][1],
        Out::Value(Value::List(vec![Value::Str(
            env!("CARGO_PKG_VERSION").into()
        )]))
    );

    let schema = rows(
        &g,
        "CALL db.schema() YIELD nodes, relationships RETURN nodes, relationships",
    );
    assert_eq!(schema.len(), 1);
    let (Out::Value(Value::List(nodes)), Out::Value(Value::List(rels))) =
        (&schema[0][0], &schema[0][1])
    else {
        panic!("{schema:?}");
    };
    let labels: Vec<_> = nodes
        .iter()
        .map(|n| match n {
            Value::Map(m) => m["label"].clone(),
            v => panic!("{v:?}"),
        })
        .collect();
    assert_eq!(
        labels,
        vec![
            Value::Str("Customer".into()),
            Value::Str("Product".into()),
            Value::Str("Region".into())
        ]
    );
    let Value::Map(customer) = &nodes[0] else {
        panic!()
    };
    let strs = |l: &[&str]| Value::List(l.iter().map(|s| Value::Str((*s).into())).collect());
    assert_eq!(
        customer["properties"],
        strs(&["entity_id", "customer_id", "name", "segment"])
    );
    let Value::Map(types) = &customer["propertyTypes"] else {
        panic!("{customer:?}")
    };
    assert_eq!(types["customer_id"], Value::Str("integer".into()));
    assert_eq!(types["name"], Value::Str("string".into()));
    let Value::Map(bought) = &rels[0] else {
        panic!()
    };
    assert_eq!(bought["name"], Value::Str("BOUGHT".into()));
    assert_eq!(bought["source"], Value::Str("Customer".into()));
    assert_eq!(bought["target"], Value::Str("Product".into()));

    let indexes = rows(
        &g,
        "CALL db.indexes() YIELD label, property, state RETURN label, property, state",
    );
    assert!(indexes.is_empty());
}

#[test]
fn name_listings_and_empty_index_inventories() {
    let d = tempfile::tempdir().unwrap();
    let g = graph(d.path());
    assert_eq!(
        names(&rows(&g, "CALL db.labels() YIELD label RETURN label")),
        ["Customer", "Product", "Region"]
    );
    assert_eq!(
        names(&rows(
            &g,
            "CALL db.relationshipTypes() YIELD relationshipType RETURN relationshipType"
        )),
        ["BOUGHT"]
    );
    let keys = names(&rows(
        &g,
        "CALL db.propertyKeys() YIELD propertyKey WHERE propertyKey STARTS WITH 'c' RETURN propertyKey",
    ));
    assert_eq!(keys, ["code", "country", "customer_id"]);
    for q in [
        "SHOW INDEXES",
        "SHOW CONSTRAINTS",
        "CALL db.showIndexes()",
        "CALL db.indexes()",
    ] {
        assert!(rows(&g, q).is_empty(), "{q}");
    }
}

#[test]
fn discovery_is_the_same_for_every_reader_and_other_calls_stay_refused() {
    let d = tempfile::tempdir().unwrap();
    let g = governed(d.path());
    let q = "CALL db.schema() YIELD nodes RETURN nodes";
    let open = rows(&g, q);
    for v in [vis(&["user:a"], None), vis(&["user:nobody"], None)] {
        let seen = go(&mut g.begin(Some(&v)).unwrap(), q, &[]).unwrap().rows;
        assert_eq!(seen, open);
    }
    for q in [
        "CALL db.checkpoint()",
        "CALL db.createLabel('X')",
        "CALL graph.degree()",
        "CALL db.labels() YIELD label MATCH (c:Customer) RETURN label",
    ] {
        let e = go(&mut g.begin(None).unwrap(), q, &[]).err().unwrap();
        assert!(matches!(e, VirtualError::Unsupported { .. }), "{q}: {e:?}");
    }
    // `db.memory` is answered, for instance administrators only, as on a stored graph.
    let q = "CALL db.memory() YIELD poolLimitBytes RETURN poolLimitBytes";
    let e = go(&mut g.begin(None).unwrap(), q, &[]).err().unwrap();
    assert_eq!(e.code(), "Neo.ClientError.Security.Forbidden");
    let admin = brainwire_cypher::QueryAccess::UNRESTRICTED;
    assert!(go(&mut g.begin(None).unwrap().with_access(admin), q, &[]).is_ok());
    // The stored executor's own refusal, with its code.
    let e = go(
        &mut g.begin(None).unwrap(),
        "CALL db.labels(1) YIELD label RETURN label",
        &[],
    )
    .err()
    .unwrap();
    assert_eq!(e.code(), "Neo.ClientError.Statement.SyntaxError");
}

#[test]
fn inspection_that_reads_graph_data_stays_refused() {
    let d = tempfile::tempdir().unwrap();
    let g = graph(d.path());
    for q in [
        "CALL db.labels() YIELD label RETURN label, exists((:Customer)-[:BOUGHT]->(:Product)) AS e",
        "CALL db.labels() YIELD label WITH label, (:Customer)-[:BOUGHT]->(:Product) AS e RETURN label",
        "CALL db.labels() YIELD label WHERE exists((:Customer)-[:BOUGHT]->()) RETURN label",
        "CALL db.labels() YIELD label RETURN label ORDER BY CASE WHEN exists((:Customer)--()) THEN 1 ELSE 0 END",
        "CALL db.labels() YIELD label RETURN [x IN [1] WHERE exists((:Customer)--())] AS l",
    ] {
        let e = go(&mut g.begin(None).unwrap(), q, &[]).err();
        assert!(matches!(e, Some(VirtualError::Unsupported { .. })), "{q}: {e:?}");
    }
    // Plain expressions are still inspection.
    assert_eq!(
        rows(&g, "CALL db.labels() YIELD label WHERE size(label) > 4 RETURN label ORDER BY label LIMIT 1"),
        vec![vec![st("Customer")]]
    );
}

/// Runs `q` on its own thread under `limits` and `cancel`; panics unless it ends within 10 s.
fn run_bounded(
    g: &VirtualGraph,
    q: &'static str,
    limits: ExecutionLimits,
    cancel: Arc<AtomicBool>,
) -> Result<QueryOutput, VirtualError> {
    let g = g.clone();
    let (done, finished) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut b = ExternalQueryBudget::begin(&limits, &pool(), cancel).unwrap();
        let _ = done.send(g.begin(None).unwrap().run(q, &BTreeMap::new(), &mut b));
    });
    finished
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("the query must end within its budget")
}

/// The stored executor's error for `q` under `limits` (the catalog host is an empty stored graph).
fn stored_error(q: &str, limits: ExecutionLimits) -> String {
    let host = brainwire_virtual::discovery::host().unwrap();
    brainwire_cypher::execute_with_limits(host.db(), q, &BTreeMap::new(), limits)
        .unwrap_err()
        .to_string()
}

#[test]
fn discovery_is_refused_over_the_query_memory_limit_as_on_a_stored_graph() {
    let d = tempfile::tempdir().unwrap();
    let g = graph(d.path());
    let limits = ExecutionLimits {
        memory_bytes: 1 << 20,
        timeout: None,
    };
    for q in [
        "CALL dbms.components() YIELD name RETURN size(range(1, 20000000)) AS n",
        // Allocating this list would abort the process.
        "CALL dbms.components() YIELD name RETURN size(range(1, 35184372088832)) AS n",
    ] {
        let e = run_bounded(&g, q, limits, Arc::default()).unwrap_err();
        assert!(matches!(e, VirtualError::Memory(_)), "{q}: {e:?}");
        assert_eq!(e.to_string(), stored_error(q, limits), "{q}");
    }
}

const SLOW_DISCOVERY: &str = "CALL dbms.components() YIELD name \
    RETURN reduce(s = 0, x IN range(1, 100000) | s + size([y IN range(1, 100000) WHERE y > x])) AS n";

#[test]
fn discovery_ends_at_its_deadline_and_on_cancellation_as_on_a_stored_graph() {
    let d = tempfile::tempdir().unwrap();
    let g = graph(d.path());
    let limits = ExecutionLimits {
        memory_bytes: usize::MAX,
        timeout: Some(std::time::Duration::from_millis(200)),
    };
    let e = run_bounded(&g, SLOW_DISCOVERY, limits, Arc::default()).unwrap_err();
    assert!(matches!(e, VirtualError::TimedOut), "{e:?}");
    assert_eq!(e.code(), "Neo.ClientError.Statement.ExecutionTimedOut");
    assert_eq!(e.to_string(), stored_error(SLOW_DISCOVERY, limits));

    // The server's watcher sets the cancellation flag (a new command, a passed deadline).
    let cancel = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&cancel);
    std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(300));
        flag.store(true, std::sync::atomic::Ordering::Release);
    });
    let e = run_bounded(&g, SLOW_DISCOVERY, ExecutionLimits::default(), cancel).unwrap_err();
    assert!(matches!(e, VirtualError::TimedOut), "{e:?}");
}

// ---- Phase 3: union expansion of untyped, multi-type and unlabeled patterns

const TEAMS: &str = "
CREATE TABLE people(id VARCHAR, name VARCHAR, age BIGINT, allow VARCHAR[]);
INSERT INTO people VALUES ('a','Ana',30,['user:a']), ('b','Bo',NULL,['user:b']), ('c','Cy',41,['user:a']);
CREATE TABLE teams(tid VARCHAR, name VARCHAR, allow VARCHAR[]);
INSERT INTO teams VALUES ('t1','Core',['user:a']), ('t2','Ops',NULL);
CREATE TABLE knows(edge_id VARCHAR, from_id VARCHAR, to_id VARCHAR);
INSERT INTO knows VALUES ('k1','a','b'), ('k2','b','a'), ('k3','c','c'), ('k4','a','c');
CREATE TABLE member(edge_id VARCHAR, person VARCHAR, team VARCHAR, since BIGINT);
INSERT INTO member VALUES ('m1','a','t1',2020), ('m2','b','t1',NULL), ('m3','a','t2',2021);";

fn teams(dir: &Path, governed: bool) -> VirtualGraph {
    let acl = if governed {
        r#","acl":{"allow":"allow"}"#
    } else {
        ""
    };
    let json = format!(
        r#"{{"version":"1","source":{{"kind":"duckdb","path":"PATH"}},"governed":{governed},
 "nodes":[{{"label":"Person","table":"people","key":["id"],"properties":{{"name":"name","age":"age"}}{acl}}},
          {{"label":"Team","table":"teams","key":["tid"],"properties":{{"name":"name"}}{acl}}}],
 "edges":[{{"type":"KNOWS","table":"knows","key":["edge_id"],
   "source":{{"label":"Person","columns":["from_id"]}},"target":{{"label":"Person","columns":["to_id"]}},"properties":{{}}}},
  {{"type":"MEMBER_OF","table":"member","key":["edge_id"],
   "source":{{"label":"Person","columns":["person"]}},"target":{{"label":"Team","columns":["team"]}},
   "properties":{{"since":"since"}}}}]}}"#
    );
    graph_in(dir, TEAMS, &json)
}

fn strs(row: &[Out]) -> Vec<String> {
    row.iter()
        .map(|o| match o {
            Out::Value(Value::Str(s)) => s.clone(),
            Out::Value(Value::Int(i)) => i.to_string(),
            Out::Value(Value::Bool(b)) => b.to_string(),
            Out::Value(Value::Null) => "null".into(),
            Out::Value(Value::List(l)) => format!(
                "[{}]",
                l.iter()
                    .map(|v| match v {
                        Value::Str(s) => s.clone(),
                        v => panic!("{v:?}"),
                    })
                    .collect::<Vec<_>>()
                    .join(",")
            ),
            o => panic!("{o:?}"),
        })
        .collect()
}

fn table(g: &VirtualGraph, q: &str) -> Vec<Vec<String>> {
    let mut r: Vec<_> = rows(g, q).iter().map(|r| strs(r)).collect();
    r.sort();
    r
}

#[test]
fn untyped_neighbourhood_mixes_labels_and_types() {
    let d = tempfile::tempdir().unwrap();
    let g = teams(d.path(), false);
    assert_eq!(
        table(
            &g,
            "MATCH (a:Person {id: 'a'})-[r]-(n) RETURN type(r), labels(n)[0], n.entity_id, r.edge_id"
        ),
        [
            ["KNOWS", "Person", "b", "k1"],
            ["KNOWS", "Person", "b", "k2"],
            ["KNOWS", "Person", "c", "k4"],
            ["MEMBER_OF", "Team", "t1", "m1"],
            ["MEMBER_OF", "Team", "t2", "m3"],
        ]
    );
    // A self-loop is found once, from either end.
    assert_eq!(
        table(
            &g,
            "MATCH (c:Person {id: 'c'})-[r]-(n) RETURN r.edge_id, n.entity_id"
        ),
        [["k3", "c"], ["k4", "a"]]
    );
    // Undirected, both ends unbound: every relationship from both ends, a self-loop once.
    assert_eq!(
        table(&g, "MATCH (a)-[r]-(b) RETURN type(r), count(*)"),
        [["KNOWS", "7"], ["MEMBER_OF", "6"]]
    );
    assert_eq!(
        table(&g, "MATCH (a:Person)-[r:KNOWS|MEMBER_OF]->(b) WHERE a.entity_id = 'b' RETURN labels(b)[0], b.entity_id"),
        [["Person", "a"], ["Team", "t1"]]
    );
}

#[test]
fn union_nodes_and_relationships_keep_their_own_label_and_properties() {
    let d = tempfile::tempdir().unwrap();
    let g = teams(d.path(), false);
    let out = rows(&g, "MATCH (n) RETURN n");
    assert_eq!(out.len(), 5);
    let mut seen = vec![];
    for r in &out {
        let Out::Node(n) = &r[0] else { panic!("{r:?}") };
        seen.push(n.element_id.clone().unwrap());
        if n.label == "Team" {
            assert!(!n.props.contains_key("age"), "{n:?}");
            assert!(n.props.contains_key("tid"), "{n:?}");
        } else {
            assert_eq!(n.label, "Person");
            assert!(!n.props.contains_key("tid"), "{n:?}");
        }
    }
    seen.sort();
    assert_eq!(
        seen,
        [
            "v:Person:a",
            "v:Person:b",
            "v:Person:c",
            "v:Team:t1",
            "v:Team:t2"
        ]
    );
    // The same node reached through two branches is one id.
    let out = rows(
        &g,
        "MATCH (a:Person {id: 'a'})-[r]->(n) RETURN r, n ORDER BY r.edge_id",
    );
    let rels: Vec<_> = out
        .iter()
        .map(|r| match (&r[0], &r[1]) {
            (Out::Relationship(r), Out::Node(n)) => {
                assert_eq!(r.end, n.id);
                (
                    r.rel_type.clone(),
                    r.element_id.clone(),
                    r.end_element_id.clone().unwrap(),
                )
            }
            o => panic!("{o:?}"),
        })
        .collect();
    assert_eq!(
        rels,
        [
            ("KNOWS".into(), "v:KNOWS:k1".into(), "v:Person:b".into()),
            ("KNOWS".into(), "v:KNOWS:k4".into(), "v:Person:c".into()),
            (
                "MEMBER_OF".into(),
                "v:MEMBER_OF:m1".into(),
                "v:Team:t1".into()
            ),
            (
                "MEMBER_OF".into(),
                "v:MEMBER_OF:m3".into(),
                "v:Team:t2".into()
            ),
        ]
    );
    let Out::Relationship(m1) = &out[2][0] else {
        panic!()
    };
    assert_eq!(m1.props["since"], Value::Int(2020));
}

#[test]
fn union_expressions_follow_the_stored_graph() {
    let d = tempfile::tempdir().unwrap();
    let g = teams(d.path(), false);
    assert_eq!(
        table(
            &g,
            "MATCH (n) WHERE any(l IN labels(n) WHERE l IN ['Team']) OR n.age > 35 \
             WITH n RETURN n.entity_id, n.name, labels(n)[0], size(labels(n)), n:Team, 'Person' IN labels(n), elementId(n)"
        ),
        [
            ["c", "Cy", "Person", "1", "false", "true", "v:Person:c"],
            ["t1", "Core", "Team", "1", "true", "false", "v:Team:t1"],
            ["t2", "Ops", "Team", "1", "true", "false", "v:Team:t2"],
        ]
    );
    assert_eq!(
        table(
            &g,
            "MATCH (a:Person)-[]-(n) RETURN count(DISTINCT n), count(n)"
        ),
        [["5", "10"]]
    );
    // A carried union node re-matched later keeps only the label the pattern allows.
    assert_eq!(
        table(
            &g,
            "MATCH (n) WITH n MATCH (n)-[:MEMBER_OF]->(t) RETURN n.entity_id, t.entity_id"
        ),
        [["a", "t1"], ["a", "t2"], ["b", "t1"]]
    );
    // OPTIONAL MATCH over a union keeps every outer row.
    assert_eq!(
        table(
            &g,
            "MATCH (p) OPTIONAL MATCH (p)-[r:MEMBER_OF|KNOWS]->(x {entity_id: 't1'}) RETURN p.entity_id, type(r), x.name"
        ),
        [
            ["a", "MEMBER_OF", "Core"],
            ["b", "MEMBER_OF", "Core"],
            ["c", "null", "null"],
            ["t1", "null", "null"],
            ["t2", "null", "null"],
        ]
    );
}

#[test]
fn relationships_in_one_match_are_distinct_across_branches() {
    let d = tempfile::tempdir().unwrap();
    let g = teams(d.path(), false);
    // From b: k1 and k2 lead to a; from a, the second hop may not reuse the first edge.
    assert_eq!(
        table(
            &g,
            "MATCH (x:Person {id: 'b'})-[r]-(y)-[s]-(z) RETURN r.edge_id, s.edge_id"
        ),
        [
            ["k1", "k2"],
            ["k1", "k4"],
            ["k1", "m1"],
            ["k1", "m3"],
            ["k2", "k1"],
            ["k2", "k4"],
            ["k2", "m1"],
            ["k2", "m3"],
            ["m2", "m1"],
        ]
    );
}

#[test]
fn union_nodes_are_filtered_and_rechecked_for_restricted_readers() {
    let d = tempfile::tempdir().unwrap();
    let g = teams(d.path(), true);
    let a = vis(&["user:a"], None);
    assert_eq!(count(&g, &a, "MATCH (n) RETURN count(n)"), 3); // a, c, t1
    assert_eq!(
        count(
            &g,
            &vis(&["user:nobody"], None),
            "MATCH (n) RETURN count(n)"
        ),
        0
    );
    // A relationship needs both endpoints visible: a-c (k4), c-c (k3), a-t1 (m1).
    assert_eq!(count(&g, &a, "MATCH ()-[r]->() RETURN count(r)"), 3);
    let out = go(&mut g.begin(Some(&a)).unwrap(), "MATCH (n) RETURN n", &[]).unwrap();
    assert_eq!(out.rows.len(), 3);
}

#[test]
fn a_pattern_no_table_combination_allows_matches_nothing() {
    let d = tempfile::tempdir().unwrap();
    let g = teams(d.path(), false);
    // A Team is never the source of a relationship.
    assert_eq!(
        table(
            &g,
            "MATCH (t:Team)-[r]->(x) WHERE type(r) = 'KNOWS' RETURN count(r)"
        ),
        [["0"]]
    );
    assert_eq!(
        table(
            &g,
            "MATCH (t:Team) OPTIONAL MATCH (t)-[r]->(x) WHERE type(r) = 'KNOWS' RETURN t.entity_id, type(r), x.name"
        ),
        [["t1", "null", "null"], ["t2", "null", "null"]]
    );
    let out = rows(
        &g,
        "MATCH (t:Team {tid: 't1'}) OPTIONAL MATCH (t)-[r]->(x) RETURN r, x",
    );
    assert_eq!(
        out,
        vec![vec![Out::Value(Value::Null), Out::Value(Value::Null)]]
    );
}

#[test]
fn anonymous_unions_and_unknown_names_follow_the_stored_graph() {
    let d = tempfile::tempdir().unwrap();
    let g = teams(d.path(), false);
    // 7 relationships, a self-loop among them: 13 undirected matches.
    assert_eq!(table(&g, "MATCH ()-[]-() RETURN count(*)"), [["13"]]);
    assert_eq!(table(&g, "MATCH ()-->() RETURN count(*)"), [["7"]]);
    assert_eq!(
        table(&g, "MATCH ()--() WITH 1 AS x RETURN count(x)"),
        [["13"]]
    );
    assert_eq!(
        table(
            &g,
            "MATCH (:Person {id: 'a'})-[r:MEMBER_OF|NOPE]->() RETURN r.edge_id"
        ),
        [["m1"], ["m3"]]
    );
    assert_eq!(table(&g, "MATCH (n:Nope) RETURN count(n)"), [["0"]]);
    assert_eq!(table(&g, "MATCH ()-[r:NOPE]->() RETURN count(r)"), [["0"]]);
    assert_eq!(
        table(
            &g,
            "MATCH (p:Person {id: 'c'}) OPTIONAL MATCH (p)-[r:NOPE|ALSO]->(x) RETURN p.name, r"
        ),
        [["Cy", "null"]]
    );
}

#[test]
fn keys_and_identity_comparison_follow_the_stored_graph() {
    let d = tempfile::tempdir().unwrap();
    let g = teams(d.path(), false);
    // Non-null properties sorted by name, the key column included, no entity_id.
    assert_eq!(
        table(&g, "MATCH (n:Person) RETURN n.entity_id, keys(n)"),
        [
            ["a", "[age,id,name]"],
            ["b", "[id,name]"],
            ["c", "[age,id,name]"]
        ]
    );
    assert_eq!(
        table(&g, "MATCH ()-[r:MEMBER_OF]->() RETURN r.edge_id, keys(r)"),
        [
            ["m1", "[edge_id,since]"],
            ["m2", "[edge_id]"],
            ["m3", "[edge_id,since]"]
        ]
    );
    // A union takes the keys of the row's own table; an absent variable has none.
    assert_eq!(
        table(
            &g,
            "MATCH (n) WHERE n.entity_id IN ['a','t2'] RETURN n.entity_id, keys(n)"
        ),
        [["a", "[age,id,name]"], ["t2", "[name,tid]"]]
    );
    assert_eq!(
        table(&g, "MATCH (p:Person {id:'b'}) OPTIONAL MATCH (p)-[:MEMBER_OF]->(t:Team {tid:'zz'}) RETURN keys(t)"),
        [["null"]]
    );
    // Identity: same kind, union-typed, an absent OPTIONAL side, mixed kinds, a value.
    assert_eq!(
        table(
            &g,
            "MATCH (a:Person {id:'a'})-[]-(m)-[]-(n) WHERE NOT m:Team AND NOT n:Team AND n <> a \
             RETURN m.entity_id, n.entity_id"
        ),
        [["c", "c"]]
    );
    assert_eq!(
        table(
            &g,
            "MATCH (a:Person {id:'a'}) OPTIONAL MATCH (a)-[:MEMBER_OF]->(t:Team {tid:'t1'}) \
             OPTIONAL MATCH (a)-[:MEMBER_OF]->(u:Team {tid:'zz'}) \
             RETURN t = t, t <> u, t = u, u IS NULL, t IS NOT NULL, a = t, a <> 1, a = null"
        ),
        [["true", "null", "null", "true", "true", "false", "true", "null"]]
    );
    assert_eq!(
        table(
            &g,
            "MATCH (a:Person {id:'a'})-[r:MEMBER_OF]->(t) RETURN r = r, r <> a, t = a, count(*)"
        ),
        [["true", "true", "false", "2"]]
    );
}

#[test]
fn order_by_a_constant_is_ignored_as_on_a_stored_graph() {
    let d = tempfile::tempdir().unwrap();
    let g = graph(d.path());
    let first = |q: &str| -> Vec<Out> {
        go(&mut g.begin(None).unwrap(), q, &[("k", Value::Int(1))])
            .unwrap()
            .rows
            .into_iter()
            .map(|r| r[0].clone())
            .collect()
    };
    for q in [
        "MATCH (c:Customer) RETURN c.customer_id AS id ORDER BY c.missing, id DESC LIMIT 3",
        "MATCH (c:Customer) RETURN c.customer_id AS id ORDER BY labels(c)[1], id DESC LIMIT 3",
        "MATCH (c:Customer) RETURN c.customer_id AS id ORDER BY labels(c)[0], id DESC LIMIT 3",
        "MATCH (c:Customer) RETURN c.customer_id AS id ORDER BY $k, 'x', null, true, id DESC LIMIT 3",
        "MATCH (c:Customer) WITH c ORDER BY c.missing, $k, c.customer_id DESC LIMIT 3 \
         RETURN c.customer_id AS id ORDER BY id DESC",
        "MATCH (c:Customer) WITH c ORDER BY labels(c)[2], 'x', c.customer_id DESC LIMIT 3 \
         RETURN c.customer_id AS id ORDER BY id DESC",
    ] {
        assert_eq!(first(q), [int(5), int(4), int(3)], "{q}");
    }
    // Only constants: no order at all.
    assert_eq!(
        first("MATCH (c:Customer) RETURN c.customer_id AS id ORDER BY $k, c.missing").len(),
        5
    );
    // A property no table of a union has.
    let d = tempfile::tempdir().unwrap();
    let t = teams(d.path(), false);
    assert_eq!(
        rows(
            &t,
            "MATCH (a:Person {id: 'a'})-[r]-(n) RETURN r.edge_id AS e ORDER BY r.nope, e"
        )
        .into_iter()
        .map(|r| strs(&r))
        .collect::<Vec<_>>(),
        [["k1"], ["k2"], ["k4"], ["m1"], ["m3"]]
    );
}

#[test]
fn source_columns_named_like_generated_ones_do_not_collide() {
    let d = tempfile::tempdir().unwrap();
    let setup = "
CREATE TABLE people(id VARCHAR, name VARCHAR);
INSERT INTO people VALUES ('a','Ana'), ('b','Bo');
CREATE TABLE knows(edge_id VARCHAR, from_id VARCHAR, to_id VARCHAR, bw_o BIGINT, bw_s0 VARCHAR, bw_t0 VARCHAR);
INSERT INTO knows VALUES ('k1','a','b',7,'s1','t1'), ('k2','b','a',8,'s2','t2');";
    let json = r#"{"version":"1","source":{"kind":"duckdb","path":"PATH"},"governed":false,
 "nodes":[{"label":"Person","table":"people","key":["id"],"properties":{"name":"name"}}],
 "edges":[{"type":"KNOWS","table":"knows","key":["edge_id"],
   "source":{"label":"Person","columns":["from_id"]},"target":{"label":"Person","columns":["to_id"]},
   "properties":{"bw_o":"bw_o","bw_s0":"bw_s0","bw_t0":"bw_t0"}}]}"#;
    let g = graph_in(d.path(), setup, json);
    assert_eq!(
        table(
            &g,
            "MATCH (a:Person {id: 'a'})-[r:KNOWS]-(b) RETURN r.edge_id, b.id, r.bw_o, r.bw_s0, r.bw_t0"
        ),
        [["k1", "b", "7", "s1", "t1"], ["k2", "b", "8", "s2", "t2"]]
    );
}

/// Rows without the per-run node ids: element ids, labels (types), endpoints and properties.
fn stable(rows: Vec<Vec<Out>>) -> Vec<String> {
    let one = |o: &Out| match o {
        Out::Node(n) => format!("{:?} {} {:?}", n.element_id, n.label, n.props),
        Out::Relationship(r) => format!(
            "{} {:?}->{:?} {:?}",
            r.element_id, r.start_element_id, r.end_element_id, r.props
        ),
        o => format!("{o:?}"),
    };
    rows.iter()
        .map(|r| r.iter().map(one).collect::<Vec<_>>().join(" | "))
        .collect()
}

/// `q LIMIT n` (late property fetch) returns the first `n` rows of `q` (the plain SQL); `q`
/// orders its rows completely.
fn limited_is_prefix(g: &VirtualGraph, v: Option<&ReadVisibility>, q: &str, n: usize) {
    let run = |q: &str| stable(go(&mut g.begin(v).unwrap(), q, &[]).unwrap().rows);
    let plain = run(q);
    assert!(plain.len() > n, "{q}: {} rows", plain.len());
    assert_eq!(run(&format!("{q} LIMIT {n}")), plain[..n], "{q}");
    assert_eq!(run(&format!("{q} SKIP 1 LIMIT {n}")), plain[1..=n], "{q}");
}

#[test]
fn limit_with_whole_entities_returns_the_same_rows() {
    let d = tempfile::tempdir().unwrap();
    let g = governed(d.path());
    let q = [
        "MATCH (c:Customer) RETURN c ORDER BY c.customer_id DESC",
        "MATCH (c:Customer) RETURN c.segment AS s, c ORDER BY s, c.name DESC, c.customer_id",
        "MATCH (c:Customer)-[b:BOUGHT]->(p:Product) RETURN c, b, p ORDER BY b.line_id",
        "MATCH ()-[b]->() RETURN b ORDER BY b.line_id DESC",
        "MATCH (c:Customer) OPTIONAL MATCH (c)-[b:BOUGHT]->(p) \
         RETURN c, b, p ORDER BY c.customer_id, b.line_id",
        "MATCH (x) RETURN x, labels(x)[0] AS l ORDER BY l, elementId(x)",
    ];
    for q in q {
        limited_is_prefix(&g, None, q, 2);
    }
    // A restricted reader: the same visible rows, with the ACL columns its recheck reads.
    let all = ReadVisibility {
        allow_all: true,
        ..Default::default()
    };
    limited_is_prefix(&g, Some(&all), q[0], 2);
    let a = vis(&["user:a"], None);
    let run = |q: &str| stable(go(&mut g.begin(Some(&a)).unwrap(), q, &[]).unwrap().rows);
    let r = "MATCH (c:Customer) OPTIONAL MATCH (c)-[b:BOUGHT]->(p) RETURN c, p ORDER BY c.customer_id, b.line_id";
    assert_eq!(run(&format!("{r} LIMIT 9")), run(r));
    assert_eq!(run(&format!("{r} LIMIT 9")).len(), 4);
}

#[test]
fn limit_fetches_properties_without_a_wide_hash_join() {
    // 50k rows of two ~200-byte properties per node table: a hash table over every column of
    // one side is ~20 MiB, past the 16 MiB limit; over the keys alone it fits.
    const SETUP: &str = "
CREATE TABLE a AS SELECT i AS id, repeat('x', 200) || i AS p1, repeat('y', 200) || i AS p2 FROM range(50000) t(i);
CREATE TABLE b AS SELECT i AS id, repeat('z', 200) || i AS q1, repeat('w', 200) || i AS q2 FROM range(50000) t(i);
CREATE TABLE r AS SELECT i AS rid, i AS src, (i * 7) % 50000 AS dst FROM range(50000) t(i);
";
    let d = tempfile::tempdir().unwrap();
    let path = d.path().join("wide.duckdb");
    let c = duckdb::Connection::open(&path).unwrap();
    c.execute_batch(SETUP).unwrap();
    drop(c);
    let options = DuckOptions {
        memory_limit_mib: 16,
        threads: 2,
        extension_dir: None,
        spill: None,
    };
    // The fixture is big enough: the plain join of every column runs out of memory.
    let c = duckdb::Connection::open(&path).unwrap();
    c.execute_batch("SET threads=2; SET temp_directory=''; SET memory_limit='16MiB';")
        .unwrap();
    let wide =
        c.prepare("SELECT a.*, b.* FROM a JOIN r ON r.src = a.id JOIN b ON b.id = r.dst LIMIT 10");
    let err = wide.and_then(|mut s| s.query([]).map(|_| ())).unwrap_err();
    assert!(err.to_string().contains("Out of Memory"), "{err}");
    drop(c);
    let json = format!(
        r#"{{"version":"1","source":{{"kind":"duckdb","path":"{}"}},
 "nodes":[{{"label":"A","table":"a","key":["id"],"properties":{{"p1":"p1","p2":"p2"}}}},
          {{"label":"B","table":"b","key":["id"],"properties":{{"q1":"q1","q2":"q2"}}}}],
 "edges":[{{"type":"R","table":"r","key":["rid"],
   "source":{{"label":"A","columns":["src"]}},"target":{{"label":"B","columns":["dst"]}}}}]}}"#,
        path.to_string_lossy()
    );
    let g =
        VirtualGraph::open("wide", VirtualMapping::from_json(&json).unwrap(), &options).unwrap();
    let r = rows(&g, "MATCH (n)-[:R]->(m) RETURN n, m LIMIT 10");
    assert_eq!(r.len(), 10);
    let Out::Node(n) = &r[0][0] else { panic!() };
    assert!(matches!(&n.props["p1"], Value::Str(s) if s.starts_with("xxx")));
}

#[test]
fn late_fetch_with_a_duplicate_key_keeps_limit_and_visibility() {
    // Keys are unique by contract, but a live source can break it after `vgraph create`.
    let setup =
        format!("{SETUP} INSERT INTO customers VALUES (1, 'Dup', 'x', ['user:z'], NULL, NULL);");
    let q = "MATCH (c:Customer) WHERE c.customer_id = 1 RETURN c LIMIT 1";
    let d = tempfile::tempdir().unwrap();
    let g = graph_in(d.path(), &setup, &mapping_json(false, ""));
    assert_eq!(rows(&g, q).len(), 1);
    // A governed reader never reads the hidden duplicate: the fetch filters like the query.
    let d = tempfile::tempdir().unwrap();
    let g = graph_in(d.path(), &setup, &mapping_json(true, ""));
    let out = go(&mut g.begin(Some(&vis(&["user:a"], None))).unwrap(), q, &[]).unwrap();
    assert_eq!(out.rows.len(), 1);
    let Out::Node(c) = &out.rows[0][0] else {
        panic!()
    };
    assert_eq!(c.props["name"], Value::Str("Ana".into()));
}

/// A streamed result read to the end: its fields, its pages' rows, and the transaction back.
type Streamed = (Vec<String>, Vec<Vec<Vec<Out>>>, VirtualTxn);

fn stream(
    txn: VirtualTxn,
    q: &str,
    budget: ExternalQueryBudget,
    page_rows: usize,
) -> Result<Streamed, VirtualError> {
    let mut s = txn
        .start(q, &BTreeMap::new(), budget, page_rows)
        .map_err(|(_, e)| e)?;
    let fields = s.fields().to_vec();
    let mut pages = vec![];
    while let Some(page) = s.next()? {
        pages.push(page.rows);
    }
    Ok((fields, pages, s.finish()?))
}

#[test]
fn pages_concatenate_to_the_run_result() {
    let d = tempfile::tempdir().unwrap();
    let g = graph(d.path());
    let d2 = tempfile::tempdir().unwrap();
    let gov = governed(d2.path());
    let reader = vis(&["user:a"], None);
    let cases: [(&VirtualGraph, Option<&ReadVisibility>, &str); 6] = [
        (&g, None, "MATCH (c:Customer) RETURN c"),
        (
            &g,
            None,
            "MATCH (c:Customer)-[b:BOUGHT]->(p:Product) RETURN c, b, p ORDER BY b.quantity DESC LIMIT 3",
        ),
        (
            &g,
            None,
            "MATCH (c:Customer) OPTIONAL MATCH (c)-[b:BOUGHT]->(p:Product) \
             RETURN c, b, p ORDER BY c.customer_id, b.quantity",
        ),
        (&gov, Some(&reader), "MATCH (c:Customer) RETURN c ORDER BY c.customer_id"),
        (&g, None, "EXPLAIN MATCH (c:Customer) RETURN c"),
        (&g, None, "MATCH (c:Customer) WHERE c.customer_id > 99 RETURN c"),
    ];
    for (g, v, q) in cases {
        let whole = go(&mut g.begin(v).unwrap(), q, &[]).unwrap();
        for page_rows in [1, 2, 1000] {
            let (fields, pages, mut txn) =
                stream(g.begin(v).unwrap(), q, budget(), page_rows).unwrap();
            assert_eq!(fields, whole.fields, "{q}");
            assert!(
                pages.iter().all(|p| !p.is_empty() && p.len() <= page_rows),
                "{q}"
            );
            assert_eq!(pages.concat(), whole.rows, "{q} in pages of {page_rows}");
            // The transaction comes back usable.
            assert_eq!(go(&mut txn, q, &[]).unwrap().rows.len(), whole.rows.len());
        }
    }
    // A refusal hands the transaction back with the error.
    let Err((mut txn, e)) =
        g.begin(None)
            .unwrap()
            .start("CREATE (n:Customer)", &BTreeMap::new(), budget(), 10)
    else {
        panic!()
    };
    assert!(matches!(e, VirtualError::ReadOnly), "{e:?}");
    assert_eq!(
        go(&mut txn, "MATCH (c:Customer) RETURN c", &[])
            .unwrap()
            .rows
            .len(),
        5
    );
}

#[test]
fn stop_after_the_first_page_keeps_the_transaction() {
    let d = tempfile::tempdir().unwrap();
    let g = big_graph(d.path());
    let explain = "EXPLAIN MATCH (c:Customer) RETURN c";
    let mut txn = g.begin(None).unwrap();
    let before = go(&mut txn, explain, &[]).unwrap().rows;
    let mut s = txn
        .start(
            "MATCH (c:Customer) RETURN c",
            &BTreeMap::new(),
            budget(),
            100,
        )
        .map_err(|(_, e)| e)
        .unwrap();
    assert_eq!(s.next().unwrap().unwrap().rows.len(), 100);
    let mut txn = s.stop().unwrap();
    assert_eq!(go(&mut txn, explain, &[]).unwrap().rows, before);
    assert_eq!(
        go(&mut txn, "MATCH (c:Customer) RETURN count(c)", &[])
            .unwrap()
            .rows,
        [[int(4000)]]
    );
    // Stopped while the source is still computing its first row: DuckDB is interrupted.
    let s = txn
        .start(SLOW, &BTreeMap::new(), budget(), 100)
        .map_err(|(_, e)| e)
        .unwrap();
    std::thread::sleep(std::time::Duration::from_millis(100));
    let start = std::time::Instant::now();
    let mut txn = s.stop().unwrap();
    assert!(start.elapsed() < std::time::Duration::from_secs(5));
    assert_eq!(go(&mut txn, explain, &[]).unwrap().rows, before);
    assert_eq!(
        go(&mut txn, "MATCH (c:Customer) RETURN count(c)", &[])
            .unwrap()
            .rows,
        [[int(4000)]]
    );
}

#[test]
fn a_result_larger_than_the_budget_streams_in_pages() {
    let d = tempfile::tempdir().unwrap();
    let g = big_graph(d.path());
    // Properties, not whole nodes: distinct nodes are charged for their identity on top
    // (`distinct_entities_count_toward_the_query_limit`).
    let q = "MATCH (c:Customer) RETURN c.name, c.segment";
    let limited = || {
        ExternalQueryBudget::begin(
            &ExecutionLimits {
                memory_bytes: 200_000,
                timeout: None,
            },
            &pool(),
            Arc::new(AtomicBool::new(false)),
        )
        .unwrap()
    };
    // Whole, the result does not fit.
    let e = g
        .begin(None)
        .unwrap()
        .run(q, &BTreeMap::new(), &mut limited())
        .unwrap_err();
    assert!(matches!(e, VirtualError::Memory(_)), "{e:?}");
    // Page by page it does.
    let (_, pages, _) = stream(g.begin(None).unwrap(), q, limited(), 50).unwrap();
    assert_eq!(pages.len(), 80);
    assert_eq!(pages.concat().len(), 4000);
    // A page that alone exceeds the limit is the memory error.
    let Err(e) = stream(g.begin(None).unwrap(), q, limited(), 4000) else {
        panic!("one page of the whole result fits")
    };
    assert!(matches!(e, VirtualError::Memory(_)), "{e:?}");
}

#[test]
fn a_start_refused_at_its_deadline_leaves_the_transaction_usable() {
    let d = tempfile::tempdir().unwrap();
    let g = big_graph(d.path());
    let txn = g.begin(None).unwrap();
    // The caller's watch interrupts while the result is planned and the deadline has passed.
    let limits = ExecutionLimits {
        timeout: Some(std::time::Duration::from_millis(1)),
        ..ExecutionLimits::default()
    };
    let expired =
        ExternalQueryBudget::begin(&limits, &pool(), Arc::new(AtomicBool::new(false))).unwrap();
    txn.interrupt_handle().interrupt();
    std::thread::sleep(std::time::Duration::from_millis(5));
    let Err((mut txn, e)) = txn.start(SLOW, &BTreeMap::new(), expired, 100) else {
        panic!("the deadline refuses the start")
    };
    assert!(matches!(e, VirtualError::TimedOut), "{e:?}");
    assert_eq!(
        go(&mut txn, "MATCH (c:Customer) RETURN count(c)", &[])
            .unwrap()
            .rows,
        [[int(4000)]]
    );
    // EXPLAIN reads no source rows; stopping it after an interrupt restarts the source too.
    let handle = txn.interrupt_handle();
    let s = txn
        .start(&format!("EXPLAIN {SLOW}"), &BTreeMap::new(), budget(), 100)
        .map_err(|(_, e)| e)
        .unwrap();
    handle.interrupt();
    let mut txn = s.stop().unwrap();
    assert_eq!(
        go(&mut txn, "MATCH (c:Customer) RETURN count(c)", &[])
            .unwrap()
            .rows,
        [[int(4000)]]
    );
}

/// Reads a stream to its end and returns how many rows it had.
fn drain(s: &mut brainwire_virtual::graph::Streaming) -> Result<usize, VirtualError> {
    let mut n = 0;
    while let Some(page) = s.next()? {
        n += page.rows.len();
    }
    Ok(n)
}

#[test]
fn distinct_entities_count_toward_the_query_limit() {
    let d = tempfile::tempdir().unwrap();
    let g = big_graph(d.path());
    // 4000 distinct nodes need about 270 KB of identity entries; two pages fit in 200 KB.
    let limited = || {
        let limits = ExecutionLimits {
            memory_bytes: 200 << 10,
            ..ExecutionLimits::default()
        };
        ExternalQueryBudget::begin(&limits, &pool(), Arc::new(AtomicBool::new(false))).unwrap()
    };
    let txn = g.begin(None).unwrap();
    let mut s = txn
        .start(
            "MATCH (c:Customer) RETURN c.name",
            &BTreeMap::new(),
            limited(),
            100,
        )
        .map_err(|(_, e)| e)
        .unwrap();
    assert_eq!(drain(&mut s).unwrap(), 4000);
    let txn = s.stop().unwrap();
    let mut s = txn
        .start(
            "MATCH (c:Customer) RETURN c",
            &BTreeMap::new(),
            limited(),
            100,
        )
        .map_err(|(_, e)| e)
        .unwrap();
    let e = drain(&mut s).unwrap_err();
    assert!(matches!(e, VirtualError::Memory(_)), "{e:?}");
    let mut txn = s.stop().unwrap();
    // The materialised run charges them too.
    let mut budget = limited();
    let e = txn
        .run("MATCH (c:Customer) RETURN c", &BTreeMap::new(), &mut budget)
        .unwrap_err();
    assert!(matches!(e, VirtualError::Memory(_)), "{e:?}");
}

#[test]
fn waited_counts_only_time_blocked_on_the_consumer() {
    let d = tempfile::tempdir().unwrap();
    let g = big_graph(d.path());
    let txn = g.begin(None).unwrap();
    let mut s = txn
        .start(
            "MATCH (c:Customer) RETURN c.name",
            &BTreeMap::new(),
            budget(),
            100,
        )
        .map_err(|(_, e)| e)
        .unwrap();
    assert!(s.next().unwrap().is_some());
    // The producer has the next page ready and waits for this consumer.
    std::thread::sleep(std::time::Duration::from_millis(300));
    assert!(
        s.waited() >= std::time::Duration::from_millis(250),
        "{:?}",
        s.waited()
    );
    let txn = s.stop().unwrap();
    // A producer that computes has not waited at all.
    let s = txn
        .start(SLOW, &BTreeMap::new(), budget(), 100)
        .map_err(|(_, e)| e)
        .unwrap();
    std::thread::sleep(std::time::Duration::from_millis(300));
    assert_eq!(s.waited(), std::time::Duration::ZERO);
    drop(s.stop().unwrap());
}

#[test]
fn an_interrupt_from_outside_leaves_the_transaction_usable() {
    let d = tempfile::tempdir().unwrap();
    let g = big_graph(d.path());
    let txn = g.begin(None).unwrap();
    // The caller's watch interrupts (a deadline, DISCARD or a new command), as the server does.
    let handle = txn.interrupt_handle();
    let mut s = txn
        .start(SLOW, &BTreeMap::new(), budget(), 100)
        .map_err(|(_, e)| e)
        .unwrap();
    let watch = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(100));
        handle.interrupt();
    });
    // The producer ends on its own with the interrupt before anyone stops it.
    let Err(e) = s.next() else {
        panic!("the interrupt ends the result")
    };
    assert!(matches!(e, VirtualError::Cancelled), "{e:?}");
    watch.join().unwrap();
    let mut txn = s.stop().unwrap();
    assert_eq!(
        go(&mut txn, "MATCH (c:Customer) RETURN count(c)", &[])
            .unwrap()
            .rows,
        [[int(4000)]]
    );
}

#[test]
fn vector_indexes_are_refused_on_virtual_graphs() {
    let d = tempfile::tempdir().unwrap();
    let g = graph(d.path());
    for q in [
        "CALL db.index.vector.queryNodes('x', 1, [1.0]) YIELD node RETURN node",
        "CALL db.idx.vector.queryNodes('L', 'p', 1, vecf32([1.0])) YIELD node RETURN node",
        "CREATE VECTOR INDEX x FOR (n:L) ON (n.p) OPTIONS {dimension: 1}",
    ] {
        let e = go(&mut g.begin(None).unwrap(), q, &[]).unwrap_err();
        assert!(matches!(e, VirtualError::VectorUnavailable), "{q}: {e:?}");
        assert_eq!(e.code(), "Neo.ClientError.Statement.NotSupported");
    }
}

#[test]
fn fulltext_is_refused_on_virtual_graphs() {
    let d = tempfile::tempdir().unwrap();
    let g = graph(d.path());
    for q in [
        "CALL db.index.fulltext.queryNodes('x','a') YIELD node RETURN node",
        "CREATE FULLTEXT INDEX x FOR (n:L) ON EACH [n.p]",
        "EXPLAIN CALL db.index.fulltext.queryNodes('x','a') YIELD node RETURN node",
    ] {
        let e = go(&mut g.begin(None).unwrap(), q, &[]).unwrap_err();
        assert!(matches!(e, VirtualError::FulltextUnavailable), "{q}: {e:?}");
        assert_eq!(e.code(), "Neo.ClientError.Statement.NotSupported");
        assert_eq!(
            e.to_string(),
            "full-text indexes are not available on virtual graphs"
        );
    }
}

#[test]
fn nested_source_values_are_refused_not_panicked_on() {
    // duckdb-rs `Value::data_type` is `todo!()` for STRUCT, MAP and UNION values.
    let setup = "CREATE TABLE customers(customer_id BIGINT, name VARCHAR, segment VARCHAR,
        st STRUCT(a INT), m MAP(VARCHAR, INT), u UNION(i INT, s VARCHAR), ls STRUCT(a INT)[]);
        INSERT INTO customers VALUES (1, 'Ana', 'smb', {'a': 1}, MAP {'k': 1}, union_value(i := 1), [{'a': 1}]);
        CREATE TABLE products(sku VARCHAR, name VARCHAR);
        CREATE TABLE order_lines(line_id BIGINT, customer_id BIGINT, sku VARCHAR, quantity BIGINT);
        CREATE TABLE regions(country VARCHAR, code BIGINT, title VARCHAR);";
    let mapping = mapping_json(false, r#","st":"st","m":"m","u":"u","ls":"ls""#);
    let d = tempfile::tempdir().unwrap();
    let g = graph_in(d.path(), setup, &mapping);
    for (column, kind) in [
        ("st", "Struct"),
        ("m", "Map"),
        ("u", "Union"),
        ("ls", "Struct"),
    ] {
        let q = format!("MATCH (c:Customer) RETURN c.{column}");
        let e = go(&mut g.begin(None).unwrap(), &q, &[]).unwrap_err();
        let msg = e.to_string();
        assert!(
            msg.contains("unsupported source value") && msg.contains(kind),
            "{column}: {msg}"
        );
    }
}

#[test]
fn to_string_spells_float_specials_as_cypher_does() {
    let setup = "CREATE TABLE customers(customer_id BIGINT, name VARCHAR, segment VARCHAR, score DOUBLE);
        INSERT INTO customers VALUES (1,'a','s','NaN'), (2,'b','s','Infinity'), (3,'c','s','-Infinity'),
            (4,'d','s',1.0), (5,'e','s',NULL);
        CREATE TABLE products(sku VARCHAR, name VARCHAR);
        CREATE TABLE order_lines(line_id BIGINT, customer_id BIGINT, sku VARCHAR, quantity BIGINT);
        CREATE TABLE regions(country VARCHAR, code BIGINT, title VARCHAR);";
    let d = tempfile::tempdir().unwrap();
    let g = graph_in(d.path(), setup, &mapping_json(false, r#","score":"score""#));
    let out = rows(
        &g,
        "MATCH (c:Customer) RETURN toString(c.score) ORDER BY c.customer_id",
    );
    let null = Out::Value(Value::Null);
    assert_eq!(
        out,
        vec![
            vec![st("NaN")],
            vec![st("Infinity")],
            vec![st("-Infinity")],
            vec![st("1.0")],
            vec![null],
        ]
    );
}

fn graph_with_customers(dir: &Path, rows: &str) -> VirtualGraph {
    let setup = format!(
        "CREATE TABLE customers(customer_id BIGINT, name VARCHAR, segment VARCHAR, n BIGINT);
        INSERT INTO customers VALUES {rows};
        CREATE TABLE products(sku VARCHAR, name VARCHAR);
        CREATE TABLE order_lines(line_id BIGINT, customer_id BIGINT, sku VARCHAR, quantity BIGINT);
        CREATE TABLE regions(country VARCHAR, code BIGINT, title VARCHAR);"
    );
    graph_in(dir, &setup, &mapping_json(false, r#","n":"n""#))
}

#[test]
fn integer_division_is_exact_and_fails_on_a_zero_divisor() {
    let d = tempfile::tempdir().unwrap();
    // 2^53 + 1 is not a double: a float division rounds it.
    let g = graph_with_customers(
        d.path(),
        "(9007199254740993,'a','s',NULL), (7,'b','s',NULL), (-7,'c','s',NULL)",
    );
    assert_eq!(
        rows(
            &g,
            "MATCH (c:Customer) RETURN c.customer_id / 1, c.customer_id / 2 ORDER BY c.customer_id"
        ),
        vec![
            vec![int(-7), int(-3)],
            vec![int(7), int(3)],
            vec![int(9_007_199_254_740_993), int(4_503_599_627_370_496)],
        ]
    );
    // A null operand stays null, even over a zero divisor.
    assert_eq!(
        rows(&g, "MATCH (c:Customer) RETURN c.n / 0 LIMIT 1"),
        vec![vec![Out::Value(Value::Null)]]
    );
    let e = go(
        &mut g.begin(None).unwrap(),
        "MATCH (c:Customer) RETURN c.customer_id / (c.customer_id - c.customer_id)",
        &[],
    )
    .unwrap_err();
    assert!(matches!(e, VirtualError::Arithmetic(_)), "{e:?}");
    assert!(e.to_string().contains("/ by zero"), "{e}");
}

/// Neo4j's integer and float edges: `MIN % -1` is 0, `toString` is Java's, and a sum over an
/// unsigned column is an integer that fails on overflow instead of wrapping.
#[test]
fn neo4j_numeric_edges_and_unsigned_sums() {
    let d = tempfile::tempdir().unwrap();
    let setup =
        "CREATE TABLE customers(customer_id BIGINT, name VARCHAR, segment VARCHAR, n UBIGINT);
        INSERT INTO customers VALUES (-9223372036854775808,'a','s',1), (7,'b','s',2);
        CREATE TABLE products(sku VARCHAR, name VARCHAR);
        CREATE TABLE order_lines(line_id BIGINT, customer_id BIGINT, sku VARCHAR, quantity BIGINT);
        CREATE TABLE regions(country VARCHAR, code BIGINT, title VARCHAR);";
    let g = graph_in(d.path(), setup, &mapping_json(false, r#","n":"n""#));
    assert_eq!(
        rows(
            &g,
            "MATCH (c:Customer) RETURN c.customer_id % -1 AS m, toString(toFloat(c.n) * 1e20) AS t ORDER BY c.n"
        ),
        vec![vec![int(0), st("1.0E20")], vec![int(0), st("2.0E20")]]
    );
    assert_eq!(
        rows(&g, "MATCH (c:Customer) RETURN sum(c.n) AS s"),
        vec![vec![int(3)]]
    );
    let e = go(
        &mut g.begin(None).unwrap(),
        "MATCH (c:Customer) RETURN c.customer_id / -1 AS m",
        &[],
    )
    .unwrap_err();
    assert!(matches!(e, VirtualError::Arithmetic(_)), "{e:?}");
    let big = tempfile::tempdir().unwrap();
    let setup = setup.replace("1), (7,'b','s',2)", "18446744073709551615), (7,'b','s',2)");
    let g = graph_in(big.path(), &setup, &mapping_json(false, r#","n":"n""#));
    let e = go(
        &mut g.begin(None).unwrap(),
        "MATCH (c:Customer) RETURN sum(c.n) AS s",
        &[],
    )
    .unwrap_err();
    assert!(matches!(e, VirtualError::Arithmetic(_)), "{e:?}");
}

#[test]
fn to_integer_of_text_truncates_like_the_stored_engine() {
    let d = tempfile::tempdir().unwrap();
    let g = graph_with_customers(
        d.path(),
        "(1,'7.9','s',NULL), (2,'-7.9','s',NULL), (3,'0x10','s',NULL), (4,'1_0','s',NULL),
         (5,' 12 ','s',NULL), (6,'1e2','s',NULL), (7,'abc','s',NULL), (8,'9223372036854775807','s',NULL),
         (9,'inf','s',NULL), (10,'9223372036854775808','s',NULL)",
    );
    let null = Out::Value(Value::Null);
    assert_eq!(
        rows(
            &g,
            "MATCH (c:Customer) RETURN toInteger(c.name) ORDER BY c.customer_id"
        ),
        vec![
            vec![int(7)],
            vec![int(-7)],
            vec![null.clone()],
            vec![null.clone()],
            vec![int(12)],
            vec![int(100)],
            vec![null.clone()],
            vec![int(i64::MAX)],
            vec![null.clone()],
            vec![null],
        ]
    );
}

/// Products and customers whose every row carries one ACL, as columns (`uniform`) or as the
/// mapping's constants (`constant`); `products` may be a view that fails when read.
fn table_acl_graph(dir: &Path, constant: bool, products: &str) -> VirtualGraph {
    let setup = format!(
        "CREATE TABLE customers(customer_id BIGINT, name VARCHAR, a VARCHAR[], d VARCHAR[], c VARCHAR[]);
         INSERT INTO customers VALUES (1,'Ana',['user:a','connector:c1'],['user:z'],['c1']),
           (2,'Bo',['user:a','connector:c1'],['user:z'],['c1']), (3,NULL,['user:a','connector:c1'],['user:z'],['c1']);
         CREATE TABLE order_lines(line_id BIGINT, customer_id BIGINT, sku VARCHAR, quantity BIGINT);
         INSERT INTO order_lines VALUES (1,1,'A-1',2), (2,1,'A-1',3), (3,2,'B-2',1), (4,3,'Z-9',5);
         {products}"
    );
    let acl = |allow: &str, deny: &str, cids: &str| {
        if constant {
            format!(
                r#"{{"allow":{{"const":{allow}}},"deny":{{"const":{deny}}},"connector_ids":{{"const":{cids}}}}}"#
            )
        } else {
            r#"{"allow":"a","deny":"d","connector_ids":"c"}"#.to_string()
        }
    };
    let customers = acl(r#"["user:a","connector:c1"]"#, r#"["user:z"]"#, r#"["c1"]"#);
    let products_acl = acl("[]", "[]", r#"["c2"]"#);
    let json = format!(
        r#"{{"version":"1","source":{{"kind":"duckdb","path":"PATH"}},"governed":true,
 "nodes":[
  {{"label":"Customer","table":"customers","key":["customer_id"],"properties":{{"name":"name"}},"acl":{customers}}},
  {{"label":"Product","table":"products","key":["sku"],"properties":{{"name":"name"}},"acl":{products_acl}}}],
 "edges":[{{"type":"BOUGHT","table":"order_lines","key":["line_id"],
   "source":{{"label":"Customer","columns":["customer_id"]}},
   "target":{{"label":"Product","columns":["sku"]}},
   "properties":{{"quantity":"quantity"}}}}]}}"#
    );
    graph_in(dir, &setup, &json)
}

const UNIFORM_PRODUCTS: &str = "CREATE TABLE products(sku VARCHAR, name VARCHAR, a VARCHAR[], d VARCHAR[], c VARCHAR[]);
 INSERT INTO products VALUES ('A-1','Anvil',[],[],['c2']), ('B-2','Bolt',[],[],['c2']), ('Z-9',NULL,[],[],['c2']);";

fn table_acl_readers() -> Vec<Option<ReadVisibility>> {
    let v = |p: &[&str], allowed: Option<&[&str]>, open: &[&str]| ReadVisibility {
        open_connectors: open.iter().map(|s| s.to_string()).collect(),
        ..vis(p, allowed)
    };
    vec![
        None,
        Some(ReadVisibility {
            allow_all: true,
            ..Default::default()
        }),
        Some(v(&["user:a"], None, &[])),
        Some(v(&["user:b"], None, &[])),
        Some(v(&["user:a", "user:z"], None, &[])),
        Some(ReadVisibility {
            deny_all: true,
            ..vis(&["user:a"], None)
        }),
        Some(v(&["user:a"], Some(&["c1"]), &[])),
        Some(v(&["user:a"], Some(&["c9"]), &[])),
        Some(v(&["user:a"], Some(&["c1", "c2"]), &["c2"])),
        Some(v(&["connector:c1"], Some(&["c1", "c2"]), &["c2"])),
        Some(ReadVisibility {
            entry_strict: true,
            ..v(&["user:a"], Some(&["c1", "c2"]), &[])
        }),
    ]
}

const TABLE_ACL_QUERIES: &[&str] = &[
    "MATCH (c:Customer) RETURN count(c)",
    "MATCH (c:Customer) RETURN c ORDER BY c.customer_id",
    "MATCH (c:Customer) RETURN c.name ORDER BY c.customer_id LIMIT 2",
    "MATCH (c:Customer {customer_id: 2}) RETURN c.name",
    "MATCH (p:Product) RETURN count(p), count(p.name)",
    "MATCH (p:Product) RETURN p ORDER BY p.sku",
    "MATCH (c:Customer)-[b:BOUGHT]->(p:Product) RETURN c.customer_id, b, p.sku ORDER BY b.quantity",
    "MATCH (c:Customer) OPTIONAL MATCH (c)-[:BOUGHT]->(p:Product) RETURN c.customer_id, p.sku ORDER BY c.customer_id, p.sku",
    "MATCH (c:Customer)-[b:BOUGHT]->(p) WITH c, sum(b.quantity) AS q RETURN c.customer_id, q ORDER BY q",
    "MATCH (n) RETURN n.name ORDER BY n.name",
    "MATCH (n) RETURN n ORDER BY n.name LIMIT 3",
    "MATCH ()-[r]->() RETURN count(r)",
];

/// A label whose ACL is all constants answers every reader exactly as the same values in
/// every row's columns (the column path matches a stored graph: `oracle_*` tests).
#[test]
fn constant_acl_matches_the_same_acl_in_every_row() {
    let (d1, d2) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let uniform = table_acl_graph(d1.path(), false, UNIFORM_PRODUCTS);
    let constant = table_acl_graph(d2.path(), true, UNIFORM_PRODUCTS);
    let run = |g: &VirtualGraph, v: Option<&ReadVisibility>, q: &str| {
        go(&mut g.begin(v).unwrap(), q, &[])
            .map(|o| format!("{:?}", o.rows))
            .map_err(|e| (e.code(), e.to_string()))
    };
    let mut diffs = vec![];
    let mut rows = 0;
    for v in table_acl_readers() {
        for q in TABLE_ACL_QUERIES {
            let (got, want) = (run(&constant, v.as_ref(), q), run(&uniform, v.as_ref(), q));
            rows += want.as_ref().map_or(0, |w| w.len());
            if got != want {
                diffs.push(format!("{v:?}: {q}\n  got  {got:?}\n  want {want:?}"));
            }
        }
    }
    assert!(rows > 0);
    assert!(diffs.is_empty(), "{}", diffs.join("\n"));
}

/// A reader the constant ACL hides never reads the table: a `products` view that fails when
/// scanned answers it with no row, and no error; a reader who may see it reads the view.
#[test]
fn a_hidden_constant_label_reads_nothing() {
    let d = tempfile::tempdir().unwrap();
    let failing = "CREATE VIEW products AS SELECT CAST(error('products was read') AS VARCHAR) AS sku,
        'x' AS name, ['u']::VARCHAR[] AS a, ['u']::VARCHAR[] AS d, ['u']::VARCHAR[] AS c FROM range(3);";
    let g = table_acl_graph(d.path(), true, failing);
    let hidden = vis(&["user:a"], Some(&["c1"]));
    for q in [
        "MATCH (p:Product) RETURN count(p)",
        "MATCH (p:Product {sku: 'A-1'}) RETURN p",
        "MATCH (c:Customer)-[:BOUGHT]->(p:Product) RETURN count(*)",
        "MATCH (n) RETURN count(n)",
    ] {
        let out = go(&mut g.begin(Some(&hidden)).unwrap(), q, &[]);
        let out = out.unwrap_or_else(|e| panic!("{q}: {e}"));
        let want = if q.contains("{sku") { 0 } else { 1 };
        assert_eq!(out.rows.len(), want, "{q}");
        if q.starts_with("MATCH (n)") {
            assert_eq!(out.rows[0][0], int(3), "the customers only");
        } else if want == 1 {
            assert_eq!(out.rows[0][0], int(0), "{q}");
        }
    }
    let seen = ReadVisibility {
        open_connectors: vec!["c2".into()],
        ..vis(&["user:a"], Some(&["c1", "c2"]))
    };
    let e = go(
        &mut g.begin(Some(&seen)).unwrap(),
        "MATCH (p:Product) RETURN count(p)",
        &[],
    )
    .unwrap_err();
    assert!(e.to_string().contains("products was read"), "{e}");
}

/// A reader who sees a constant-ACL label reads it with the unrestricted SQL (no per-row filter,
/// so aggregates, LIMIT and key lookups push down as for the service); a hidden one reads no
/// table at all.
#[test]
fn a_visible_constant_label_reads_as_unrestricted() {
    let d = tempfile::tempdir().unwrap();
    let g = table_acl_graph(d.path(), true, UNIFORM_PRODUCTS);
    let sql = |v: Option<&ReadVisibility>, q: &str| {
        let out = go(&mut g.begin(v).unwrap(), &format!("EXPLAIN {q}"), &[]).unwrap();
        match &out.rows[0][3] {
            Out::Value(Value::Str(s)) => s.clone(),
            o => panic!("{o:?}"),
        }
    };
    let q = "MATCH (c:Customer) WHERE c.customer_id = 2 RETURN count(c)";
    let seen = vis(&["user:a"], None);
    assert_eq!(sql(Some(&seen), q), sql(None, q));
    assert!(!sql(Some(&seen), q).contains("bw_visible"));
    let hidden = sql(Some(&vis(&["user:b"], None)), q);
    assert!(!hidden.contains("\"customers\""), "{hidden}");
}

/// A relationship table with no single unique column, keyed by its two end columns
/// (ONLINE-API.md, relationship tables without a single-column key).
#[test]
fn an_edge_keyed_by_its_two_end_columns() {
    let d = tempfile::tempdir().unwrap();
    let setup = "
CREATE TABLE people(pid BIGINT, name VARCHAR);
INSERT INTO people VALUES (1,'Ana'), (2,'Bo'), (3,'Cy');
CREATE TABLE knows(from_id BIGINT, to_id BIGINT, since BIGINT);
INSERT INTO knows VALUES (1,2,2020), (1,3,2021), (2,3,2022), (3,1,2023);";
    let json = r#"{"version":"1","source":{"kind":"duckdb","path":"PATH"},
 "nodes":[{"label":"Person","table":"people","key":["pid"],"properties":{"name":"name"}}],
 "edges":[{"type":"KNOWS","table":"knows","key":["from_id","to_id"],
   "source":{"label":"Person","columns":["from_id"]},
   "target":{"label":"Person","columns":["to_id"]},
   "properties":{"since":"since"}}]}"#;
    let g = graph_in(d.path(), setup, json);
    let q = "MATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN elementId(r) AS id, a.name, b.name, r.since ORDER BY id";
    let first = rows(&g, q);
    assert_eq!(first.len(), 4);
    let ids: std::collections::BTreeSet<String> =
        first.iter().map(|r| format!("{:?}", r[0])).collect();
    assert_eq!(ids.len(), 4, "one identity per pair: {first:?}");
    // The same identities in another transaction, and a lookup by one of them.
    assert_eq!(rows(&g, q), first);
    let Out::Value(Value::Str(id)) = &first[0][0] else {
        panic!("{first:?}")
    };
    let one = rows(
        &g,
        &format!("MATCH ()-[r:KNOWS]->() WHERE elementId(r) = '{id}' RETURN r.since"),
    );
    assert_eq!(one.len(), 1);
}

fn list(items: Vec<Value>) -> Value {
    Value::List(items)
}

fn map(entries: &[(&str, Value)]) -> Value {
    Value::Map(
        entries
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect(),
    )
}

fn refusal(g: &VirtualGraph, q: &str) -> String {
    match go(&mut g.begin(None).unwrap(), q, &[]) {
        Err(VirtualError::Unsupported { construct }) => construct,
        other => panic!("expected a refusal for {q}, got {other:?}"),
    }
}

#[test]
fn collects_a_list_of_mixed_pairs_in_the_with_order() {
    let d = tempfile::tempdir().unwrap();
    let g = graph(d.path());
    let r = rows(
        &g,
        "MATCH (:Customer)-[:BOUGHT]->(p:Product) WITH p.sku AS id, count(*) AS n \
         ORDER BY n DESC, id LIMIT 3 RETURN collect([id, n]) AS v",
    );
    let pair = |s: &str, n| list(vec![Value::Str(s.into()), Value::Int(n)]);
    assert_eq!(
        r,
        vec![vec![Out::Value(list(vec![pair("A-1", 2), pair("B-2", 2)]))]]
    );
    // DISTINCT keeps each value's first place in that order.
    let r = rows(
        &g,
        "MATCH (:Customer)-[:BOUGHT]->(p:Product) WITH p.sku AS s ORDER BY s DESC \
         RETURN collect(DISTINCT s) AS d, collect(s) AS a",
    );
    let s = |v: &[&str]| list(v.iter().map(|s| Value::Str(s.to_string())).collect());
    assert_eq!(
        r,
        vec![vec![
            Out::Value(s(&["B-2", "A-1"])),
            Out::Value(s(&["B-2", "B-2", "A-1", "A-1"]))
        ]]
    );
}

#[test]
fn list_and_map_values_match_the_stored_engine() {
    let d = tempfile::tempdir().unwrap();
    let g = graph(d.path());
    let i = Value::Int;
    let ana = || Value::Str("Ana".into());
    let expected = vec![
        list(vec![i(1), i(2), i(3)]),
        list(vec![ana(), i(1)]),
        i(2),
        i(1),
        i(3),
        Value::Null,
        Value::Null,
        i(2),
        list(vec![i(2), i(3)]),
        list(vec![i(1), i(3), i(5)]),
        list(vec![i(2), i(3)]),
        map(&[("k", ana()), ("K", i(1))]),
        map(&[
            ("name", ana()),
            ("segment", Value::Str("smb".into())),
            ("x", i(1)),
        ]),
        list(vec![i(20), i(30)]),
        Value::Bool(true),
        Value::Null,
        Value::Bool(true),
        Value::Bool(false),
        ana(),
        i(2),
        list(vec![i(1), i(2), i(3)]),
        map(&[]),
        list(vec![i(2), i(3)]),
        Value::Null,
    ];
    let r = go(
        &mut g.begin(None).unwrap(),
        "MATCH (c:Customer {customer_id: 1}) RETURN [1, 2, 3] AS a, [c.name, 1] AS b, \
         size([1, 2]) AS s, [1, 2, 3][0] AS i0, [1, 2, 3][-1] AS il, [1, 2, 3][5] AS i5, \
         head([]) AS h, last([1, 2]) AS l, tail([1, 2, 3]) AS t, range(1, 5, 2) AS r, \
         [1, 2, 3][1..] AS sl, {k: c.name, K: 1} AS m, c{.name, .segment, x: 1} AS p, \
         [x IN [1, 2, 3] WHERE x > 1 | x * 10] AS lc, any(x IN [1, null] WHERE x = 1) AS an, \
         all(x IN [1, null] WHERE x = 1) AS al, none(x IN [] WHERE x = 1) AS no, \
         single(x IN [1, 1] WHERE x = 1) AS si, [c.name, 1][0] AS t0, size([c.name, 1]) AS ts, \
         [1, 2] + [3] AS cat, {} AS e, [1, 2, 3][-2..] AS neg, [1, 2][$n] AS pi",
        &[("n", Value::Int(7))],
    )
    .unwrap()
    .rows;
    assert_eq!(
        r,
        vec![expected.into_iter().map(Out::Value).collect::<Vec<_>>()]
    );
    // `.*` holds the non-null properties only; an absent node projects to null.
    let r = rows(
        &g,
        "MATCH (c:Customer {customer_id: 3}) OPTIONAL MATCH (c)-[:BOUGHT]->(p:Product) \
         RETURN c{.*} AS m, p{.name} AS pm",
    );
    assert_eq!(
        r,
        vec![vec![
            Out::Value(map(&[
                ("customer_id", Value::Int(3)),
                ("segment", Value::Str("smb".into()))
            ])),
            Out::Value(Value::Null)
        ]]
    );
}

#[test]
fn unwinds_lists_and_tests_membership_in_computed_lists() {
    let d = tempfile::tempdir().unwrap();
    let g = graph(d.path());
    let r = rows(
        &g,
        "UNWIND [3, 1, 2] AS x MATCH (c:Customer {customer_id: x}) RETURN x, c.name ORDER BY x",
    );
    assert_eq!(
        r,
        vec![
            vec![int(1), st("Ana")],
            vec![int(2), st("Zoë")],
            vec![int(3), Out::Value(Value::Null)]
        ]
    );
    let r = rows(
        &g,
        "MATCH (c:Customer) WITH collect(c.customer_id) AS ids UNWIND ids AS i RETURN sum(i) AS s",
    );
    assert_eq!(r, vec![vec![int(15)]]);
    let r = rows(
        &g,
        "MATCH (c:Customer {customer_id: 1}) UNWIND null AS x RETURN x",
    );
    assert!(r.is_empty());
    let r = rows(
        &g,
        "MATCH (c:Customer) WITH collect(c.name) AS names MATCH (d:Customer) \
         WHERE d.name IN names RETURN count(*) AS n",
    );
    assert_eq!(r, vec![vec![int(4)]]);
    let r = rows(
        &g,
        "MATCH (c:Customer {customer_id: 1}) WITH [c.name, null] AS l RETURN 'x' IN l AS a, 'Ana' IN l AS b",
    );
    assert_eq!(
        r,
        vec![vec![Out::Value(Value::Null), Out::Value(Value::Bool(true))]]
    );
}

#[test]
fn refuses_list_shapes_it_cannot_translate_with_a_hint() {
    let d = tempfile::tempdir().unwrap();
    let g = graph(d.path());
    for (q, construct) in [
        (
            "MATCH (c:Customer) RETURN [c.name, 1] AS l ORDER BY l",
            "ordering of lists or maps",
        ),
        (
            "MATCH (c:Customer) UNWIND [c.name, 1] AS x RETURN x",
            "list of values of different types",
        ),
        (
            "MATCH (c:Customer) WHERE [1, 2] = [1, 2] RETURN c",
            "comparison of lists or maps",
        ),
        (
            "MATCH (c:Customer) RETURN [c.name, 1][c.customer_id] AS x",
            "index or slice",
        ),
    ] {
        assert!(refusal(&g, q).contains(construct), "{q}");
    }
}

/// H1: no user expression is evaluated on a hidden row, so an error never quotes its values.
/// Customer 3 is hidden from `user:a` and holds the secret; visible rows hold 0 and 1.
#[test]
fn a_user_expression_never_runs_on_a_hidden_row() {
    let setup = format!(
        "{SETUP} ALTER TABLE customers ADD COLUMN amount BIGINT;
         UPDATE customers SET amount = CASE customer_id WHEN 1 THEN 1 WHEN 3 THEN 731942 ELSE 0 END;
         UPDATE order_lines SET quantity = 731942 WHERE line_id = 3;"
    );
    let d = tempfile::tempdir().unwrap();
    let g = graph_in(
        d.path(),
        &setup,
        &mapping_json(true, r#","amount":"amount""#),
    );
    let a = vis(&["user:a"], None);
    // Each would fail on the hidden row: an overflow quoting 731942, or a division by zero
    // that tells the row exists.
    let big = "4611686018427387904";
    for (q, want) in [
        (
            format!("MATCH (c:Customer) WHERE abs(c.amount * {big}) > 0 RETURN count(*)"),
            1,
        ),
        (
            "MATCH (c:Customer) WHERE c.amount * c.amount * c.amount * c.amount >= 0 \
             RETURN count(*)"
                .to_string(),
            2,
        ),
        (
            "MATCH (c:Customer) WHERE c.amount / (c.amount - 731942) >= 0 RETURN count(*)"
                .to_string(),
            2,
        ),
        (
            format!("MATCH (c:Customer) WITH c WHERE abs(c.amount * {big}) > 0 RETURN count(*)"),
            1,
        ),
        (
            format!(
                "MATCH (c:Customer) WITH c.amount AS x WHERE abs(x * {big}) > 0 RETURN count(*)"
            ),
            1,
        ),
        (
            "MATCH (c:Customer) WITH c.amount * c.amount * c.amount * c.amount AS x \
             WHERE x >= 0 RETURN count(*)"
                .to_string(),
            2,
        ),
        // Line 3 joins customer 2, hidden from user:a: its quantity is never computed.
        (
            "MATCH (c:Customer)-[b:BOUGHT]->(p:Product) \
             WHERE b.quantity * b.quantity * b.quantity * b.quantity >= 0 RETURN count(*)"
                .to_string(),
            3,
        ),
        (
            "MATCH ()-[b:BOUGHT]->() \
             WHERE b.quantity * b.quantity * b.quantity * b.quantity >= 0 RETURN count(*)"
                .to_string(),
            3,
        ),
    ] {
        match go(&mut g.begin(Some(&a)).unwrap(), &q, &[]) {
            Ok(out) => assert_eq!(out.rows, vec![vec![int(want)]], "{q}"),
            Err(e) => panic!("{q}: {e}"),
        }
    }
}

/// A live table answers a restricted reader as a table without the hidden rows does: rows, their
/// order when asked for, ids and errors. Every hidden row holds values that fail (a zero, a text
/// that is no number, a product that overflows), and so does one visible row of `t`.
#[test]
fn a_hidden_row_changes_no_answer_and_no_error() {
    let setup = |prune: &str| {
        format!(
            "{SETUP} DELETE FROM customers; DELETE FROM order_lines;
             ALTER TABLE customers ADD COLUMN amount BIGINT; ALTER TABLE customers ADD COLUMN t VARCHAR;
             INSERT INTO customers SELECT i, 'é' || (i % 7), CASE i % 5 WHEN 0 THEN 'SMB' ELSE 'ação' END,
                CASE i % 6 WHEN 0 THEN ['user:a'] WHEN 1 THEN ['user:b'] WHEN 2 THEN NULL
                  WHEN 3 THEN [NULL, 'user:a'] WHEN 4 THEN [''] ELSE ['user:a', 'user:b'] END,
                CASE WHEN i % 12 = 0 THEN ['user:a'] END, CASE WHEN i % 4 = 0 THEN ['c1'] END, 1 + i % 9, i::VARCHAR
              FROM range(6000) r(i);
             CREATE TEMP TABLE hid AS SELECT customer_id AS id FROM customers
              WHERE NOT (coalesce(list_contains(acl_allow, 'user:a'), false)
                AND NOT coalesce(list_contains(acl_deny, 'user:a'), false));
             UPDATE customers SET t = 'x', amount = CASE customer_id % 2 WHEN 0 THEN 0 ELSE 4611686018427387904 END
              WHERE customer_id IN (SELECT id FROM hid);
             INSERT INTO order_lines SELECT i, i % 6000, 'A-1', CASE WHEN i % 6000 IN (SELECT id FROM hid) THEN 0 ELSE 2 END
              FROM range(12000) r(i);
             {prune}"
        )
    };
    let json = mapping_json(true, r#","amount":"amount","t":"t""#);
    let (d1, d2) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let full = graph_in(d1.path(), &setup(""), &json);
    let left = graph_in(
        d2.path(),
        &setup(
            "DELETE FROM customers WHERE customer_id IN (SELECT id FROM hid);
             DELETE FROM order_lines WHERE customer_id IN (SELECT id FROM hid);",
        ),
        &json,
    );
    let a = vis(&["user:a"], None);
    let mut answered = 0;
    for q in [
        "MATCH (c:Customer) RETURN count(c), sum(100 / c.amount), max(c.amount * 4), min(toInteger(c.t))",
        "MATCH (c:Customer) RETURN sum(c.amount * 0.1), avg(1.0 / c.amount), stDev(c.amount)",
        "MATCH (c:Customer) RETURN 100 / c.amount AS x, count(*) AS n ORDER BY x",
        "MATCH (c:Customer) RETURN c.name AS n, sum(100 / c.amount) AS s ORDER BY s, n",
        "MATCH (c:Customer) RETURN c.customer_id AS c ORDER BY 100 / c.amount, c LIMIT 20",
        "MATCH (c:Customer) RETURN DISTINCT 100 / c.amount AS x ORDER BY x DESC SKIP 1 LIMIT 3",
        "MATCH (c:Customer) WHERE 100 / c.amount > 20 RETURN c.customer_id AS c ORDER BY c",
        "MATCH (c:Customer) WHERE c.segment = 'SMB' AND 100 / c.amount > 20 RETURN count(*)",
        "MATCH (c:Customer) WHERE toUpper(c.segment) = 'AÇÃO' AND toLower(c.name) = 'é1' RETURN count(*)",
        "MATCH (c:Customer) WHERE toInteger(c.t) > 3000 RETURN count(*)",
        "MATCH (c:Customer) WITH 100 / c.amount AS x WHERE x > 20 RETURN x, count(*) AS n ORDER BY x",
        "MATCH (c:Customer) WITH c, 100 / c.amount AS x ORDER BY x, c.customer_id LIMIT 9 RETURN c.customer_id, x",
        "MATCH (c:Customer) WITH c.segment AS s, sum(100 / c.amount) AS x WHERE x > 1 RETURN s, x ORDER BY s",
        "MATCH (c:Customer) WITH c WHERE CASE WHEN 100 / c.amount > 20 THEN true ELSE false END RETURN count(*)",
        "MATCH (c:Customer) RETURN CASE WHEN c.amount * 4 > 8 THEN 'a' ELSE 'b' END AS k, count(*) AS n ORDER BY k",
        "MATCH (c:Customer)-[b:BOUGHT]->(p:Product) RETURN sum(100 / b.quantity), sum(100 / c.amount), count(*)",
        "MATCH (c:Customer)-[b:BOUGHT]->(p:Product) WHERE 100 / b.quantity > 1 AND 100 / c.amount > 20 RETURN count(*)",
        "MATCH ()-[b:BOUGHT]->() RETURN sum(100 / b.quantity)",
        "MATCH (p:Product) OPTIONAL MATCH (p)<-[b:BOUGHT]-(c:Customer) WHERE 100 / b.quantity > 1 AND 100 / c.amount > 20 \
         RETURN p.sku AS p, count(c) AS n, sum(100 / c.amount) AS s ORDER BY p",
        "MATCH (p:Product) OPTIONAL MATCH (p)<-[b:BOUGHT]-(c:Customer) RETURN p.sku AS p, max(100 / b.quantity) AS m ORDER BY p",
        "MATCH (n) RETURN labels(n) AS l, count(*) AS n ORDER BY n, l",
        "MATCH (c:Customer {customer_id: 1}) RETURN 100 / c.amount",
        "MATCH (c:Customer {customer_id: 3}) RETURN 100 / c.amount",
        "MATCH (c:Customer) RETURN c.customer_id AS k, id(c) AS i ORDER BY k LIMIT 30",
        "MATCH (c:Customer) RETURN c ORDER BY c.customer_id LIMIT 30",
        // Errors: the same one, and only when a visible row fails.
        "MATCH (c:Customer) RETURN sum(c.amount / (c.amount - 1))",
        "MATCH (c:Customer) WHERE c.amount / (c.amount - 4) > 0 RETURN count(*)",
        "MATCH (c:Customer) RETURN c.customer_id AS c ORDER BY c / (c - 3)",
        "MATCH (c:Customer) RETURN sum(c.amount * 4611686018427387904)",
    ] {
        let ask = |g: &VirtualGraph| {
            go(&mut g.begin(Some(&a)).unwrap(), q, &[])
                .map(|out| out.rows)
                .map_err(|e| e.to_string())
        };
        let (got, want) = (ask(&full), ask(&left));
        answered += want.is_ok() as usize;
        assert_eq!(got, want, "{q}");
    }
    assert!(answered >= 23, "{answered}");
}

/// The absent node of an `OPTIONAL MATCH` hides nothing: an expression that could fail holds or not
/// on it as for a reader without restrictions.
#[test]
fn an_absent_node_answers_a_restricted_reader_as_any_other() {
    let d = tempfile::tempdir().unwrap();
    let g = governed(d.path());
    // Nobody bought the third product.
    let bought = "MATCH (p:Product) OPTIONAL MATCH (p)<-[:BOUGHT]-(c:Customer) WITH p, c";
    let a = vis(&["user:a"], None);
    let absent = format!("{bought} WHERE 1 / c.customer_id > 5 OR c.name IS NULL RETURN count(p)");
    assert_eq!(count(&g, &a, &absent), 1);
    let absent = format!("{bought} WITH coalesce(1 / c.customer_id, 7) AS x RETURN sum(x)");
    assert_eq!(count(&g, &a, &absent), 3 + 7);
}

/// H2: an edge table that declares its `sources` is judged by the reader's table axis.
#[test]
fn an_edge_table_from_a_blocked_table_reads_nothing() {
    let json = mapping_json(true, "")
        .replace(
            r#""allow":"acl_allow","deny":"acl_deny","connector_ids":"acl_cids""#,
            r#""allow":"acl_allow","deny":"acl_deny","connector_ids":"acl_cids","sources":{"const":["shop.customers"]}"#,
        )
        .replace(
            r#""acl":{"allow":"acl_allow"}"#,
            r#""acl":{"allow":"acl_allow","sources":{"const":["shop.catalog"]}}"#,
        )
        .replace(
            r#""properties":{"quantity":"quantity"}"#,
            r#""properties":{"quantity":"quantity"},"sources":["shop.order_lines"]"#,
        );
    let d = tempfile::tempdir().unwrap();
    let g = graph_in(d.path(), SETUP, &json);
    let scoped = |blocked: &[&str]| ReadVisibility {
        table_scope: Some(brainwire_core::acl::TableScope {
            names: blocked.iter().map(|s| s.to_string()).collect(),
            allow: false,
        }),
        ..vis(&["user:a"], None)
    };
    let e = "MATCH (c:Customer)-[b:BOUGHT]->(p:Product) RETURN count(b)";
    assert_eq!(count(&g, &scoped(&["other.table"]), e), 3);
    assert_eq!(count(&g, &scoped(&["Shop/Order_Lines"]), e), 0);
    assert_eq!(
        count(
            &g,
            &scoped(&["Shop/Order_Lines"]),
            "MATCH (c:Customer) RETURN count(c)"
        ),
        2
    );
}

/// The same for a relationship kept in a column of its node's own table, which is read without a
/// join: the node stays, the relationship goes.
#[test]
fn a_relationship_in_its_nodes_own_table_is_judged_by_its_own_sources() {
    let setup = "CREATE TABLE cities(id INTEGER, acl VARCHAR[]);
        INSERT INTO cities VALUES (1, ['user:a']);
        CREATE TABLE people(id INTEGER, city INTEGER, acl VARCHAR[]);
        INSERT INTO people VALUES (1, 1, ['user:a']), (2, NULL, ['user:a']);";
    let json = r#"{"version":"1","source":{"kind":"duckdb","path":"PATH"},"governed":true,
        "nodes":[{"label":"City","table":"cities","key":["id"],
                  "acl":{"allow":"acl","sources":{"const":["crm.cities"]}}},
                 {"label":"Person","table":"people","key":["id"],
                  "acl":{"allow":"acl","sources":{"const":["crm.people"]}}}],
        "edges":[{"type":"LIVES","table":"people","key":["id"],"sources":["hr.homes"],
                  "source":{"label":"Person","columns":["id"]},
                  "target":{"label":"City","columns":["city"]}}]}"#;
    let d = tempfile::tempdir().unwrap();
    let g = graph_in(d.path(), setup, json);
    let ask = |blocked: &str, q: &str| {
        let v = ReadVisibility {
            table_scope: Some(brainwire_core::acl::TableScope {
                names: vec![blocked.into()],
                allow: false,
            }),
            ..vis(&["user:a"], None)
        };
        count(&g, &v, q)
    };
    for (q, linked) in [
        ("MATCH (:Person)-[r:LIVES]->(:City) RETURN count(r)", 1),
        ("MATCH (:City)<-[r]-(:Person) RETURN count(r)", 1),
        (
            "MATCH (p:Person) OPTIONAL MATCH (p)-[:LIVES]->(c) RETURN count(c)",
            1,
        ),
    ] {
        assert_eq!(ask("other.table", q), linked, "{q}");
        assert_eq!(ask("hr.homes", q), 0, "{q}");
    }
    assert_eq!(ask("hr.homes", "MATCH (p:Person) RETURN count(p)"), 2);
}

#[test]
fn explicit_deny_hides_nodes_and_relationships_even_on_open_connectors() {
    let dir = tempfile::tempdir().unwrap();
    let graph = graph_in(dir.path(), SETUP, &mapping_json(true, ""));
    let reader = ReadVisibility {
        open_connectors: vec!["c1".into()],
        ..vis(&["user:a", "user:b"], Some(&["c1"]))
    };
    let mut tx = graph.begin(Some(&reader)).unwrap();
    for q in [
        "MATCH (c:Customer {customer_id:2}) RETURN c",
        "MATCH (c:Customer {customer_id:2})-[r:BOUGHT]->(p:Product) RETURN r",
    ] {
        assert!(go(&mut tx, q, &[]).unwrap().rows.is_empty());
    }
    assert_eq!(
        go(
            &mut tx,
            "MATCH (c:Customer {customer_id:1})-[r:BOUGHT]->(p:Product) RETURN r",
            &[]
        )
        .unwrap()
        .rows
        .len(),
        3
    );
}

/// People with single keys, regions with composite ones and an order table that is node and edge
/// at once; every table holds rows whose key has a NULL. Their values would break a sum, a
/// division or an overflow if they were read.
const KEYLESS: &str = "
CREATE TABLE people(id INTEGER, name VARCHAR, n BIGINT, acl VARCHAR[]);
INSERT INTO people VALUES (1,'Ana',1,['user:a']), (2,'Bo',2,['user:b']),
 (NULL,'ghost',9223372036854775807,['user:a']), (NULL,'ghost',0,['user:a']);
CREATE TABLE regions(country VARCHAR, code INTEGER, title VARCHAR, acl VARCHAR[]);
INSERT INTO regions VALUES ('BR',1,'Sul',['user:a']), ('BR',2,'Norte',['user:b']),
 ('BR',NULL,'ghost',['user:a']), (NULL,1,'ghost',['user:a']), (NULL,NULL,'ghost',['user:a']);
CREATE TABLE lives(id INTEGER, person INTEGER, country VARCHAR, code INTEGER);
INSERT INTO lives VALUES (1,1,'BR',1), (2,2,'BR',2), (3,1,'BR',NULL), (4,NULL,'BR',1),
 (5,1,NULL,1), (NULL,1,'BR',1);
CREATE TABLE orders(oid INTEGER, person INTEGER, acl VARCHAR[]);
INSERT INTO orders VALUES (10,1,['user:a']), (11,NULL,['user:a']), (NULL,1,['user:a']);
CREATE TABLE knows(a INTEGER, b INTEGER);
INSERT INTO knows VALUES (1,2), (1,NULL), (NULL,1), (NULL,NULL);
";

fn keyless(dir: &Path, governed: bool, cache: bool) -> VirtualGraph {
    let acl = if governed {
        r#","acl":{"allow":"acl"}"#
    } else {
        ""
    };
    let json = format!(
        r#"{{"version":"1","source":{{"kind":"duckdb","path":"PATH"}},"governed":{governed},"cache":{cache},
 "nodes":[{{"label":"Person","table":"people","key":["id"],"properties":{{"name":"name","n":"n"}}{acl}}},
  {{"label":"Region","table":"regions","key":["country","code"],"properties":{{"title":"title"}}{acl}}},
  {{"label":"Order","table":"orders","key":["oid"]{acl}}}],
 "edges":[{{"type":"LIVES","table":"lives","key":["id"],
   "source":{{"label":"Person","columns":["person"]}},
   "target":{{"label":"Region","columns":["country","code"]}}}},
  {{"type":"PLACED_BY","table":"orders","key":["oid"],
   "source":{{"label":"Order","columns":["oid"]}},"target":{{"label":"Person","columns":["person"]}}}},
  {{"type":"KNOWS","table":"knows","key":["a","b"],
   "source":{{"label":"Person","columns":["a"]}},"target":{{"label":"Person","columns":["b"]}}}}]}}"#
    );
    let path = dir.join("keyless.duckdb");
    let c = duckdb::Connection::open(&path).unwrap();
    c.execute_batch(KEYLESS).unwrap();
    drop(c);
    let m = VirtualMapping::from_json(&json.replace("PATH", &path.to_string_lossy())).unwrap();
    // What `vgraph create` runs before it accepts a mapping.
    brainwire_virtual::check::check_source(&m, &DuckSource::open(&m.source, &options()).unwrap())
        .unwrap();
    VirtualGraph::open_with_cache("keyless", m, &options(), Some(&dir.join("cache"))).unwrap()
}

#[test]
fn a_row_without_a_whole_key_is_no_node_and_no_relationship() {
    // (query, unrestricted, reader user:a), each a sorted list of rows.
    let corpus: &[(&str, &[&str], &[&str])] = &[
        ("MATCH (p:Person) RETURN count(p)", &["2"], &["1"]),
        ("MATCH (p:Person) RETURN count(*)", &["2"], &["1"]),
        ("MATCH (r:Region) RETURN count(*)", &["2"], &["1"]),
        ("MATCH (n) RETURN count(*)", &["6"], &["4"]),
        (
            "MATCH (n) RETURN DISTINCT labels(n)[0], n.name, n.title",
            &[
                "Order null null",
                "Person Ana null",
                "Person Bo null",
                "Region null Norte",
                "Region null Sul",
            ],
            &["Order null null", "Person Ana null", "Region null Sul"],
        ),
        (
            "MATCH (r:Region) RETURN r.title",
            &["Norte", "Sul"],
            &["Sul"],
        ),
        (
            "MATCH (r:Region) WHERE r.country = 'BR' RETURN r.title",
            &["Norte", "Sul"],
            &["Sul"],
        ),
        ("MATCH (n {name: 'ghost'}) RETURN count(*)", &["0"], &["0"]),
        (
            "MATCH (r:Region) WHERE r.entity_id IS NULL OR r.code IS NULL RETURN count(*)",
            &["0"],
            &["0"],
        ),
        (
            "MATCH (r:Region) WHERE r.title STARTS WITH 'g' RETURN r LIMIT 5",
            &[],
            &[],
        ),
        (
            "MATCH (p:Person) RETURN sum(p.n), max(p.n), collect(p.name)[5]",
            &["3 2 null"],
            &["1 1 null"],
        ),
        (
            "MATCH (p:Person) WHERE p.n + 1 > 0 AND 10 / p.n > 0 RETURN count(*)",
            &["2"],
            &["1"],
        ),
        (
            "MATCH (p:Person) RETURN p.name ORDER BY p.n DESC LIMIT 1",
            &["Bo"],
            &["Ana"],
        ),
        (
            "MATCH (p:Person) WITH p.name AS name, count(*) AS c RETURN name, c",
            &["Ana 1", "Bo 1"],
            &["Ana 1"],
        ),
        (
            "MATCH (p:Person)-[l:LIVES]->(r:Region) RETURN p.name, l.id, r.title",
            &["Ana 1 Sul", "Bo 2 Norte"],
            &["Ana 1 Sul"],
        ),
        (
            "MATCH (r:Region)<-[l:LIVES]-(p:Person) RETURN count(*)",
            &["2"],
            &["1"],
        ),
        ("MATCH ()-[l:LIVES]->() RETURN count(l)", &["2"], &["1"]),
        ("MATCH ()-[l]-() RETURN count(l)", &["8"], &["4"]),
        (
            "MATCH (o:Order)-[:PLACED_BY]->(p:Person) RETURN o.oid, p.name",
            &["10 Ana"],
            &["10 Ana"],
        ),
        (
            "MATCH (a:Person)-[:KNOWS]-(b:Person) RETURN a.name, b.name",
            &["Ana Bo", "Bo Ana"],
            &[],
        ),
        (
            "MATCH (p:Person) OPTIONAL MATCH (p)-[:LIVES]->(r) RETURN p.name, r.title",
            &["Ana Sul", "Bo Norte"],
            &["Ana Sul"],
        ),
        (
            "MATCH (o:Order) OPTIONAL MATCH (o)-[k:PLACED_BY]->(p) RETURN o.oid, p.name, k IS NULL",
            &["10 Ana false", "11 null true"],
            &["10 Ana false", "11 null true"],
        ),
    ];
    let reader = vis(&["user:a"], None);
    for (governed, cache) in [(false, false), (false, true), (true, false), (true, true)] {
        let d = tempfile::tempdir().unwrap();
        let g = keyless(d.path(), governed, cache);
        if cache {
            let start = std::time::Instant::now();
            // EXPLAIN's fifth column: does it read the cache?
            while rows(&g, "EXPLAIN MATCH (p:Person) RETURN count(p)")[0][4]
                != Out::Value(Value::Bool(true))
            {
                assert!(start.elapsed().as_secs() < 60, "the cache was never used");
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
        }
        let text = |v: Option<&ReadVisibility>, q: &str| -> Vec<String> {
            let out = go(&mut g.begin(v).unwrap(), q, &[]);
            let out = out.unwrap_or_else(|e| panic!("{q}: {e}"));
            let mut rows: Vec<String> = out
                .rows
                .iter()
                .map(|r| {
                    let cells: Vec<String> = r
                        .iter()
                        .map(|c| match c {
                            Out::Value(Value::Int(i)) => i.to_string(),
                            Out::Value(Value::Str(s)) => s.to_string(),
                            Out::Value(Value::Bool(b)) => b.to_string(),
                            Out::Value(Value::Null) => "null".into(),
                            o => format!("{o:?}"),
                        })
                        .collect();
                    cells.join(" ")
                })
                .collect();
            rows.sort();
            rows
        };
        for (q, all, some) in corpus {
            assert_eq!(
                text(None, q),
                *all,
                "governed {governed}, cache {cache}: {q}"
            );
            if governed {
                assert_eq!(text(Some(&reader), q), *some, "user:a, cache {cache}: {q}");
            }
        }
    }
}
