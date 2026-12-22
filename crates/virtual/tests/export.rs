#![cfg(feature = "duckdb-engine")]
use brainwire_core::value::Value;
use brainwire_cypher::{ExecutionLimits, ExternalQueryBudget, Out, QueryMemoryPool};
use brainwire_virtual::duck::SourceTxn;
use brainwire_virtual::duck::{DuckOptions, DuckSource};
use brainwire_virtual::error::VirtualError;
use brainwire_virtual::export::{full_rows, keys_sql, ontology, property_types, FullRow, Table};
use brainwire_virtual::graph::VirtualGraph;
use brainwire_virtual::mapping::VirtualMapping;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

const SETUP: &str = "
CREATE TABLE stores(country VARCHAR, code BIGINT, name VARCHAR, opened DATE, seen TIMESTAMPTZ,
    note VARCHAR, secret VARCHAR, acl_allow VARCHAR[], acl_deny VARCHAR[], acl_cids VARCHAR[], src VARCHAR);
INSERT INTO stores VALUES
 ('BR', 1, 'Sul', DATE '2020-03-04', TIMESTAMPTZ '2021-05-06 07:08:09+00', 'n1', 's1', ['user:a'], ['user:z'], ['c1'], 't1'),
 ('PT', 2, 'Açores', DATE '2019-01-02', NULL, NULL, 's2', NULL, NULL, NULL, NULL);
CREATE TABLE products(sku VARCHAR, title VARCHAR);
INSERT INTO products VALUES ('A-1','Anvil'), ('B-2','Bolt');
CREATE TABLE stocked(line_id BIGINT, country VARCHAR, code BIGINT, sku VARCHAR, qty BIGINT);
INSERT INTO stocked VALUES (1,'BR',1,'A-1',5), (2,'PT',2,'B-2',NULL);
";

const MAPPING: &str = r#"{"version":"1","source":{"kind":"duckdb","path":"PATH"},"governed":true,
 "nodes":[
  {"label":"Store","table":"stores","key":["country","code"],
   "properties":{"name":"name","opened":"opened","seen":"seen","note":"note"},
   "acl":{"allow":"acl_allow","deny":"acl_deny","connector_ids":"acl_cids","source_table":"src"}},
  {"label":"Product","table":"products","key":["sku"],"properties":{"title":"title"},
   "acl":{"allow":"title"}}],
 "edges":[{"type":"STOCKS","table":"stocked","key":["line_id"],
   "source":{"label":"Store","columns":["country","code"]},
   "target":{"label":"Product","columns":["sku"]},
   "properties":{"qty":"qty"}}]}"#;

struct KeyRow {
    key: String,
    hash: u64,
    source: Option<String>,
    target: Option<String>,
}

fn text(v: &Value) -> Option<String> {
    match v {
        Value::Str(s) => Some(s.clone()),
        _ => None,
    }
}

/// Every keyed row of `table` through `keys_sql`, as materialize reads it.
fn keys(
    txn: &mut SourceTxn,
    _mapping: &VirtualMapping,
    table: Table<'_>,
) -> Result<Vec<KeyRow>, VirtualError> {
    let sql = format!(
        "SELECT key, CAST(hash AS VARCHAR), source, target FROM ({})",
        keys_sql(txn, table)?
    );
    Ok(txn
        .query(&sql, &[], &mut |_| Ok(()))?
        .into_iter()
        .map(|row| KeyRow {
            key: text(&row[0]).unwrap(),
            hash: text(&row[1]).unwrap().parse().unwrap(),
            source: text(&row[2]),
            target: text(&row[3]),
        })
        .collect())
}

/// The full rows of the given keys through `full_rows`, as materialize reads them.
fn rows(
    txn: &mut SourceTxn,
    _mapping: &VirtualMapping,
    table: Table<'_>,
    keys: &[String],
) -> Result<Vec<FullRow>, VirtualError> {
    let values: Vec<String> = keys
        .iter()
        .map(|k| format!("('{}')", k.replace('\'', "''")))
        .collect();
    let only = format!("(VALUES {}) AS v(key)", values.join(", "));
    let mut out = Vec::new();
    full_rows(txn, table, Some(&only), &mut |row| {
        out.push(row);
        Ok::<_, VirtualError>(())
    })?;
    Ok(out)
}

fn options() -> DuckOptions {
    DuckOptions {
        memory_limit_mib: 512,
        threads: 2,
        extension_dir: None,
        spill: None,
    }
}

struct Fx {
    mapping: VirtualMapping,
    path: std::path::PathBuf,
    _dir: tempfile::TempDir,
}

fn fixture() -> Fx {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("shop.duckdb");
    let c = duckdb::Connection::open(&path).unwrap();
    c.execute_batch(SETUP).unwrap();
    drop(c);
    let mapping =
        VirtualMapping::from_json(&MAPPING.replace("PATH", &path.to_string_lossy())).unwrap();
    Fx {
        mapping,
        path,
        _dir: dir,
    }
}

fn exec(path: &Path, sql: &str) {
    duckdb::Connection::open(path)
        .unwrap()
        .execute_batch(sql)
        .unwrap();
}

fn budget() -> ExternalQueryBudget {
    ExternalQueryBudget::begin(
        &ExecutionLimits::default(),
        &Arc::new(QueryMemoryPool::new(1 << 30)),
        Arc::new(AtomicBool::new(false)),
    )
    .unwrap()
}

#[test]
fn keys_use_the_virtual_graph_identity() {
    let fx = fixture();
    let g = VirtualGraph::open("shop", fx.mapping.clone(), &options()).unwrap();
    let out = g
        .begin(None)
        .unwrap()
        .run(
            "MATCH (n:Store) RETURN n.entity_id ORDER BY n.entity_id",
            &BTreeMap::new(),
            &mut budget(),
        )
        .unwrap();
    let virtual_ids: Vec<String> = out
        .rows
        .iter()
        .map(|r| match &r[0] {
            Out::Value(Value::Str(s)) => s.clone(),
            o => panic!("{o:?}"),
        })
        .collect();
    let source = DuckSource::open(&fx.mapping.source, &options()).unwrap();
    let mut txn = source.begin(None).unwrap();
    let mut got: Vec<String> = keys(&mut txn, &fx.mapping, Table::Vertex(&fx.mapping.nodes[0]))
        .unwrap()
        .into_iter()
        .map(|k| k.key)
        .collect();
    got.sort();
    assert_eq!(got, virtual_ids);
    assert_eq!(got[0], r#"["BR",1]"#);
    let mut products: Vec<String> =
        keys(&mut txn, &fx.mapping, Table::Vertex(&fx.mapping.nodes[1]))
            .unwrap()
            .into_iter()
            .map(|k| k.key)
            .collect();
    products.sort();
    assert_eq!(products, ["A-1", "B-2"]);
}

#[test]
fn hash_changes_only_when_content_changes() {
    let fx = fixture();
    let hashes = |fx: &Fx| -> BTreeMap<String, u64> {
        let source = DuckSource::open(&fx.mapping.source, &options()).unwrap();
        let mut txn = source.begin(None).unwrap();
        keys(&mut txn, &fx.mapping, Table::Vertex(&fx.mapping.nodes[0]))
            .unwrap()
            .into_iter()
            .map(|k| (k.key, k.hash))
            .collect()
    };
    let before = hashes(&fx);
    exec(
        &fx.path,
        "UPDATE stores SET secret = 'changed' WHERE code = 1",
    );
    assert_eq!(hashes(&fx), before, "an unmapped column changes nothing");
    exec(&fx.path, "UPDATE stores SET name = 'Sul2' WHERE code = 1");
    let after = hashes(&fx);
    assert_ne!(after[r#"["BR",1]"#], before[r#"["BR",1]"#]);
    assert_eq!(after[r#"["PT",2]"#], before[r#"["PT",2]"#]);
    exec(
        &fx.path,
        "UPDATE stores SET acl_allow = ['user:b'] WHERE code = 2",
    );
    assert_ne!(hashes(&fx)[r#"["PT",2]"#], before[r#"["PT",2]"#]);
}

#[test]
fn rows_convert_like_the_virtual_graph() {
    let fx = fixture();
    let g = VirtualGraph::open("shop", fx.mapping.clone(), &options()).unwrap();
    let source = DuckSource::open(&fx.mapping.source, &options()).unwrap();
    let mut txn = source.begin(None).unwrap();
    let ks = [r#"["BR",1]"#.to_string(), r#"["PT",2]"#.to_string()];
    let got = rows(
        &mut txn,
        &fx.mapping,
        Table::Vertex(&fx.mapping.nodes[0]),
        &ks,
    )
    .unwrap();
    assert_eq!(got.len(), 2);
    for row in got {
        let params = BTreeMap::from([("k".to_string(), Value::Str(row.key.clone()))]);
        let out = g
            .begin(None)
            .unwrap()
            .run(
                "MATCH (n:Store {entity_id: $k}) RETURN n",
                &params,
                &mut budget(),
            )
            .unwrap();
        let Out::Node(n) = &out.rows[0][0] else {
            panic!()
        };
        let mut want = n.props.clone();
        want.remove("entity_id");
        assert_eq!(row.props, want, "{}", row.key);
    }
    let one = rows(
        &mut txn,
        &fx.mapping,
        Table::Vertex(&fx.mapping.nodes[0]),
        &ks[..1],
    )
    .unwrap();
    assert_eq!(one[0].props["opened"], Value::Str("2020-03-04".into()));
    assert_eq!(
        one[0].props["seen"],
        Value::Str("2021-05-06T07:08:09Z".into())
    );
    assert_eq!(one[0].props["country"], Value::Str("BR".into()));
    let two = rows(
        &mut txn,
        &fx.mapping,
        Table::Vertex(&fx.mapping.nodes[0]),
        &ks[1..],
    )
    .unwrap();
    assert!(!two[0].props.contains_key("note"));
}

#[test]
fn rows_carry_acl_and_endpoints() {
    let fx = fixture();
    let source = DuckSource::open(&fx.mapping.source, &options()).unwrap();
    let mut txn = source.begin(None).unwrap();
    let ks = [r#"["BR",1]"#.to_string(), r#"["PT",2]"#.to_string()];
    let mut stores = rows(
        &mut txn,
        &fx.mapping,
        Table::Vertex(&fx.mapping.nodes[0]),
        &ks,
    )
    .unwrap();
    stores.sort_by(|a, b| a.key.cmp(&b.key));
    let acl = stores[0].acl.as_ref().unwrap();
    assert_eq!(acl.allow, ["user:a"]);
    assert_eq!(acl.deny, ["user:z"]);
    assert_eq!(acl.connector_ids, ["c1"]);
    assert_eq!(acl.source_table.as_deref(), Some("t1"));
    assert!(acl.sources.is_empty());
    assert!(stores[1].acl.is_none(), "a NULL allow stamps no ACL");
    let edges = rows(
        &mut txn,
        &fx.mapping,
        Table::Edge(&fx.mapping.edges[0]),
        &["1".into(), "2".into()],
    )
    .unwrap();
    let e1 = edges.iter().find(|e| e.key == "1").unwrap();
    assert_eq!(e1.source.as_deref(), Some(r#"["BR",1]"#));
    assert_eq!(e1.target.as_deref(), Some("A-1"));
    assert_eq!(e1.props["qty"], Value::Int(5));
    let e2 = edges.iter().find(|e| e.key == "2").unwrap();
    assert!(!e2.props.contains_key("qty"));
    let ek = keys(&mut txn, &fx.mapping, Table::Edge(&fx.mapping.edges[0])).unwrap();
    assert_eq!(ek.len(), 2);
    assert!(ek.iter().all(|k| k.source.is_some() && k.target.is_some()));
}

#[test]
fn ontology_matches_the_oracle_shape() {
    let fx = fixture();
    let source = DuckSource::open(&fx.mapping.source, &options()).unwrap();
    let txn = source.begin(None).unwrap();
    let types = property_types(&txn, &fx.mapping).unwrap();
    let o = ontology(&fx.mapping, &types);
    let store = o.nodes.iter().find(|n| n.label == "Store").unwrap();
    for p in ["country", "code", "name", "opened", "seen", "note"] {
        assert!(store.properties.iter().any(|x| x == p), "{p}");
    }
    assert!(!store.properties.iter().any(|x| x == "secret"));
    assert_eq!(store.property_types.len(), 6);
    let e = &o.edges[0];
    assert_eq!(e.name, "STOCKS");
    assert_eq!(
        e.merge_key_fields.as_deref(),
        Some(&["edge_key".to_string()][..])
    );
    assert_eq!(e.properties[0], "edge_key");
    assert!(e.properties.iter().any(|p| p == "line_id"));
    assert_eq!(
        (e.from.label.as_str(), e.to.label.as_str()),
        ("Store", "Product")
    );
}

/// Constant ACL fields are copied like column ones, merged with the columns of the same table;
/// a changed constant changes every row's hash, so materialize rewrites the stored ACL.
#[test]
fn rows_carry_constant_acl_and_its_hash() {
    let fx = fixture();
    let with = |cids: &str| {
        let json = MAPPING.replace("PATH", &fx.path.to_string_lossy()).replace(
            r#""connector_ids":"acl_cids","source_table":"src""#,
            &format!(r#""connector_ids":{{"const":{cids}}},"sources":{{"const":["fed/stores"]}}"#),
        );
        VirtualMapping::from_json(&json).unwrap()
    };
    let (a, b) = (with(r#"["i1"]"#), with(r#"["i2"]"#));
    let source = DuckSource::open(&a.source, &options()).unwrap();
    let mut txn = source.begin(None).unwrap();
    let ks = [r#"["BR",1]"#.to_string(), r#"["PT",2]"#.to_string()];
    let mut stores = rows(&mut txn, &a, Table::Vertex(&a.nodes[0]), &ks).unwrap();
    stores.sort_by(|x, y| x.key.cmp(&y.key));
    let acl = stores[0].acl.as_ref().unwrap();
    assert_eq!(acl.allow, ["user:a"]);
    assert_eq!(acl.deny, ["user:z"]);
    assert_eq!(acl.connector_ids, ["i1"]);
    assert_eq!(acl.sources, ["fed/stores"]);
    assert!(
        stores[1].acl.is_none(),
        "a NULL allow column still stamps no ACL"
    );
    let hashes = |m: &VirtualMapping, txn: &mut SourceTxn| -> Vec<u64> {
        let mut k = keys(txn, m, Table::Vertex(&m.nodes[0])).unwrap();
        k.sort_by(|x, y| x.key.cmp(&y.key));
        k.iter().map(|r| r.hash).collect()
    };
    let (ha, hb) = (hashes(&a, &mut txn), hashes(&b, &mut txn));
    assert!(ha.iter().zip(&hb).all(|(x, y)| x != y), "{ha:?} {hb:?}");
    // A table whose ACL is all constants: every row carries it.
    let json = MAPPING.replace("PATH", &fx.path.to_string_lossy()).replace(
        r#""acl":{"allow":"title"}"#,
        r#""acl":{"allow":{"const":[]},"connector_ids":{"const":["i1"]}}"#,
    );
    let m = VirtualMapping::from_json(&json).unwrap();
    let products = rows(
        &mut txn,
        &m,
        Table::Vertex(&m.nodes[1]),
        &["A-1".into(), "B-2".into()],
    )
    .unwrap();
    assert_eq!(products.len(), 2);
    for p in products {
        let acl = p.acl.unwrap();
        assert!(
            acl.allow.is_empty(),
            "a constant [] is an empty list, not NULL"
        );
        assert_eq!(acl.connector_ids, ["i1"]);
    }
}

/// A row with a NULL in any key column is no node or relationship, as the virtual graph reads it.
#[test]
fn a_row_without_a_whole_key_is_not_exported() {
    let f = fixture();
    exec(
        &f.path,
        "INSERT INTO stores(country, code, name) VALUES ('BR', NULL, 'ghost'), (NULL, 3, 'ghost');
         INSERT INTO products VALUES (NULL, 'ghost');
         INSERT INTO stocked VALUES (NULL, 'BR', 1, 'A-1', 1);",
    );
    let source = DuckSource::open(&f.mapping.source, &options()).unwrap();
    let mut txn = source.begin(None).unwrap();
    for (table, want) in [
        (Table::Vertex(&f.mapping.nodes[0]), 2),
        (Table::Vertex(&f.mapping.nodes[1]), 2),
        (Table::Edge(&f.mapping.edges[0]), 2),
    ] {
        assert_eq!(keys(&mut txn, &f.mapping, table).unwrap().len(), want);
        let mut n = 0;
        full_rows(&mut txn, table, None, &mut |_| {
            n += 1;
            Ok::<_, VirtualError>(())
        })
        .unwrap();
        assert_eq!(n, want);
    }
}
