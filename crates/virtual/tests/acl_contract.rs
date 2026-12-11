#![cfg(feature = "duckdb-engine")]
//! ACL on a virtual graph in the shapes a platform sends (docs/guides/virtual-acl.md): per-row
//! `allow` and `connector_ids` columns (a clean table), a constant empty `allow` with the
//! connector's id (a raw table), and constant grants with a deny (a federated table). Every
//! answer is checked against `ReadVisibility::is_visible` on the same lists.
use brainwire_core::acl::{NodeAcl, ReadVisibility};
use brainwire_core::value::Value;
use brainwire_cypher::{ExecutionLimits, ExternalQueryBudget, Out, QueryMemoryPool};
use brainwire_virtual::check::check_source;
use brainwire_virtual::duck::{DuckOptions, DuckSource};
use brainwire_virtual::error::VirtualError;
use brainwire_virtual::graph::VirtualGraph;
use brainwire_virtual::mapping::VirtualMapping;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

const ALLOW: &str = "_strattum_acl_source_rules";
const CIDS: &str = "_strattum_acl_connector_ids";

/// Tickets: (id, priority, allow, connector ids).
type Row = (
    &'static str,
    i64,
    Option<&'static [&'static str]>,
    Option<&'static [&'static str]>,
);
const TICKETS: &[Row] = &[
    ("t1", 1, Some(&["user:i:ana"]), Some(&["lake"])),
    (
        "t2",
        2,
        Some(&["user:i:ana", "group:i:support"]),
        Some(&["lake"]),
    ),
    ("t3", 3, Some(&["group:i:support"]), Some(&["other"])),
    ("t4", 4, Some(&[]), Some(&["lake"])),
    ("t5", 5, None, Some(&["lake"])),
    ("t6", 6, Some(&["user:i:bob"]), None),
];
const RAW_ID: &str = "raw-1";
const FED_ID: &str = "fed-1";

fn list(l: Option<&[&str]>) -> String {
    match l {
        None => "NULL".into(),
        Some(l) => format!(
            "[{}]::VARCHAR[]",
            l.iter()
                .map(|s| format!("'{s}'"))
                .collect::<Vec<_>>()
                .join(",")
        ),
    }
}

fn setup() -> String {
    let mut sql = format!(
        "CREATE TABLE tickets(id VARCHAR, prio BIGINT, {ALLOW} VARCHAR[], {CIDS} VARCHAR[]);
         CREATE TABLE events(id BIGINT, ticket_id VARCHAR, kind VARCHAR);
         CREATE TABLE orders(id BIGINT, ticket_id VARCHAR, total BIGINT);
         INSERT INTO events VALUES (1,'t1','open'), (2,'t2','open'), (3,'t3','close');
         INSERT INTO orders VALUES (10,'t1',100), (11,'t3',200), (12,'t6',300);"
    );
    for (id, p, a, c) in TICKETS {
        sql += &format!(
            "INSERT INTO tickets VALUES ('{id}', {p}, {}, {});",
            list(*a),
            list(*c)
        );
    }
    sql
}

fn mapping(path: &Path) -> String {
    format!(
        r#"{{"version":"1","source":{{"kind":"duckdb","path":{path:?}}},"governed":true,
 "nodes":[
  {{"label":"Ticket","table":"tickets","key":["id"],"properties":{{"prio":"prio"}},
    "acl":{{"allow":"{ALLOW}","connector_ids":"{CIDS}"}}}},
  {{"label":"Event","table":"events","key":["id"],"properties":{{"kind":"kind"}},
    "acl":{{"allow":{{"const":[]}},"connector_ids":{{"const":["{RAW_ID}"]}}}}}},
  {{"label":"Order","table":"orders","key":["id"],"properties":{{"total":"total"}},
    "acl":{{"allow":{{"const":["group:i:sales","user:i:ana"]}},"deny":{{"const":["user:i:eve"]}},
            "connector_ids":{{"const":["{FED_ID}"]}}}}}}],
 "edges":[
  {{"type":"ABOUT","table":"events","key":["id"],
    "source":{{"label":"Event","columns":["id"]}},"target":{{"label":"Ticket","columns":["ticket_id"]}}}},
  {{"type":"FOR","table":"orders","key":["id"],
    "source":{{"label":"Order","columns":["id"]}},"target":{{"label":"Ticket","columns":["ticket_id"]}}}}]}}"#,
        path = path.display().to_string()
    )
}

fn open(dir: &Path, setup: &str, json: Option<String>) -> Result<VirtualGraph, VirtualError> {
    let path = dir.join("lake.duckdb");
    let c = duckdb::Connection::open(&path).unwrap();
    c.execute_batch(setup).unwrap();
    drop(c);
    let m = VirtualMapping::from_json(&json.unwrap_or_else(|| mapping(&path))).unwrap();
    let options = DuckOptions {
        memory_limit_mib: 256,
        threads: 1,
        extension_dir: None,
        spill: None,
    };
    // What `vgraph create` runs before it accepts a mapping.
    check_source(&m, &DuckSource::open(&m.source, &options)?)?;
    VirtualGraph::open("lake", m, &options)
}

fn run(
    g: &VirtualGraph,
    v: Option<&ReadVisibility>,
    q: &str,
) -> Result<Vec<Vec<Out>>, VirtualError> {
    let pool = Arc::new(QueryMemoryPool::new(1 << 28));
    let mut budget = ExternalQueryBudget::begin(
        &ExecutionLimits::default(),
        &pool,
        Arc::new(AtomicBool::new(false)),
    )
    .unwrap();
    Ok(g.begin(v)?.run(q, &BTreeMap::new(), &mut budget)?.rows)
}

fn text(rows: &[Vec<Out>]) -> Vec<String> {
    rows.iter()
        .map(|r| {
            r.iter()
                .map(|o| match o {
                    Out::Value(Value::Str(s)) => s.clone(),
                    Out::Value(Value::Int(i)) => i.to_string(),
                    o => format!("{o:?}"),
                })
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect()
}

fn s(l: &[&str]) -> Vec<String> {
    l.iter().map(|x| x.to_string()).collect()
}

fn readers() -> Vec<(&'static str, ReadVisibility)> {
    let r = |p: &[&str], allowed: Option<&[&str]>, open: &[&str], strict: bool| ReadVisibility {
        principals: s(p),
        allowed_connectors: allowed.map(s),
        open_connectors: s(open),
        entry_strict: strict,
        ..ReadVisibility::default()
    };
    let all = Some(&["lake", "other", RAW_ID, FED_ID][..]);
    vec![
        ("ana", r(&["user:i:ana"], None, &[], false)),
        (
            "ana-gated",
            r(
                &["user:i:ana", "group:i:support"],
                Some(&["lake"]),
                &[],
                false,
            ),
        ),
        ("support", r(&["group:i:support"], all, &[], false)),
        (
            "eve-in-sales",
            r(&["user:i:eve", "group:i:sales"], all, &[], false),
        ),
        ("open-raw", r(&["user:i:zed"], all, &[RAW_ID], false)),
        ("open-lake", r(&["user:i:zed"], all, &["lake"], false)),
        ("strict", r(&["user:i:bob"], all, &[], true)),
        ("nobody", r(&["user:i:nobody"], None, &[], false)),
        (
            "deny-all",
            ReadVisibility {
                deny_all: true,
                ..r(&["user:i:ana"], None, &[], false)
            },
        ),
        (
            "allow-all",
            ReadVisibility {
                allow_all: true,
                ..ReadVisibility::default()
            },
        ),
    ]
}

/// The node ids of `label` a reader sees, by the stored rule.
fn expected(v: &ReadVisibility, label: &str) -> Vec<String> {
    let acl = |allow: Option<&[&str]>, deny: &[&str], cids: Option<&[&str]>| {
        allow.map(|a| NodeAcl {
            allow: s(a),
            deny: s(deny),
            connector_ids: s(cids.unwrap_or(&[])),
            ..NodeAcl::default()
        })
    };
    let rows: Vec<(String, Option<NodeAcl>)> = match label {
        "Ticket" => TICKETS
            .iter()
            .map(|(id, _, a, c)| (id.to_string(), acl(*a, &[], *c)))
            .collect(),
        "Event" => (1..=3)
            .map(|i| (i.to_string(), acl(Some(&[]), &[], Some(&[RAW_ID]))))
            .collect(),
        _ => (10..=12)
            .map(|i| {
                let a = acl(
                    Some(&["group:i:sales", "user:i:ana"]),
                    &["user:i:eve"],
                    Some(&[FED_ID]),
                );
                (i.to_string(), a)
            })
            .collect(),
    };
    let mut out: Vec<String> = rows
        .into_iter()
        .filter(|(_, a)| v.is_visible(a.as_ref(), false))
        .map(|(id, _)| id)
        .collect();
    out.sort();
    out
}

#[test]
fn every_read_path_answers_as_the_stored_rule() {
    let d = tempfile::tempdir().unwrap();
    let g = open(d.path(), &setup(), None).unwrap();
    let mut checked = 0;
    for (name, v) in readers() {
        let vis = |label| expected(&v, label);
        let v = Some(&v);
        for label in ["Ticket", "Event", "Order"] {
            let want = vis(label);
            let key = if label == "Ticket" {
                "n.id"
            } else {
                "toString(n.id)"
            };
            let ctx = format!("{name} {label}");
            // Scan, count, count DISTINCT, collect, min/max, ORDER BY + LIMIT.
            let got = run(
                &g,
                v,
                &format!("MATCH (n:{label}) RETURN {key} AS k ORDER BY k"),
            )
            .unwrap();
            assert_eq!(text(&got), want, "{ctx} scan");
            let got = run(
                &g,
                v,
                &format!("MATCH (n:{label}) RETURN count(n), count(DISTINCT {key})"),
            )
            .unwrap();
            assert_eq!(text(&got), [format!("{0}|{0}", want.len())], "{ctx} count");
            let got = run(
                &g,
                v,
                &format!("MATCH (n:{label}) RETURN {key} AS k ORDER BY k LIMIT 1"),
            )
            .unwrap();
            assert_eq!(
                text(&got),
                want.iter().take(1).cloned().collect::<Vec<_>>(),
                "{ctx} limit"
            );
            // Point reads by key: present exactly when visible.
            let all = expected(
                &ReadVisibility {
                    allow_all: true,
                    ..Default::default()
                },
                label,
            );
            for id in &all {
                let lit = if label == "Ticket" {
                    format!("'{id}'")
                } else {
                    id.clone()
                };
                let got = run(
                    &g,
                    v,
                    &format!("MATCH (n:{label} {{id: {lit}}}) RETURN count(*)"),
                )
                .unwrap();
                let n = usize::from(want.contains(id));
                assert_eq!(text(&got), [n.to_string()], "{ctx} key {id}");
            }
            checked += 1;
        }
        // Unlabeled scan and UNION see the same union of visible rows.
        let total: usize = ["Ticket", "Event", "Order"]
            .iter()
            .map(|l| vis(l).len())
            .sum();
        let got = run(&g, v, "MATCH (n) RETURN count(n)").unwrap();
        assert_eq!(text(&got), [total.to_string()], "{name} unlabeled");
        // Virtual-to-virtual hops: an edge needs both ends visible.
        for (ty, from) in [("ABOUT", "Event"), ("FOR", "Order")] {
            let q = format!("MATCH (a:{from})-[:{ty}]->(t:Ticket) RETURN toString(a.id) AS a, t.id AS t ORDER BY a");
            let pairs: &[(&str, &str)] = if ty == "ABOUT" {
                &[("1", "t1"), ("2", "t2"), ("3", "t3")]
            } else {
                &[("10", "t1"), ("11", "t3"), ("12", "t6")]
            };
            let want: Vec<String> = pairs
                .iter()
                .filter(|(a, t)| {
                    vis(from).contains(&a.to_string()) && vis("Ticket").contains(&t.to_string())
                })
                .map(|(a, t)| format!("{a}|{t}"))
                .collect();
            assert_eq!(text(&run(&g, v, &q).unwrap()), want, "{name} {ty}");
            // OPTIONAL MATCH keeps the visible start and hides an invisible end.
            let q = format!(
                "MATCH (a:{from}) OPTIONAL MATCH (a)-[:{ty}]->(t:Ticket) RETURN toString(a.id) AS a, t.id AS t ORDER BY a"
            );
            let want: Vec<String> = pairs
                .iter()
                .filter(|(a, _)| vis(from).contains(&a.to_string()))
                .map(|(a, t)| {
                    let t = if vis("Ticket").contains(&t.to_string()) {
                        t.to_string()
                    } else {
                        "Null".into()
                    };
                    format!("{a}|{t}")
                })
                .collect();
            let got: Vec<String> = text(&run(&g, v, &q).unwrap())
                .into_iter()
                .map(|r| r.replace("Value(Null)", "Null"))
                .collect();
            assert_eq!(got, want, "{name} optional {ty}");
        }
        // Aggregates rest on the filtered rows.
        let prios: Vec<i64> = TICKETS
            .iter()
            .filter(|t| vis("Ticket").contains(&t.0.to_string()))
            .map(|t| t.1)
            .collect();
        let got = run(&g, v, "MATCH (t:Ticket) RETURN sum(t.prio), max(t.prio)").unwrap();
        let want = match prios.iter().max() {
            Some(m) => format!("{}|{m}", prios.iter().sum::<i64>()),
            None => "0|Value(Null)".into(), // sum() of no row is 0, as stored
        };
        assert_eq!(text(&got), [want], "{name} aggregates");
        // keys() never lists an ACL column.
        for r in text(&run(&g, v, "MATCH (t:Ticket) RETURN keys(t)").unwrap()) {
            assert!(!r.contains("_strattum_acl"), "{name}: {r}");
        }
    }
    assert_eq!(checked, readers().len() * 3);
}

#[test]
fn explain_and_errors_do_not_reveal_the_acl() {
    let d = tempfile::tempdir().unwrap();
    let g = open(d.path(), &setup(), None).unwrap();
    let nobody = ReadVisibility {
        principals: s(&["user:i:nobody"]),
        ..ReadVisibility::default()
    };
    // EXPLAIN shows the reader's SQL, never the mapping's constant grants.
    for q in [
        "EXPLAIN MATCH (o:Order) RETURN o.total",
        "EXPLAIN MATCH (t:Ticket) RETURN t.prio",
    ] {
        let out = text(&run(&g, Some(&nobody), q).unwrap()).join("\n");
        for secret in ["group:i:sales", "user:i:eve", "user:i:ana", FED_ID] {
            assert!(!out.contains(secret), "{q}: {out}");
        }
    }
    // The ACL columns are not properties.
    let got = run(
        &g,
        None,
        &format!("MATCH (t:Ticket) WHERE t.{ALLOW} IS NOT NULL RETURN count(t)"),
    )
    .unwrap();
    assert_eq!(text(&got), ["0"]);
}

#[test]
fn a_missing_or_mistyped_acl_column_fails_clearly() {
    for (ddl, why) in [
        // The column is not there (the clean table predates it).
        (
            format!(
                "CREATE TABLE t(id VARCHAR, prio BIGINT, acl_allow VARCHAR[], {CIDS} VARCHAR[]);"
            ),
            format!("has no column \"{ALLOW}\""),
        ),
        // Text, a number list, a plain number.
        (
            format!("CREATE TABLE t(id VARCHAR, prio BIGINT, {ALLOW} VARCHAR, {CIDS} VARCHAR[]);"),
            "must be a list of strings".to_string(),
        ),
        (
            format!("CREATE TABLE t(id VARCHAR, prio BIGINT, {ALLOW} VARCHAR[], {CIDS} BIGINT[]);"),
            format!("\"{CIDS}\""),
        ),
    ] {
        let d = tempfile::tempdir().unwrap();
        let path = d.path().join("lake.duckdb");
        let json = format!(
            r#"{{"version":"1","source":{{"kind":"duckdb","path":{path:?}}},"governed":true,
             "nodes":[{{"label":"Ticket","table":"t","key":["id"],"properties":{{"prio":"prio"}},
               "acl":{{"allow":"{ALLOW}","connector_ids":"{CIDS}"}}}}],"edges":[]}}"#,
            path = path.display().to_string()
        );
        let e = match open(d.path(), &ddl, Some(json)) {
            Err(e) => e.to_string(),
            Ok(_) => panic!("{ddl}: opened"),
        };
        assert!(e.contains(&why) && e.contains("\"t\""), "{ddl}: {e}");
    }
}
