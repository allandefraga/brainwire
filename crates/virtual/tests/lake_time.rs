#![cfg(feature = "duckdb-engine")]
//! Virtual graphs over a DuckLake's earlier snapshots, on real lakes in temporary directories.
//! Needs `BRAINWIRE_TEST_DUCKLAKE_EXTENSION_DIR` (`ducklake`, `sqlite_scanner`), as `duck.rs`.
use brainwire_core::acl::ReadVisibility;
use brainwire_core::value::Value;
use brainwire_cypher::{ExecutionLimits, ExternalQueryBudget, Out, QueryMemoryPool};
use brainwire_virtual::duck::{DuckOptions, DuckSource};
use brainwire_virtual::graph::{VirtualGraph, VirtualTxn};
use brainwire_virtual::mapping::{SnapshotSpec, VirtualMapping};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::{Duration, Instant};

struct Lake {
    dir: tempfile::TempDir,
    ext: String,
}

fn lake() -> Option<Lake> {
    let Ok(ext) = std::env::var("BRAINWIRE_TEST_DUCKLAKE_EXTENSION_DIR") else {
        // CI must never turn a missing extension directory into a silent pass.
        assert!(
            std::env::var_os("CI").is_none(),
            "BRAINWIRE_TEST_DUCKLAKE_EXTENSION_DIR must be set in CI"
        );
        eprintln!("skipped: BRAINWIRE_TEST_DUCKLAKE_EXTENSION_DIR is not set");
        return None;
    };
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("data")).unwrap();
    Some(Lake { dir, ext })
}

impl Lake {
    fn path(&self, name: &str) -> String {
        self.dir.path().join(name).display().to_string()
    }

    /// Runs `sql` in the lake (each statement outside a transaction is one snapshot) and returns
    /// the latest version and its time in microseconds.
    fn exec(&self, sql: &str) -> (u64, i64) {
        let c = duckdb::Connection::open_in_memory().unwrap();
        c.execute_batch(&format!(
            "SET extension_directory='{}'; LOAD ducklake; LOAD sqlite;
             ATTACH 'ducklake:sqlite:{}' AS lk (DATA_PATH '{}'); USE lk; {sql}",
            self.ext,
            self.path("meta.sqlite"),
            self.path("data")
        ))
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
        c.query_row(
            "SELECT snapshot_id, epoch_us(snapshot_time) FROM lk.snapshots()
             ORDER BY snapshot_id DESC LIMIT 1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap()
    }

    fn options(&self) -> DuckOptions {
        DuckOptions {
            memory_limit_mib: 512,
            threads: 2,
            extension_dir: Some(self.ext.clone().into()),
            spill: None,
        }
    }

    /// `rest` is the mapping after its source; `snapshot` is JSON.
    fn try_open(
        &self,
        snapshot: &str,
        rest: &str,
        cache: Option<&Path>,
    ) -> Result<VirtualGraph, String> {
        let json = format!(
            r#"{{"version":"1","cache":{},"source":{{"kind":"ducklake","catalog":"sqlite:{}",
                "data_path":"{}","snapshot":{snapshot}}},{rest}}}"#,
            cache.is_some(),
            self.path("meta.sqlite"),
            self.path("data")
        );
        let m = VirtualMapping::from_json(&json).map_err(|e| e.to_string())?;
        VirtualGraph::open_with_cache("lk", m, &self.options(), cache).map_err(|e| e.to_string())
    }

    fn open(&self, snapshot: &str, rest: &str) -> VirtualGraph {
        self.try_open(snapshot, rest, None).unwrap()
    }
}

fn budget() -> ExternalQueryBudget {
    ExternalQueryBudget::begin(
        &ExecutionLimits::default(),
        &Arc::new(QueryMemoryPool::new(1 << 30)),
        Arc::new(AtomicBool::new(false)),
    )
    .unwrap()
}

/// Rows as text: strings bare, a node as its entity id.
fn try_run(txn: &mut VirtualTxn, q: &str) -> Result<Vec<String>, String> {
    let out = txn
        .run(q, &BTreeMap::new(), &mut budget())
        .map_err(|e| format!("{} {e}", e.code()))?;
    let cell = |o: &Out| match o {
        Out::Value(Value::Str(s)) => s.clone(),
        Out::Value(Value::Int(i)) => i.to_string(),
        Out::Value(Value::Null) => "null".into(),
        Out::Value(Value::List(l)) => l
            .iter()
            .map(|v| match v {
                Value::Str(s) => s.as_str(),
                _ => "?",
            })
            .collect::<Vec<_>>()
            .join(","),
        Out::Node(n) => n.element_id.clone().unwrap(),
        o => format!("{o:?}"),
    };
    let mut rows: Vec<String> = out
        .rows
        .iter()
        .map(|r| r.iter().map(cell).collect::<Vec<_>>().join("|"))
        .collect();
    rows.sort();
    Ok(rows)
}

fn at(g: &VirtualGraph, who: Option<&ReadVisibility>, s: SnapshotSpec, q: &str) -> Vec<String> {
    try_run(&mut g.begin_at(who, s).unwrap(), q).unwrap_or_else(|e| panic!("{q}: {e}"))
}

fn refused(g: &VirtualGraph, who: Option<&ReadVisibility>, s: SnapshotSpec, q: &str) -> String {
    match g.begin_at(who, s) {
        Err(e) => format!("{} {e}", e.code()),
        Ok(mut t) => try_run(&mut t, q).unwrap_err(),
    }
}

fn reader(who: &str) -> ReadVisibility {
    ReadVisibility {
        principals: vec![who.into()],
        ..Default::default()
    }
}

fn wait_cached(g: &VirtualGraph) {
    let start = Instant::now();
    while !try_run(&mut g.begin(None).unwrap(), "EXPLAIN MATCH (n) RETURN n").unwrap()[0]
        .ends_with("Value(Bool(true))")
    {
        assert!(start.elapsed() < Duration::from_secs(60), "never cached");
        std::thread::sleep(Duration::from_millis(20));
    }
}

const PEOPLE: &str = r#""nodes":[{"label":"Person","table":"people","key":["id"],
  "properties":{"name":"name"}}]"#;
const NAMES: &str = "MATCH (p:Person) RETURN p.name";
use SnapshotSpec::{Latest, Time, Version};

#[test]
fn a_graph_is_read_at_a_version_or_a_date() {
    let Some(lake) = lake() else { return };
    let (created, _) = lake.exec("CREATE TABLE people(id INT, name VARCHAR, note VARCHAR);");
    let (v1, t1) = lake.exec("INSERT INTO people VALUES (1,'ana',''),(2,'bo','')");
    let (v2, t2) = lake.exec("UPDATE people SET name='bob' WHERE id=2");
    let (v3, t3) = lake.exec("DELETE FROM people WHERE id=1");
    let g = lake.open("\"latest\"", PEOPLE);
    let expect = [
        (created, t1 - 1, vec![]),
        (v1, t1, vec!["ana", "bo"]),
        (v2, t2, vec!["ana", "bob"]),
        (v3, t3, vec!["bob"]),
    ];
    for (v, t, names) in &expect {
        // Chosen for a transaction, twice, and fixed in the definition; the date is inclusive to
        // the microsecond.
        for spec in [Version(*v), Version(*v), Time(*t)] {
            assert_eq!(&at(&g, None, spec, NAMES), names, "{spec:?}");
        }
        assert_eq!(
            &at(&lake.open(&v.to_string(), PEOPLE), None, Latest, NAMES),
            names
        );
    }
    // One microsecond before a commit is the snapshot before it.
    assert_eq!(at(&g, None, Time(t2 - 1), NAMES), ["ana", "bo"]);
    assert_eq!(at(&g, None, Latest, NAMES), ["bob"]);
    // The same instant in UTC, without a zone (UTC) and in two zones.
    let iso = brainwire_virtual::instant::from_micros(t1.into()).unwrap();
    let naive = iso.strip_suffix("+00:00").unwrap();
    let shifted = |hours: i64, zone: &str| {
        let us = i128::from(t1 + hours * 3_600_000_000);
        brainwire_virtual::instant::from_micros(us)
            .unwrap()
            .replace("+00:00", zone)
    };
    for text in [
        iso.clone(),
        naive.into(),
        shifted(-3, "-03:00"),
        shifted(5, "+05:00"),
    ] {
        assert_eq!(SnapshotSpec::from_text(&text), Ok(Time(t1)), "{text}");
        let fixed = lake.open(&format!("\"{text}\""), PEOPLE);
        assert_eq!(at(&fixed, None, Latest, NAMES), ["ana", "bo"], "{text}");
    }
    assert_eq!(
        SnapshotSpec::from_text("1970-01-02"),
        Ok(Time(86_400_000_000))
    );
    // A stored definition reads back as the same instant.
    let json = serde_json::to_string(&Time(t1)).unwrap();
    assert_eq!(
        serde_json::from_str::<SnapshotSpec>(&json).unwrap(),
        Time(t1)
    );
}

#[test]
fn a_snapshot_that_cannot_be_read_is_explained() {
    let Some(lake) = lake() else { return };
    let (_, t0) = lake.exec("CREATE TABLE people(id INT, name VARCHAR);");
    let (v1, _) = lake.exec("INSERT INTO people VALUES (1,'ana')");
    let (v2, t2) = lake.exec("INSERT INTO people VALUES (2,'bo')");
    let (v3, t3) = lake.exec("INSERT INTO people VALUES (3,'cy')");
    let g = lake.open("\"latest\"", PEOPLE);
    let fixed = lake.open(&v2.to_string(), PEOPLE);
    let why = |s| refused(&g, None, s, NAMES);
    assert!(why(Version(99)).contains(&format!("snapshot 99 does not exist: the latest is {v3}")));
    assert!(why(Time(t0 - 3_600_000_000)).contains("no snapshot at or before"));
    assert!(why(Time(i64::MAX / 4)).contains("future"));
    assert!(lake
        .try_open("99", PEOPLE, None)
        .err()
        .unwrap()
        .contains("the latest is"));
    assert!(lake
        .try_open("\"yesterday\"", PEOPLE, None)
        .err()
        .unwrap()
        .contains("a version number"));
    // A graph its definition fixes stays there.
    assert!(refused(&fixed, None, Version(v1), NAMES).contains("fixed at one snapshot"));

    lake.exec(&format!(
        "CALL ducklake_expire_snapshots('lk', versions => [0, {v2}])"
    ));
    assert!(why(Version(v2)).contains("was expired"));
    assert!(why(Version(0)).contains("the oldest it keeps is 1"));
    // v1 is the last one kept at that instant, but v2 was in force: refused, never v1's rows.
    let e = why(Time(t2));
    assert!(e.contains("cannot tell which one was in force"), "{e}");
    assert_eq!(at(&g, None, Time(t3), NAMES), ["ana", "bo", "cy"]);
    assert_eq!(at(&g, None, Version(v1), NAMES), ["ana"]);
    let e = refused(&fixed, None, Latest, NAMES);
    assert!(e.contains("was expired"), "{e}");
    // A restricted reader learns no version number.
    let e = refused(&g, Some(&reader("u")), Time(t2), NAMES);
    assert!(
        e.contains("choose another date") && !e.contains(&v3.to_string()),
        "{e}"
    );

    let plain = lake.path("plain.duckdb");
    duckdb::Connection::open(&plain)
        .unwrap()
        .execute_batch("CREATE TABLE people(id INT, name VARCHAR)")
        .unwrap();
    let json =
        format!(r#"{{"version":"1","source":{{"kind":"duckdb","path":"{plain}"}},{PEOPLE}}}"#);
    let m = VirtualMapping::from_json(&json).unwrap();
    let plain = VirtualGraph::open("p", m, &lake.options()).unwrap();
    assert!(refused(&plain, None, Version(1), NAMES).contains("keeps no snapshots"));
}

#[test]
fn a_changed_schema_reads_as_it_was() {
    let Some(lake) = lake() else { return };
    lake.exec("CREATE TABLE people(id INT, name VARCHAR);");
    let (v1, _) = lake.exec("INSERT INTO people VALUES (1,'ana')");
    lake.exec("ALTER TABLE people ADD COLUMN age INT");
    let (v2, _) = lake.exec("UPDATE people SET age=30");
    lake.exec("ALTER TABLE people RENAME COLUMN name TO full_name");
    lake.exec("CREATE TABLE teams(id INT, title VARCHAR)");
    let (v3, _) = lake.exec("INSERT INTO teams VALUES (7,'core')");
    let rest = r#""nodes":[
      {"label":"Person","table":"people","key":["id"],
       "properties":{"name":"full_name","age":"age"}},
      {"label":"Team","table":"teams","key":["id"],"properties":{"title":"title"}}]"#;
    let g = lake.open("\"latest\"", rest);
    let age = "MATCH (p:Person) RETURN p.age";
    assert_eq!(at(&g, None, Version(v3), age), ["30"]);
    assert_eq!(at(&g, None, Version(v2), age), ["30"]);
    // What did not exist yet says so; the rest of the graph answers.
    let e = refused(&g, None, Version(v1), age);
    assert!(e.contains("\"Person\" lacked a column"), "{e}");
    let e = refused(&g, None, Version(v2), "MATCH (t:Team) RETURN t.title");
    assert!(e.contains("Team") || e.contains("Person"), "{e}");
    assert_eq!(
        at(&g, None, Version(v1), "MATCH (p:Person) RETURN count(p)"),
        ["1"]
    );
    // The transaction goes on after the refusal.
    let mut t = g.begin_at(None, Version(v2)).unwrap();
    assert!(try_run(&mut t, "MATCH (t:Team) RETURN t").is_err());
    assert_eq!(try_run(&mut t, age).unwrap(), ["30"]);
    // Fixed by definition, the old names are the ones to map, and a later table is refused.
    let old = lake.open(&v1.to_string(), PEOPLE);
    assert_eq!(at(&old, None, Latest, NAMES), ["ana"]);
    let e = lake.try_open(&v1.to_string(), rest, None).err().unwrap();
    assert!(e.contains("does not exist at version"), "{e}");
}

const GOVERNED: &str = r#""governed":true,"nodes":[
  {"label":"Doc","table":"docs","key":["org","day"],"properties":{"name":"name"},
   "acl":{"allow":"allow","source_table":{"const":"docs"}}},
  {"label":"Tag","table":"tags","key":["id"],"acl":{"allow":{"const":["u"]}}}],
 "edges":[{"type":"HAS","table":"has","key":["id"],
   "source":{"label":"Doc","columns":["org","day"]},"target":{"label":"Tag","columns":["tag"]}}]"#;

/// Two columns make the key, one a date (read as text). Named by what `u` may read then|now.
fn governed(lake: &Lake) -> (u64, i64) {
    lake.exec(
        "CREATE TABLE docs(org INT, day DATE, name VARCHAR, allow VARCHAR[]);
         CREATE TABLE tags(id INT); CREATE TABLE has(id INT, org INT, day DATE, tag INT);
         INSERT INTO tags VALUES (1);
         INSERT INTO docs SELECT 1, DATE '2026-01-01' + i::INT, n, [a] FROM (VALUES
           (0,'yes-yes','u'),(1,'yes-no','u'),(2,'no-yes','x'),(3,'no-no','x'),
           (4,'yes-gone','u')) t(i,n,a);",
    );
    let then = lake.exec("INSERT INTO has SELECT row_number() OVER (), org, day, 1 FROM docs");
    lake.exec(
        "UPDATE docs SET allow=['x'] WHERE name='yes-no';
         UPDATE docs SET allow=['u'] WHERE name='no-yes';
         DELETE FROM docs WHERE name='yes-gone';",
    );
    then
}

#[test]
fn a_restricted_reader_needs_access_then_and_now() {
    let Some(lake) = lake() else { return };
    let (v, t) = governed(&lake);
    let g = lake.open("\"latest\"", GOVERNED);
    let fixed = lake.open(&v.to_string(), GOVERNED);
    let root = tempfile::tempdir().unwrap();
    let cached = lake
        .try_open(&v.to_string(), GOVERNED, Some(root.path()))
        .unwrap();
    wait_cached(&cached);
    let u = reader("u");
    let names = "MATCH (d:Doc) RETURN d.name";
    assert_eq!(at(&g, Some(&u), Latest, names), ["no-yes", "yes-yes"]);
    for (g, spec) in [(&g, Time(t)), (&fixed, Latest), (&cached, Latest)] {
        assert_eq!(at(g, None, spec, names).len(), 5);
        let as_u = |q: &str| at(g, Some(&u), spec, q);
        for (q, want) in [
            (names, "yes-yes"),
            ("MATCH (d:Doc) RETURN count(d)", "1"),
            (
                "MATCH (d:Doc) WHERE d.org = 1 RETURN d",
                "v:Doc:[1,\"2026-01-01\"]",
            ),
            ("MATCH (d:Doc)-[:HAS]->(t:Tag) RETURN d.name", "yes-yes"),
            ("MATCH ()-[r:HAS]->() RETURN count(r)", "1"),
            (
                "MATCH (t:Tag) OPTIONAL MATCH (d:Doc)-[:HAS]->(t) RETURN count(d)",
                "1",
            ),
            // An expression that could fail runs under the guard on both rules.
            (
                "MATCH (d:Doc) WITH d WHERE toInteger(d.org) + 1 = 2 RETURN d.name",
                "yes-yes",
            ),
        ] {
            assert_eq!(as_u(q), [want], "{q}");
        }
        assert_eq!(at(g, Some(&reader("z")), spec, names), Vec::<String>::new());
    }
    let e = refused(&g, Some(&u), Version(v), names);
    assert!(e.contains("by date"), "{e}");
    // EXPLAIN tells a restricted reader neither version.
    let plan = &at(
        &fixed,
        Some(&u),
        Latest,
        "EXPLAIN MATCH (d:Doc) RETURN d.name",
    )[0];
    assert!(!plan.contains("VERSION"), "{plan}");
}

#[test]
fn the_cache_serves_its_own_snapshot_only() {
    let Some(lake) = lake() else { return };
    lake.exec("CREATE TABLE people(id INT, name VARCHAR);");
    let (v1, _) = lake.exec("INSERT INTO people VALUES (1,'ana')");
    lake.exec("UPDATE people SET name='eva'");
    let root = tempfile::tempdir().unwrap();
    let g = lake
        .try_open("\"latest\"", PEOPLE, Some(root.path()))
        .unwrap();
    wait_cached(&g);
    for _ in 0..3 {
        assert_eq!(at(&g, None, Version(v1), NAMES), ["ana"]);
        assert_eq!(at(&g, None, Latest, NAMES), ["eva"]);
    }
    // Looking back did not replace the cache.
    std::thread::sleep(Duration::from_millis(200));
    let plan = |s| at(&g, None, s, "EXPLAIN MATCH (p:Person) RETURN p.name").remove(0);
    assert!(plan(Latest).contains("bwcache_"), "{}", plan(Latest));
    assert!(!plan(Version(v1)).contains("bwcache_"));
}

#[test]
fn a_source_opens_at_a_date() {
    let Some(lake) = lake() else { return };
    let (v, t) = lake.exec("CREATE TABLE people(id INT, name VARCHAR);");
    lake.exec("INSERT INTO people VALUES (1,'ana')");
    let g = lake.open("\"latest\"", PEOPLE);
    let mut spec = g.mapping().source.clone();
    if let brainwire_virtual::mapping::SourceSpec::DuckLake { snapshot, .. } = &mut spec {
        *snapshot = Time(t);
    }
    let txn = DuckSource::open(&spec, &lake.options())
        .unwrap()
        .begin(None)
        .unwrap();
    assert_eq!(txn.snapshot(), Some(v));
}
