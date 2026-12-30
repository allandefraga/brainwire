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
         INSERT INTO tags VALUES (1), (2);
         INSERT INTO docs SELECT 1, DATE '2026-01-01' + i::INT, n, [a] FROM (VALUES
           (0,'yes-yes','u'),(1,'yes-no','u'),(2,'no-yes','x'),(3,'no-no','x'),
           (4,'yes-gone','u')) t(i,n,a);",
    );
    let then = lake.exec("INSERT INTO has SELECT row_number() OVER (), org, day, 1 FROM docs");
    lake.exec(
        "UPDATE docs SET allow=['x'] WHERE name='yes-no';
         UPDATE docs SET allow=['u'] WHERE name='no-yes';
         DELETE FROM docs WHERE name='yes-gone'; DELETE FROM tags WHERE id=2;",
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
            // A constant grant is one answer for the whole table, then and now.
            ("MATCH (t:Tag) RETURN count(t)", "2"),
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

const SHOP: &str = r#""nodes":[
  {"label":"Person","table":"people","key":["id"],"properties":{"name":"name","city":"city"}},
  {"label":"Item","table":"items","key":["sku","day"],"properties":{"title":"title"}}],
 "edges":[{"type":"BOUGHT","table":"sales","key":["id"],
   "source":{"label":"Person","columns":["person"]},
   "target":{"label":"Item","columns":["sku","day"]},"properties":{"qty":"qty"}}]"#;

/// `CALL db.changes` between two versions, one `change|kind|type|key|properties` per row.
fn changes(g: &VirtualGraph, from: u64, to: u64) -> Vec<String> {
    let q = format!(
        "CALL db.changes({from}, {to}) YIELD change, kind, type, key, properties
         RETURN change, kind, type, key, properties"
    );
    at(g, None, Latest, &q)
}

#[test]
fn what_changed_between_two_versions() {
    let Some(lake) = lake() else { return };
    lake.exec(
        "CREATE TABLE people(id INT, name VARCHAR, city VARCHAR);
         CREATE TABLE items(sku VARCHAR, day DATE, title VARCHAR);
         CREATE TABLE sales(id INT, person INT, sku VARCHAR, day DATE, qty INT);",
    );
    lake.exec("INSERT INTO people VALUES (1,'ana','rio'),(2,'bo','rio'),(3,'cy',NULL)");
    lake.exec("INSERT INTO items VALUES ('a','2026-01-01','A'),('b','2026-01-02','B')");
    let (v1, t1) = lake.exec(
        "INSERT INTO sales VALUES (10,1,'a','2026-01-01',1),(11,2,'b','2026-01-02',1),
         (12,3,'a','2026-01-01',1),(13,9,'a','2026-01-01',1)",
    );
    lake.exec("INSERT INTO people VALUES (4,'di','ube')");
    lake.exec("UPDATE people SET name='bob', city=NULL WHERE id=2");
    lake.exec("UPDATE people SET name='ana' WHERE id=1");
    let (v2, _) = lake.exec("DELETE FROM people WHERE id=3");
    lake.exec("UPDATE sales SET qty=2 WHERE id=10");
    lake.exec("UPDATE sales SET sku='b', day='2026-01-02' WHERE id=10");
    let (v3, t3) = lake.exec("INSERT INTO people VALUES (9,'zed','sp')");
    let g = lake.open("\"latest\"", SHOP);
    let first = [
        "added|node|Person|4|",
        "changed|node|Person|2|city,name",
        // Its person is gone: the row is still there, the relationship is not.
        "removed|node|Person|3|",
        "removed|relationship|BOUGHT|12|",
    ];
    assert_eq!(changes(&g, v1, v2), first);
    let second = [
        "added|node|Person|9|",
        "added|relationship|BOUGHT|13|",
        "changed|relationship|BOUGHT|10|endNode,qty",
    ];
    assert_eq!(changes(&g, v2, v3), second);
    assert_eq!(changes(&g, v2, v2), Vec::<String>::new());
    // A change undone in between is none; inserted and deleted in between neither.
    let (v4, _) =
        lake.exec("UPDATE people SET name='x' WHERE id=1; INSERT INTO people VALUES (50,'t','t')");
    let (v5, _) =
        lake.exec("UPDATE people SET name='ana' WHERE id=1; DELETE FROM people WHERE id=50");
    assert_eq!(changes(&g, v3, v5), Vec::<String>::new());
    assert_eq!(changes(&g, v3, v4).len(), 2);

    // Dates, the default end, the clauses after it, the total under a limit.
    let run = |q: &str| at(&g, None, Latest, q);
    let day = |us: i64| brainwire_virtual::instant::from_micros(us.into()).unwrap();
    let q = format!(
        "CALL db.changes('{}', '{}') YIELD key RETURN count(*)",
        day(t1),
        day(t3)
    );
    assert_eq!(run(&q), ["7"]);
    let q = format!(
        "CALL db.changes({v1}) YIELD change AS c, type, total WHERE type = 'Person'
         RETURN c, count(*) AS n, max(total) ORDER BY c"
    );
    assert_eq!(run(&q), ["added|2|7", "changed|1|7", "removed|1|7"]);
    let q = format!("CALL db.changes({v1}, null, 2)");
    assert_eq!(
        run(&q),
        [
            "changed|node|Person|2|city,name|7",
            "removed|node|Person|3||7"
        ]
    );
    assert_eq!(
        run(&format!("CALL db.changes({v1}, null, 0) YIELD key")),
        Vec::<String>::new()
    );
    // The procedure belongs to the snapshot the transaction reads.
    let seen = at(
        &g,
        None,
        Version(v2),
        &format!("CALL db.changes({v1}) YIELD key"),
    );
    assert_eq!(seen.len(), 4);
    let no = |s, q: String| refused(&g, None, s, &q);
    assert!(no(Version(v2), format!("CALL db.changes({v1}, {v3})")).contains("cannot look past"));
    assert!(no(Latest, format!("CALL db.changes({v2}, {v1})")).contains("from is after to"));
    assert!(no(Latest, "CALL db.changes(99)".into()).contains("does not exist"));
    assert!(no(Latest, "CALL db.changes()".into()).contains("from is a snapshot"));
    assert!(no(Latest, "CALL db.changes(1, 2, -1)".into()).contains("between 0 and"));
    assert!(no(Latest, "CALL db.changes(1) YIELD who RETURN who".into()).contains("yields"));
    assert!(no(
        Latest,
        "CALL db.changes(1) YIELD key MATCH (n) RETURN n".into()
    )
    .contains("only YIELD"));
    // The transaction answers after a refusal.
    let mut t = g.begin(None).unwrap();
    assert!(try_run(&mut t, "CALL db.changes(99)").is_err());
    assert_eq!(
        try_run(&mut t, "MATCH (p:Person) RETURN count(p)").unwrap(),
        ["4"]
    );

    drop(t); // a SQLite catalog commits only while nobody reads it
             // Snapshots expired in between: compared whole, the same answer.
    lake.exec(&format!(
        "CALL ducklake_expire_snapshots('lk', versions => [{}])",
        v1 + 1
    ));
    assert_eq!(changes(&g, v1, v2), first);
    lake.exec("CALL ducklake_merge_adjacent_files('lk')");
    assert_eq!(changes(&g, v1, v2), first);
    assert_eq!(changes(&g, v2, v3), second);
}

#[test]
fn what_changed_across_a_schema_change() {
    let Some(lake) = lake() else { return };
    lake.exec(
        "CREATE TABLE people(pid INT, name VARCHAR);
         CREATE TABLE sales(id INT, person INT, sku VARCHAR, day DATE, qty INT);",
    );
    lake.exec("INSERT INTO sales VALUES (1,1,'a','2026-01-01',1)");
    let (v1, _) = lake.exec("INSERT INTO people VALUES (1,'ana'),(2,'bo')");
    lake.exec("ALTER TABLE people RENAME COLUMN pid TO id");
    let (v2, _) = lake.exec("UPDATE people SET name='bob' WHERE id=2");
    lake.exec("ALTER TABLE people ADD COLUMN city VARCHAR DEFAULT 'rio'");
    lake.exec("CREATE TABLE items(sku VARCHAR, day DATE, title VARCHAR)");
    let (v3, _) = lake.exec("INSERT INTO items VALUES ('a','2026-01-01','A')");
    let g = lake.open("\"latest\"", SHOP);
    // A renamed column is the same one.
    assert_eq!(changes(&g, v1, v2), ["changed|node|Person|2|name"]);
    // A column added with a default changes every row; a table created later adds its rows and
    // the relationships that needed them.
    let later = [
        "added|node|Item|[\"a\",\"2026-01-01\"]|",
        "added|relationship|BOUGHT|1|",
        "changed|node|Person|1|city",
        "changed|node|Person|2|city",
    ];
    assert_eq!(changes(&g, v2, v3), later);
    // A table that had another name is refused, not reported as all new.
    lake.exec("ALTER TABLE people RENAME TO folks");
    let renamed = SHOP.replace("\"people\"", "\"folks\"");
    let g = lake.open("\"latest\"", &renamed);
    let e = refused(&g, None, Latest, &format!("CALL db.changes({v3})"));
    assert!(e.contains("another name"), "{e}");
    // Dropped and created again under its name: other rows.
    lake.exec("DROP TABLE items; CREATE TABLE items(sku VARCHAR, day DATE, title VARCHAR)");
    let (v4, _) = lake.exec("INSERT INTO items VALUES ('a','2026-01-01','B')");
    let only = r#""nodes":[{"label":"Item","table":"items","key":["sku","day"],
      "properties":{"title":"title"}}]"#;
    let g = lake.open("\"latest\"", only);
    let one = ["changed|node|Item|[\"a\",\"2026-01-01\"]|title"];
    assert_eq!(changes(&g, v3, v4), one);
}

#[test]
fn a_restricted_reader_sees_only_changes_of_what_they_read() {
    let Some(lake) = lake() else { return };
    let (_, t) = governed(&lake);
    lake.exec(
        "UPDATE docs SET name = name || '!';
         INSERT INTO docs VALUES (2,'2026-02-01','new-yes',['u']),(2,'2026-02-02','new-no',['x']);
         INSERT INTO has VALUES (90,2,'2026-02-01',1),(91,2,'2026-02-02',1);",
    );
    let g = lake.open("\"latest\"", GOVERNED);
    let day = brainwire_virtual::instant::from_micros(t.into()).unwrap();
    let q = format!("CALL db.changes('{day}') YIELD change, type, key, properties, total");
    // docs then|now: yes-yes changed; yes-no and yes-gone are hidden now; no-yes and the new one
    // are new to this reader. Their relationships follow.
    assert_eq!(
        at(&g, Some(&reader("u")), Latest, &q),
        [
            "added|Doc|[1,\"2026-01-03\"]||6",
            "added|Doc|[2,\"2026-02-01\"]||6",
            "added|HAS|3||6",
            "added|HAS|90||6",
            "changed|Doc|[1,\"2026-01-01\"]|name|6",
            "removed|Tag|2||6",
        ]
    );
    assert_eq!(at(&g, Some(&reader("z")), Latest, &q), Vec::<String>::new());
    let all = at(&g, None, Latest, &q);
    assert_eq!(all.len(), 4 + 1 + 2 + 2 + 1 + 1, "{all:#?}");
    let e = refused(&g, Some(&reader("u")), Latest, "CALL db.changes(3)");
    assert!(e.contains("by date"), "{e}");

    // The answer is the difference of the two graphs the reader can read, for both.
    let u = reader("u");
    for who in [None, Some(&u)] {
        let q = "MATCH (d:Doc) RETURN d.entity_id, d.name";
        let (a, b) = (at(&g, who, Time(t), q), at(&g, who, Latest, q));
        let differ = a.iter().filter(|r| !b.contains(r)).count()
            + b.iter().filter(|r| !a.contains(r)).count();
        let q = format!(
            "CALL db.changes('{day}') YIELD change, type WHERE type = 'Doc'
             RETURN sum(CASE change WHEN 'changed' THEN 2 ELSE 1 END)"
        );
        assert_eq!(at(&g, who, Latest, &q), [differ.to_string()]);
    }
}

/// The past as a restricted reader sees it, against a lake that never held what they may not read:
/// random rows, permissions that come and go, deletions and moved links, at every snapshot.
#[test]
fn the_past_of_a_restricted_reader_is_that_of_a_lake_without_the_hidden_rows() {
    let (Some(full), Some(less)) = (lake(), lake()) else {
        return;
    };
    const MAP: &str = r#""governed":true,"nodes":[{"label":"Doc","table":"docs","key":["id"],
        "properties":{"name":"name","n":"n"},"acl":{"allow":"allow","source_table":{"const":"docs"}}}],
      "edges":[{"type":"CITES","table":"cites","key":["id"],"source":{"label":"Doc","columns":["a"]},
        "target":{"label":"Doc","columns":["b"]},"properties":{"w":"w"}}]"#;
    const QUERIES: [&str; 11] = [
        "MATCH (d:Doc) RETURN d, d.name, d.n",
        "MATCH (d:Doc) RETURN count(d), sum(d.n), min(d.name), max(d.n)",
        "MATCH (d:Doc) RETURN d.n, count(*)",
        "MATCH (d:Doc) WHERE d.name STARTS WITH 'a' RETURN d.name",
        "MATCH (a:Doc)-[r:CITES]->(b:Doc) RETURN a, b, r.w",
        "MATCH ()-[r:CITES]->() RETURN count(r), sum(r.w)",
        "MATCH (a:Doc) OPTIONAL MATCH (a)-[:CITES]->(b:Doc) RETURN a, count(b)",
        "MATCH (a:Doc) WHERE NOT (a)-[:CITES]->() RETURN a",
        "MATCH (a:Doc)-[:CITES]->(b:Doc)-[:CITES]->(c:Doc) RETURN a, c, count(*)",
        "MATCH (a:Doc)-[:CITES]-(b:Doc) RETURN a, collect(DISTINCT b.name)[0] IS NULL, count(b)",
        // Fails exactly when a row with n = 0 can be read.
        "MATCH (d:Doc) RETURN sum(60 / d.n)",
    ];
    let mut state = 0x9E37_79B9_7F4A_7C15u64;
    let mut below = |n: u64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state % n
    };
    for l in [&full, &less] {
        l.exec(
            "CREATE TABLE docs(id INT, name VARCHAR, n INT, allow VARCHAR[]);
             CREATE TABLE cites(id INT, a INT, b INT, w INT);",
        );
    }
    let u = reader("u");
    let (mut compared, mut hiding, mut failing) = (0, 0, 0);
    for _ in 0..4 {
        // Three states of (name, n, access) by id, and of (from, to, weight); the last is now.
        type Docs = BTreeMap<u64, (String, u64, u64)>;
        type Cites = Vec<(u64, u64, u64)>;
        let mut states: Vec<(Docs, Cites)> = vec![];
        for s in 0..3 {
            let (mut docs, mut cites) = states.last().cloned().unwrap_or_default();
            for id in 0..14 {
                if s == 0 || below(3) == 0 {
                    docs.remove(&id);
                    if below(5) > 0 {
                        let name = ["ab", "ac", "b", "c"][below(4) as usize];
                        // One in twelve can make the division fail.
                        docs.insert(id, (name.into(), below(12), below(5)));
                    }
                }
            }
            cites.retain(|_| below(4) > 0);
            for _ in 0..8 {
                cites.push((below(14), below(14), below(9)));
            }
            states.push((docs, cites));
        }
        let now = states[2].0.clone();
        let may = |access: u64| access < 3;
        let write = |l: &Lake, docs: &Docs, cites: &[(u64, u64, u64)]| {
            let mut sql = String::from("BEGIN; DELETE FROM docs; DELETE FROM cites;");
            for (id, (name, n, access)) in docs {
                let allow = ["['u']", "['x','u']", "['u']", "['x']", "[]"][*access as usize];
                sql += &format!("INSERT INTO docs VALUES ({id},'{name}',{n},{allow});");
            }
            for (i, (a, b, w)) in cites.iter().enumerate() {
                sql += &format!("INSERT INTO cites VALUES ({i},{a},{b},{w});");
            }
            l.exec(&(sql + "COMMIT;")).1
        };
        let mut times = vec![];
        for (docs, cites) in &states {
            let kept: Docs = docs
                .iter()
                .filter(|(id, d)| may(d.2) && now.get(id).is_some_and(|d| may(d.2)))
                .map(|(id, d)| (*id, d.clone()))
                .collect();
            times.push((write(&full, docs, cites), {
                // The number of a link stays, so its place in the list does too.
                let mut left = cites.clone();
                for c in &mut left {
                    if !(kept.contains_key(&c.0) && kept.contains_key(&c.1)) {
                        *c = (99, 99, 0);
                    }
                }
                write(&less, &kept, &left)
            }));
        }
        let (g, r) = (full.open("\"latest\"", MAP), less.open("\"latest\"", MAP));
        let ask = |g: &VirtualGraph, who, t, q: &str| {
            try_run(&mut g.begin_at(who, Time(t)).unwrap(), q).map_err(|_| "refused")
        };
        for (tf, tr) in &times {
            for q in QUERIES {
                let (seen, wanted) = (ask(&g, Some(&u), *tf, q), ask(&r, None, *tr, q));
                assert_eq!(seen, wanted, "{q}");
                compared += 1;
                failing += seen.is_err() as u32;
                hiding += (seen != ask(&g, None, *tf, q)) as u32;
            }
        }
        for (from, to) in [(0, 1), (0, 2), (1, 2)] {
            let q = |a: i64, b: i64| {
                let day = |t: i64| brainwire_virtual::instant::from_micros(t.into()).unwrap();
                format!(
                    "CALL db.changes('{}', '{}') YIELD change, kind, type, key, properties, total",
                    day(a),
                    day(b)
                )
            };
            let seen = at(&g, Some(&u), Latest, &q(times[from].0, times[to].0));
            assert_eq!(
                seen,
                at(&r, None, Latest, &q(times[from].1, times[to].1)),
                "changes {from} to {to}"
            );
            compared += 1;
            hiding += (seen != at(&g, None, Latest, &q(times[from].0, times[to].0))) as u32;
        }
    }
    // A test in which nothing was hidden, or nothing failed, would prove nothing.
    eprintln!("{compared} compared, {hiding} with something hidden, {failing} refused");
    assert!(hiding * 2 > compared && failing > 0, "{hiding} {failing}");
}
