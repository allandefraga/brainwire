use super::*;
use crate::catalog::{create_index, create_label, drop_index, IndexTarget};
use crate::db::{StoreConfig, COLUMN_FAMILIES};
use crate::graph::*;
use crate::txn::{Cf, Txn};
use brainwire_core::acl::NodeAcl;
use brainwire_core::schema::{GraphMapping, VectorIndex};
use brainwire_core::value::Value;
use std::sync::atomic::{AtomicBool, Ordering};

const MAPPING: &str = r#"{"version":"1",
  "nodes":[{"label":"Person","properties":["name","bio","age","tags"],"indexed_fields":["age"]},
           {"label":"City","properties":["name"]}],
  "edges":[{"type":"LIVES_IN","from":{"label":"Person"},"to":{"label":"City"},
            "properties":["since"]}]}"#;
const HOUR: u64 = 3600;

type Content = BTreeMap<String, Vec<(Box<[u8]>, Box<[u8]>)>>;

/// Every key and value of every family on disk, whatever it is for.
fn content(db: &DB) -> Content {
    let names = DB::list_cf(&Options::default(), db.path()).unwrap();
    let rows = |name: &String| {
        let cf = db.cf_handle(name).unwrap();
        db.iterator_cf(&cf, rocksdb::IteratorMode::Start)
            .collect::<Result<_, _>>()
            .unwrap()
    };
    names.iter().map(|n| (n.clone(), rows(n))).collect()
}

fn assert_same(a: &DB, b: &DB, when: &str) {
    assert_eq!(
        a.latest_sequence_number(),
        b.latest_sequence_number(),
        "{when}"
    );
    let (a, b) = (content(a), content(b));
    assert!(a.keys().eq(b.keys()), "{when}: families differ");
    for (name, rows) in &a {
        assert!(*rows == b[name], "{when}: {name} differs");
    }
}

/// A primary and its follower, side by side.
struct Pair {
    dir: tempfile::TempDir,
    res: Resources,
    primary: Option<Database>,
    follower: Option<Follower>,
    seeds: usize,
}

fn small(retention: Option<(u64, u64)>) -> Resources {
    let res = Resources::new(StoreConfig {
        memtable_bytes: 4 << 20,
        ..StoreConfig::for_tests()
    });
    match retention {
        Some((seconds, floor)) => res.with_log_retention(seconds, floor),
        None => res,
    }
}

impl Pair {
    fn new(res: Resources) -> Pair {
        let dir = tempfile::tempdir().unwrap();
        let primary = Database::open(&dir.path().join("primary"), &res).unwrap();
        let mapping: GraphMapping = serde_json::from_str(MAPPING).unwrap();
        primary.apply_ontology(&mapping).unwrap();
        Pair {
            dir,
            res,
            primary: Some(primary),
            follower: None,
            seeds: 0,
        }
    }

    fn primary(&self) -> &Database {
        self.primary.as_ref().unwrap()
    }

    fn at(&self) -> PathBuf {
        self.dir.path().join("follower")
    }

    fn seed(&mut self) {
        let seed = self.dir.path().join("seed");
        let identity = self.primary().seed(&seed).unwrap();
        let files = digests(&seed).unwrap();
        let old = self.follower.take();
        Follower::install(&seed, &identity, &files, &self.at(), old).unwrap();
        assert!(!seed.exists());
        self.follower = Some(Follower::open(&self.at(), &self.res).unwrap());
        self.seeds += 1;
    }

    fn page(&self, bytes: usize) -> Result<LogPage, StandbyError> {
        let follower = self.follower.as_ref().unwrap();
        self.primary()
            .read_log(follower.identity(), follower.sequence(), bytes)
    }

    /// One request and its answer, applied; whether anything came.
    fn pull(&mut self, bytes: usize) -> Result<bool, StandbyError> {
        let page = self.page(bytes)?;
        self.follower.as_mut().unwrap().apply(&page)?;
        Ok(!page.records.is_empty())
    }

    /// What a standby does: pull until there is nothing new, copy again when told to.
    fn follow(&mut self) {
        if self.follower.is_none() {
            self.seed();
        }
        loop {
            match self.pull(64 << 10) {
                Ok(true) => {}
                Ok(false) => return,
                Err(StandbyError::SeedAgain(_)) => self.seed(),
                Err(e) => panic!("{e}"),
            }
        }
    }

    fn check(&self, when: &str) {
        let follower = self.follower.as_ref().unwrap();
        assert_same(&self.primary().db, &follower.db, when);
    }

    /// Stop the follower and open its directory as an ordinary database.
    fn promote(&mut self) -> Database {
        drop(self.follower.take());
        Database::open(&self.at(), &self.res).unwrap()
    }
}

/// Again when a writer beside it was first.
fn commit<T>(db: &Database, change: impl Fn(&mut Txn) -> Result<T, GraphError>) -> T {
    loop {
        let mut txn = db.begin();
        let done = change(&mut txn).unwrap();
        match txn.commit() {
            Ok(_) => return done,
            Err(crate::txn::TxnError::Conflict) => {}
            Err(e) => panic!("{e}"),
        }
    }
}

fn person(db: &Database, key: &str, age: i64) -> brainwire_core::ids::NodeId {
    let catalog = db.catalog().unwrap().unwrap();
    let row = BTreeMap::from([
        ("name".to_owned(), Value::Str(format!("name {key}"))),
        (
            "bio".to_owned(),
            Value::Str(format!("likes rust and {key}")),
        ),
        ("age".to_owned(), Value::Int(age)),
        (
            "tags".to_owned(),
            Value::List(vec![Value::Float(age as f64), Value::Float(1.0)]),
        ),
    ]);
    commit(db, |txn| {
        let person = merge_node(txn, &catalog, "Person", key, &row)?;
        let city = format!("c{}", age % 5);
        let city = merge_node(txn, &catalog, "City", &city, &BTreeMap::new())?;
        let since = BTreeMap::from([("since".to_owned(), Value::Int(age))]);
        merge_edge(txn, &catalog, person, "LIVES_IN", city, &since)?;
        Ok(person)
    })
}

fn find(db: &Database, key: &str) -> Option<brainwire_core::ids::NodeId> {
    let found = find_by_entity_id(&db.begin(), key, None).unwrap();
    assert!(found.len() < 2);
    found.first().copied()
}

fn acl(who: i64) -> NodeAcl {
    NodeAcl {
        allow: vec![format!("user:{who}")],
        ..NodeAcl::default()
    }
}

fn bulk_load(db: &mut Database, label: &str, count: usize) {
    if db.catalog().unwrap().unwrap().node_type(label).is_none() {
        commit(db, |txn| create_label(txn, label));
    }
    let catalog = db.catalog().unwrap().unwrap();
    let mut load = db.bulk_loader(&catalog, &[label], &[], 1 << 20).unwrap();
    for i in 0..count {
        let who = acl(i as i64);
        load.node(
            label,
            &format!("{label}{i}"),
            &BTreeMap::new(),
            Some(&who),
            false,
        )
        .unwrap();
    }
    db.publish_bulk(load.finish().unwrap()).unwrap();
}

fn vector_index() -> VectorIndex {
    VectorIndex {
        id: 0,
        name: "near".into(),
        property: "tags".into(),
        dimensions: 2,
        similarity: brainwire_core::vector::Similarity::Cosine,
        populating: true,
    }
}

fn fulltext(txn: &mut Txn) -> Result<(), GraphError> {
    let fields = ["name".to_owned(), "bio".to_owned()];
    let analyzer = brainwire_core::fulltext::Analyzer::StandardFolding;
    crate::fulltext::create_fulltext_index(txn, "Person", "words", &fields, analyzer, true)
}

/// Not one kind of change may be missing on the follower without a word: after each, either the
/// log brought it or the follower was told to copy again. This is the test to extend when the
/// store learns to write in a new way.
#[test]
fn every_kind_of_change_arrives_by_the_log_or_by_a_new_copy() {
    const DROP_AFTER: usize = 14;
    let mut pair = Pair::new(small(Some((HOUR, 0))));
    pair.follow();
    let mut dice = 7u64;
    let mut roll = |below: u64| {
        dice = dice.wrapping_mul(6364136223846793005).wrapping_add(1442695);
        (dice >> 33) % below
    };
    let mut copied: BTreeMap<&str, usize> = BTreeMap::new();
    for step in 0..260u64 {
        // Each kind once in order, then at random.
        let kind = if step < 20 { step } else { roll(20) };
        let key = format!("p{}", roll(40));
        let i = roll(100) as i64;
        let mut db = pair.primary.take().unwrap();
        let drop_named = |db: &Database, name| {
            commit(db, |txn| drop_index(txn, IndexTarget::Name(name), true));
        };
        let what = match kind {
            0 | 1 => {
                person(&db, &key, i);
                "write"
            }
            2 => {
                let id = person(&db, &key, i);
                commit(&db, |txn| set_node_acl(txn, id, &acl(i)));
                "permission"
            }
            3 => {
                if let Some(id) = find(&db, &key) {
                    commit(&db, |txn| clear_node_acl(txn, id));
                }
                "permission gone"
            }
            4 => {
                if let Some(id) = find(&db, &key) {
                    commit(&db, |txn| detach_delete(txn, id));
                }
                "delete"
            }
            5 => {
                commit(&db, |txn| {
                    create_index(txn, "Person", "name", Some("by_name"), true)
                });
                "scalar index"
            }
            6 => {
                commit(&db, fulltext);
                "full-text index"
            }
            7 => {
                commit(&db, |txn| {
                    crate::relationship_index::create(txn, "LIVES_IN", "since", Some("since"), true)
                });
                "relationship index"
            }
            8 => {
                commit(&db, |txn| {
                    crate::vector::create_vector_index(txn, "Person", vector_index(), true)
                });
                "vector index"
            }
            9 => {
                // Also half done.
                db.index_step(5).unwrap();
                "index step"
            }
            10 => {
                db.build_pending_indexes().unwrap();
                "index build"
            }
            11 => {
                let day = Value::Temporal(brainwire_core::temporal::Temporal::Date(i));
                let catalog = db.catalog().unwrap().unwrap();
                let row = BTreeMap::from([("born".to_owned(), day)]);
                commit(&db, |txn| merge_node(txn, &catalog, "Person", &key, &row));
                "date"
            }
            12 => {
                let label = format!("Extra{i}");
                let mut mapping: serde_json::Value = serde_json::from_str(MAPPING).unwrap();
                let extra = serde_json::json!({"label": label, "properties": ["x"]});
                mapping["nodes"].as_array_mut().unwrap().push(extra);
                let mapping: GraphMapping = serde_json::from_value(mapping).unwrap();
                // Refused while an index is being built or for what it would drop: also fine.
                let _ = db.apply_ontology(&mapping);
                "ontology"
            }
            13 => {
                bulk_load(&mut db, &format!("Bulk{step}"), 300);
                "bulk load"
            }
            14 => {
                let name = ["by_name", "since"][step as usize % 2];
                drop_named(&db, name);
                "index drop"
            }
            // Range deletes.
            15 => {
                db.build_pending_indexes().unwrap();
                drop_named(&db, "words");
                db.build_pending_indexes().unwrap();
                "full-text drop"
            }
            16 => {
                db.build_pending_indexes().unwrap();
                drop_named(&db, "near");
                db.build_pending_indexes().unwrap();
                "vector drop"
            }
            17 => {
                drop(db);
                db = Database::open(&pair.dir.path().join("primary"), &pair.res).unwrap();
                "restart"
            }
            18 => {
                db.flush_all().unwrap();
                for family in COLUMN_FAMILIES {
                    db.compact_family(family).unwrap();
                }
                db.checkpoint(&pair.dir.path().join(format!("checkpoint{step}")))
                    .unwrap();
                "flush, compaction, checkpoint"
            }
            _ => {
                db.prune_schema(&Default::default(), None).unwrap();
                db.find_orphans(true).unwrap();
                db.rebuild_counts().unwrap();
                "housekeeping"
            }
        };
        pair.primary = Some(db);
        let seeds = pair.seeds;
        pair.follow();
        *copied.entry(what).or_default() += pair.seeds - seeds;
        pair.check(&format!("step {step}, {what}"));
        if step as usize == DROP_AFTER {
            assert!(pair.seeds > 1);
        }
    }
    let bulk_loads = copied.remove("bulk load").unwrap();
    assert!(bulk_loads > 5, "{bulk_loads}");
    // The three formats, once each; all else came by the log.
    copied.retain(|_, copies| *copies > 0);
    assert_eq!(
        copied,
        BTreeMap::from([("date", 1), ("relationship index", 1), ("vector index", 1)])
    );
    let promoted = pair.promote();
    check_invariants(&promoted).unwrap();
    crate::fulltext::audit(&promoted).unwrap();
    crate::vector::audit(&promoted).unwrap();
}

/// The families and the changes the log does not carry, by name: a new one has to give up the
/// identity first, or a follower misses it for good.
#[test]
fn nothing_else_in_the_store_writes_outside_the_log() {
    let calls = [
        "ingest_external_file",
        ".create_cf",
        ".drop_cf",
        "disable_wal",
        "delete_file_in_range",
        "create_missing_column_families",
        "DB::repair",
        "DB::destroy",
    ];
    let mut found = Vec::new();
    for file in std::fs::read_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/src")).unwrap() {
        let path = file.unwrap().path();
        let name = path.file_name().unwrap().to_str().unwrap().to_owned();
        // Its own temporary stores.
        if !path.is_file() || name == "standby_tests.rs" || name == "bulk_runs.rs" {
            continue;
        }
        let text = std::fs::read_to_string(&path).unwrap();
        let product = text.split("\nmod tests {").next().unwrap();
        for call in calls {
            let times = product.matches(call).count();
            if times > 0 {
                found.push(format!("{name}: {call} {times}"));
            }
        }
    }
    found.sort();
    assert_eq!(
        found,
        [
            "bulk.rs: .create_cf 1",
            "bulk.rs: .drop_cf 2",
            "bulk.rs: ingest_external_file 1",
            "db.rs: .create_cf 1",
            "db.rs: create_missing_column_families 1",
        ],
        "a change outside the log: call `standby::forget` before it, then list it here"
    );
}

#[test]
fn many_writers_are_followed_live_and_the_copy_opens_as_the_same_graph() {
    let mut pair = Pair::new(small(Some((HOUR, 0))));
    commit(pair.primary(), fulltext);
    commit(pair.primary(), |txn| {
        crate::vector::create_vector_index(txn, "Person", vector_index(), true)
    });
    commit(pair.primary(), |txn| {
        crate::relationship_index::create(txn, "LIVES_IN", "since", Some("since"), true)
    });
    pair.primary().build_pending_indexes().unwrap();
    pair.follow();
    let primary = pair.primary.take().unwrap();
    let catalog = primary.catalog().unwrap().unwrap();
    let padding = "x".repeat(2000);
    let done = AtomicBool::new(false);
    let follower = pair.follower.as_mut().unwrap();
    let pages = std::thread::scope(|scope| {
        let writers: Vec<_> = (0..8i64)
            .map(|w| {
                let (primary, catalog, padding) = (&primary, &catalog, &padding);
                scope.spawn(move || {
                    for i in 0..250 {
                        let id = person(primary, &format!("w{w}-{i}"), i);
                        // Without full text a commit shares its group.
                        let who = acl(i);
                        commit(primary, |txn| set_node_acl(txn, id, &who));
                        let row = BTreeMap::from([("name".into(), Value::Str(padding.clone()))]);
                        let mut txn = primary.begin();
                        merge_node(&mut txn, catalog, "City", &format!("c{w}-{i}"), &row).unwrap();
                        txn.commit().unwrap();
                        if i % 10 == 9 {
                            commit(primary, |txn| detach_delete(txn, id));
                        }
                    }
                })
            })
            .collect();
        let (primary, done) = (&primary, &done);
        let reader = scope.spawn(move || {
            let mut pages = 0;
            let started = Instant::now();
            loop {
                // A writer that failed never sets it.
                assert!(started.elapsed() < Duration::from_secs(300));
                let last = done.load(Ordering::SeqCst);
                // Never "copy again": the log is kept.
                let page = primary
                    .read_log(follower.identity(), follower.sequence(), 32 << 10)
                    .unwrap();
                follower.apply(&page).unwrap();
                pages += usize::from(!page.records.is_empty());
                if last && page.records.is_empty() {
                    return pages;
                }
            }
        });
        for writer in writers {
            writer.join().unwrap();
        }
        // A range delete in the log, among everything else.
        commit(primary, |txn| {
            drop_index(txn, IndexTarget::Name("words"), false)
        });
        primary.build_pending_indexes().unwrap();
        commit(primary, fulltext);
        primary.build_pending_indexes().unwrap();
        done.store(true, Ordering::SeqCst);
        reader.join().unwrap()
    });
    assert!(pages > 20, "{pages} pages: not followed live");
    // The writers outgrew the memtables: logs were flushed and put away meanwhile.
    let kept = std::fs::read_dir(primary.directory().join(ARCHIVE)).unwrap();
    assert!(kept.count() > 0);
    pair.primary = Some(primary);
    pair.check("eight writers");
    assert_eq!(pair.seeds, 1);

    let promoted = pair.promote();
    let primary = pair.primary();
    check_invariants(&promoted).unwrap();
    crate::fulltext::audit(&promoted).unwrap();
    crate::vector::audit(&promoted).unwrap();
    assert_eq!(promoted.commit_sequence(), primary.commit_sequence());
    let (counts, theirs) = (promoted.begin(), primary.begin());
    let counts = counts.counts().unwrap().expect("exact at once");
    assert_eq!(Some(counts), theirs.counts().unwrap());
    assert_eq!(promoted.stats().unwrap().nodes, 8 * (225 + 250) + 5);
    let person_type = catalog.node_type("Person").unwrap();
    for db in [primary, &promoted] {
        let txn = db.begin();
        let ages = find_by_indexed_property(&txn, person_type, "age", &Value::Int(7))
            .unwrap()
            .unwrap();
        assert_eq!(ages.len(), 8);
        let acl = get_node_acl(&txn, ages[0]).unwrap().unwrap();
        assert_eq!(acl.allow, ["user:7"]);
    }
    // Ids go on after the primary's, deleted ones included.
    let used = content(&primary.db)["node"].last().unwrap().0.clone();
    let new = person(&promoted, "after", 1);
    assert!(new.0.to_be_bytes()[..] > used[..] || primary_never_had(primary, new));
}

fn primary_never_had(primary: &Database, id: brainwire_core::ids::NodeId) -> bool {
    // The block the id comes from starts at the primary's durable high-water mark.
    let ty = id.type_id();
    let counter = crate::alloc::node_counter_key(ty);
    let next = primary.begin().get(Cf::Meta, &counter).unwrap().unwrap();
    id.seq() >= u64::from_be_bytes(next.try_into().unwrap())
}

/// The change that has a new identity must be in the copy that has it too.
#[test]
fn a_format_that_appears_during_the_copy_spoils_it() {
    let pair = Pair::new(small(None));
    let seed = pair.dir.path().join("seed");
    let identity = pair.primary().standby_identity().unwrap();
    crate::txn::OTHER_DISK.set(Some(Box::new({
        let db: *const Database = pair.primary();
        // The hook runs inside `seed`, while `pair` lives.
        move || unsafe { &*db }.ensure_temporal_format().unwrap()
    })));
    let copied = pair.primary().seed(&seed);
    crate::txn::OTHER_DISK.set(None);
    assert!(matches!(copied, Err(StandbyError::SeedAgain(_))));
    assert!(!seed.exists());
    let again = pair.primary().seed(&seed).unwrap();
    assert_ne!(again, identity);
    let families = DB::list_cf(&Options::default(), &seed).unwrap();
    assert!(families.iter().any(|f| f == "temporal_values_v1"));
}

/// The identity goes, and the next one comes, only when no checkpoint is being captured.
#[test]
fn a_format_changes_under_the_lock_a_capture_holds() {
    let pair = Pair::new(small(None));
    let db = pair.primary();
    let file = db.directory().join(IDENTITY);
    let wait = || std::thread::sleep(Duration::from_millis(300));
    let first = db.standby_identity().unwrap();
    std::thread::scope(|scope| {
        db.committer.exclusive(|| {
            scope.spawn(|| db.ensure_temporal_format().unwrap());
            wait();
            assert!(file.exists() && !db.has_temporal_format());
        });
    });
    assert!(!file.exists() && db.has_temporal_format());
    std::thread::scope(|scope| {
        db.committer.exclusive(|| {
            scope.spawn(|| assert_ne!(db.standby_identity().unwrap(), first));
            wait();
            assert!(!file.exists());
        });
    });
    assert!(file.exists());
}

/// A commit holds the committer lock when it comes for the lock of the formats, so nobody may
/// wait for the first with the second in hand.
#[test]
fn a_format_waits_for_the_committer_with_no_other_lock() {
    let pair = Pair::new(small(None));
    let db = pair.primary();
    std::thread::scope(|scope| {
        db.committer.exclusive(|| {
            scope.spawn(|| db.ensure_relationship_format().unwrap());
            scope.spawn(|| db.ensure_temporal_format().unwrap());
            std::thread::sleep(Duration::from_millis(300));
            assert!(!db.has_relationship_index_format() && !db.has_temporal_format());
            db.ensure_extended_index_format_locked().unwrap();
        });
    });
    assert!(db.has_relationship_index_format() && db.has_temporal_format());
    assert!(db.has_extended_index_format());
    // The primary tells a follower of every one of them, or it copies again for ever.
    db.ensure_vector_format().unwrap();
    let there: BTreeSet<_> = DB::list_cf(&Options::default(), db.directory())
        .unwrap()
        .into_iter()
        .collect();
    let told: BTreeSet<_> = db.all_family_names().map(str::to_owned).collect();
    assert_eq!(told, there);
}

/// Families a store comes with or lacks when it is opened, as other versions leave them.
#[test]
fn an_open_that_changes_the_families_ends_the_identity() {
    for change in ["unfinished load", "lacks a family"] {
        let mut pair = Pair::new(small(None));
        let identity = pair.primary().standby_identity().unwrap();
        let path = pair.primary().directory().to_owned();
        drop(pair.primary.take());
        {
            let names = DB::list_cf(&Options::default(), &path).unwrap();
            let db = DB::open_cf(&Options::default(), &path, names).unwrap();
            match change {
                "lacks a family" => db.drop_cf("note").unwrap(),
                _ => {
                    let pending = crate::bulk::PENDING_FAMILY;
                    db.create_cf(pending, &Options::default()).unwrap()
                }
            }
        }
        assert!(path.join(IDENTITY).exists());
        let db = Database::open(&path, &pair.res).unwrap();
        assert_ne!(db.standby_identity().unwrap(), identity, "{change}");
    }
}

#[test]
fn a_bulk_load_or_a_new_format_ends_an_identity_and_a_refused_load_does_not() {
    let mut pair = Pair::new(small(Some((HOUR, 0))));
    pair.follow();
    let identity = pair.primary().standby_identity().unwrap();
    // Refused before it wrote: the label got a node meanwhile.
    let mut db = pair.primary.take().unwrap();
    commit(&db, |txn| create_label(txn, "Late"));
    let catalog = db.catalog().unwrap().unwrap();
    let load = db.bulk_loader(&catalog, &["Late"], &[], 1 << 20).unwrap();
    commit(&db, |txn| {
        merge_node(txn, &catalog, "Late", "first", &BTreeMap::new())
    });
    assert!(db.publish_bulk(load.finish().unwrap()).is_err());
    assert_eq!(db.standby_identity().unwrap(), identity);
    // Undone after it began: the identity went first.
    let load = |db: &mut Database, name| {
        let ended = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            bulk_load(db, name, 10);
        }));
        ended.is_ok()
    };
    assert!(load(&mut db, "Loaded"));
    assert!(!db.directory().join(IDENTITY).exists());
    let second = db.standby_identity().unwrap();
    assert_ne!(second, identity);
    pair.primary = Some(db);
    assert!(matches!(
        pair.page(1),
        Err(StandbyError::SeedAgain(why)) if why.contains("identity")
    ));
    pair.follow();
    pair.check("after the load");
}

#[test]
fn a_restored_or_promoted_directory_is_another_graph_and_a_restarted_one_is_not() {
    let mut pair = Pair::new(small(Some((HOUR, 0))));
    person(pair.primary(), "a", 1);
    pair.follow();
    let path = pair.primary().directory().to_owned();
    let checkpoint = pair.dir.path().join("checkpoint");
    pair.primary().checkpoint(&checkpoint).unwrap();
    // More restarts than are remembered: the follower learns of each.
    for i in 0..OPENINGS as i64 + 3 {
        drop(pair.primary.take());
        pair.primary = Some(Database::open(&path, &pair.res).unwrap());
        person(pair.primary(), "a", i);
        if i > 2 {
            pair.follow();
        }
    }
    pair.check("restarts");
    // As does one that was closed.
    drop(pair.follower.take());
    pair.follower = Some(Follower::open(&pair.at(), &pair.res).unwrap());
    person(pair.primary(), "a", 1);
    pair.follow();
    assert_eq!(pair.seeds, 1);
    assert_eq!(read_openings(&path).unwrap().len(), OPENINGS);
    // Put back from a checkpoint; dropped and created again.
    for restored in [Some(checkpoint), None] {
        drop(pair.primary.take());
        std::fs::remove_dir_all(&path).unwrap();
        if let Some(checkpoint) = restored {
            copy(&checkpoint, &path);
        }
        pair.primary = Some(Database::open(&path, &pair.res).unwrap());
        assert!(matches!(pair.page(1), Err(StandbyError::SeedAgain(_))));
    }
    let identity = pair.follower.as_ref().unwrap().identity().to_owned();
    let promoted = pair.promote();
    assert_ne!(promoted.standby_identity().unwrap(), identity);
    person(&promoted, "b", 2);
    drop(promoted);
    // Its own writes are in it now.
    assert!(matches!(
        Follower::open(&pair.at(), &pair.res),
        Err(StandbyError::SeedAgain(_))
    ));
}

#[test]
fn a_log_deleted_too_early_asks_for_a_new_copy_and_a_kept_one_does_not() {
    for kept in [false, true] {
        let mut pair = Pair::new(small(kept.then_some((HOUR, 0))));
        pair.follow();
        for round in 0..3 {
            for i in 0..20 {
                person(pair.primary(), &format!("{round}-{i}"), i);
            }
            pair.primary().flush_all().unwrap();
        }
        person(pair.primary(), "newest", 1);
        let archive = pair.primary().directory().join(ARCHIVE);
        assert_eq!(archive.exists(), kept);
        if !kept {
            let sequence = pair.follower.as_ref().unwrap().sequence();
            assert!(matches!(pair.page(1), Err(StandbyError::SeedAgain(_))));
            assert!(matches!(
                pair.pull(1 << 20),
                Err(StandbyError::SeedAgain(_))
            ));
            assert_eq!(pair.follower.as_ref().unwrap().sequence(), sequence);
            pair.follow();
            pair.check("copied again");
            continue;
        }
        // All of it is there, also after a restart.
        drop(pair.primary.take());
        let path = pair.dir.path().join("primary");
        pair.primary = Some(Database::open(&path, &pair.res).unwrap());
        assert!(pair.page(usize::MAX).unwrap().records.len() > 60);
        // A hole in the middle: what comes before it arrives, then the gap is told.
        let mut logs: Vec<_> = std::fs::read_dir(&archive)
            .unwrap()
            .map(|file| file.unwrap().path())
            .filter(|file| file.metadata().unwrap().len() > 0)
            .collect();
        logs.sort();
        // Before the copy, one per round, and what the restart put away.
        assert_eq!(logs.len(), 5, "{logs:?}");
        std::fs::remove_file(&logs[2]).unwrap();
        assert!(pair.pull(usize::MAX).unwrap());
        assert!(matches!(
            pair.page(usize::MAX),
            Err(StandbyError::SeedAgain(_))
        ));
        assert_eq!(pair.seeds, 1);
        pair.follow();
        pair.check("after the hole");
        assert_eq!(pair.seeds, 2);
        // Without retention nothing would ever delete what was kept.
        drop(pair.primary.take());
        drop(Database::open(&path, &small(None)).unwrap());
        assert!(!archive.exists());
    }
}

#[test]
fn a_dead_standby_never_costs_the_primary_a_commit() {
    let pair = Pair::new(small(Some((HOUR, u64::MAX))));
    // Another graph of the same server holds logs too, and nobody writes to it any more.
    let other = Database::open(&pair.dir.path().join("other"), &pair.res).unwrap();
    let logs = |db: &Database| {
        let dir = std::fs::read_dir(db.directory().join(ARCHIVE)).unwrap();
        dir.count()
    };
    let mapping: GraphMapping = serde_json::from_str(MAPPING).unwrap();
    other.apply_ontology(&mapping).unwrap();
    let mut db = pair.primary.unwrap();
    // RocksDB puts a flushed log away in the background.
    let until = |what: &dyn Fn() -> bool| {
        let started = Instant::now();
        while !what() {
            assert!(started.elapsed() < Duration::from_secs(20));
            std::thread::sleep(Duration::from_millis(20));
        }
    };
    for db in [&db, &other] {
        db.flush_all().unwrap();
        until(&|| logs(db) > 0);
    }
    // Below the floor, with room for commits: once a second.
    until(&|| {
        person(&db, "a", 1);
        logs(&db) + logs(&other) == 0
    });
    db.flush_all().unwrap();
    until(&|| logs(&db) > 0);
    // About to refuse a commit: at once, however soon after the last time.
    let reserve = std::mem::replace(&mut db.disk_reserve, u64::MAX / 4);
    assert!(db.low_disk().is_some());
    assert_eq!(logs(&db), 0);
    db.disk_reserve = reserve;
    person(&db, "b", 1);
    // Deleting under an open store and its reader harms neither.
    drop(db);
    let db = Database::open(&pair.dir.path().join("primary"), &pair.res).unwrap();
    assert!(find(&db, "a").is_some() && find(&db, "b").is_some());
    check_invariants(&db).unwrap();
}

#[test]
fn only_as_much_log_goes_as_the_volume_needs_oldest_first() {
    let dir = tempfile::tempdir().unwrap();
    let retention = LogRetention::new(HOUR, 0);
    let mut files = Vec::new();
    for (i, graph) in ["a", "b", "a", "b"].into_iter().enumerate() {
        let archive = dir.path().join(graph).join(ARCHIVE);
        std::fs::create_dir_all(&archive).unwrap();
        retention.watch(&dir.path().join(graph));
        let path = archive.join(format!("{i}.log"));
        std::fs::write(&path, vec![0; 1 << 20]).unwrap();
        let then = SystemTime::now() - Duration::from_secs(100 - i as u64);
        let file = std::fs::File::options().write(true).open(&path).unwrap();
        file.set_modified(then).unwrap();
        files.push(path);
    }
    // One and a half files short.
    delete_oldest(&retention.archives.lock().unwrap().0, 3 << 19);
    let left: Vec<bool> = files.iter().map(|file| file.exists()).collect();
    assert_eq!(left, [false, false, true, true]);
}

#[test]
fn two_graphs_are_followed_each_at_its_own_pace() {
    let (mut fast, mut slow) = (Pair::new(small(None)), Pair::new(small(None)));
    fast.follow();
    slow.follow();
    for i in 0..30 {
        person(fast.primary(), &format!("f{i}"), i);
        person(slow.primary(), &format!("s{i}"), i);
    }
    fast.follow();
    // About one record of the other.
    assert!(slow.pull(1).unwrap());
    fast.check("fast");
    let behind = slow.follower.as_ref().unwrap().sequence();
    assert!(behind < slow.primary().latest_sequence());
    // One graph's page is nothing to the other, even with room for it.
    let page = slow.page(1 << 20).unwrap();
    assert!(matches!(
        fast.follower.as_mut().unwrap().apply(&page),
        Err(StandbyError::SeedAgain(_))
    ));
    fast.check("still");
    slow.follow();
    slow.check("slow");
    // Behind is behind, not wrong: an earlier moment, whole.
    person(slow.primary(), "late", 1);
    let promoted = slow.promote();
    check_invariants(&promoted).unwrap();
    assert!(find(&promoted, "late").is_none() && find(&promoted, "s29").is_some());
}

#[test]
fn a_page_that_does_not_fit_is_refused_before_anything_is_written() {
    let mut pair = Pair::new(small(None));
    pair.follow();
    for i in 0..4 {
        person(pair.primary(), &format!("p{i}"), i);
    }
    let good = pair.page(usize::MAX).unwrap();
    assert!(good.records.len() >= 4);
    let before = content(&pair.follower.as_ref().unwrap().db);
    let changed = |change: &dyn Fn(&mut LogPage)| {
        let mut page = good.clone();
        change(&mut page);
        page
    };
    let last = good.records.len() - 1;
    let node = |page: &LogPage| *page.families.iter().find(|f| f.1 == "node").unwrap().0;
    let pages = [
        changed(&|page| page.follows.push('x')),
        // The first, one in the middle, a repeated one, two in the wrong order.
        changed(&|page| drop(page.records.remove(0))),
        changed(&|page| drop(page.records.remove(1))),
        changed(&|page| page.records.insert(1, page.records[0].clone())),
        changed(&|page| page.records.swap(0, 1)),
        // A family more, and two that traded their ids: RocksDB would write to the wrong one.
        changed(&|page| drop(page.families.insert(99, "new".into()))),
        changed(&|page| {
            let node = node(page);
            let (a, b) = (
                page.families[&node].clone(),
                page.families[&(node + 1)].clone(),
            );
            page.families.insert(node, b);
            page.families.insert(node + 1, a);
        }),
        // A record that names an unknown family; cut short; longer; with another count; empty.
        changed(&|page| page.records[last][HEADER + 1] = 99),
        changed(&|page| page.records[last].truncate(40)),
        changed(&|page| page.records[last].push(5)),
        changed(&|page| page.records[last][8] += 1),
        changed(&|page| page.records[last][HEADER] = 0x2),
        changed(&|page| page.records[last].clear()),
    ];
    let follower = pair.follower.as_mut().unwrap();
    for (i, page) in pages.iter().enumerate() {
        assert!(
            matches!(follower.apply(page), Err(StandbyError::SeedAgain(_))),
            "page {i}"
        );
        assert!(content(&follower.db) == before, "page {i} was written");
    }
    // And the store still takes the right one.
    follower.apply(&good).unwrap();
    pair.check("the good page");
    // The primary went back in time: the copy is ahead of it.
    let identity = pair.primary().standby_identity().unwrap();
    let ahead = pair.primary().latest_sequence() + 1;
    assert!(matches!(
        pair.primary().read_log(&identity, ahead, 1),
        Err(StandbyError::SeedAgain(_))
    ));
}

#[test]
fn a_damaged_copy_is_not_installed_and_no_other_directory_is_replaced() {
    let mut pair = Pair::new(small(None));
    person(pair.primary(), "a", 1);
    pair.follow();
    let seed = pair.dir.path().join("seed");
    let spoil: [&dyn Fn(&Path); 3] = [
        &|sst| {
            let mut bytes = std::fs::read(sst).unwrap();
            bytes[10] ^= 1;
            // Not through the hard link the primary shares.
            std::fs::remove_file(sst).unwrap();
            std::fs::write(sst, bytes).unwrap();
        },
        &|sst| std::fs::remove_file(sst).unwrap(),
        &|sst| std::fs::write(sst.with_extension("log"), "x").unwrap(),
    ];
    for spoil in spoil {
        let identity = pair.primary().seed(&seed).unwrap();
        let files = digests(&seed).unwrap();
        let sst = files.keys().find(|name| name.ends_with(".sst")).unwrap();
        spoil(&seed.join(sst));
        let old = pair.follower.take();
        assert!(matches!(
            Follower::install(&seed, &identity, &files, &pair.at(), old),
            Err(StandbyError::SeedAgain(_))
        ));
        std::fs::remove_dir_all(&seed).unwrap();
        // The copy there was goes on.
        pair.follower = Some(Follower::open(&pair.at(), &pair.res).unwrap());
        person(pair.primary(), "b", 2);
        pair.follow();
        pair.check("after a damaged copy");
        assert_eq!(pair.seeds, 1);
    }
    let promoted = pair.promote();
    person(&promoted, "mine", 1);
    drop(promoted);
    let identity = pair.primary().seed(&seed).unwrap();
    let files = digests(&seed).unwrap();
    assert!(matches!(
        Follower::install(&seed, &identity, &files, &pair.at(), None),
        Err(StandbyError::Store(StoreError::Checkpoint(_)))
    ));
    let promoted = Database::open(&pair.at(), &pair.res).unwrap();
    assert!(find(&promoted, "mine").is_some());
}

#[test]
fn a_followed_directory_does_not_open_as_a_database_meanwhile() {
    let mut pair = Pair::new(small(None));
    pair.follow();
    assert!(Database::open(&pair.at(), &pair.res).is_err());
    // The attempt did not end the following.
    person(pair.primary(), "a", 1);
    pair.follow();
    drop(pair.follower.take());
    pair.follower = Some(Follower::open(&pair.at(), &pair.res).unwrap());
    pair.check("reopened");
    assert_eq!(pair.seeds, 1);
}

#[test]
fn a_copy_damaged_later_is_copied_again() {
    let mut pair = Pair::new(small(None));
    pair.follow();
    for i in 0..40 {
        person(pair.primary(), &format!("p{i}"), i);
        pair.follow();
    }
    drop(pair.follower.take());
    let logs = std::fs::read_dir(pair.at()).unwrap();
    let log = logs
        .map(|file| file.unwrap().path())
        .filter(|file| file.extension().is_some_and(|x| x == "log"))
        .max_by_key(|file| file.metadata().unwrap().len())
        .unwrap();
    let mut bytes = std::fs::read(&log).unwrap();
    let middle = bytes.len() / 2;
    bytes[middle] ^= 0xff;
    std::fs::write(&log, bytes).unwrap();
    // RocksDB alone would open it, and go on from the middle.
    assert!(matches!(
        Follower::open(&pair.at(), &pair.res),
        Err(StandbyError::SeedAgain(_))
    ));
}

fn newest_log(dir: &Path) -> PathBuf {
    let logs = std::fs::read_dir(dir).unwrap();
    logs.map(|file| file.unwrap().path())
        .filter(|file| file.extension().is_some_and(|x| x == "log"))
        .max_by_key(|file| (file.metadata().unwrap().len() > 0, file.clone()))
        .unwrap()
}

/// `rsync -a --delete from/ to/`: a file of the same size and time stays as it is.
fn put_back(from: &Path, to: &Path) {
    let files = |dir: &Path| -> BTreeMap<_, _> {
        let files = std::fs::read_dir(dir).unwrap().map(|file| file.unwrap());
        files
            .map(|file| (file.file_name(), file.metadata().unwrap()))
            .filter(|(_, meta)| meta.is_file())
            .map(|(name, meta)| (name, (meta.len(), meta.modified().unwrap())))
            .collect()
    };
    let (saved, there) = (files(from), files(to));
    for (name, meta) in &there {
        if saved.get(name) != Some(meta) {
            std::fs::remove_file(to.join(name)).unwrap();
        }
    }
    for (name, meta) in &saved {
        if there.get(name) != Some(meta) {
            std::fs::copy(from.join(name), to.join(name)).unwrap();
        }
    }
}

/// Later commits get the numbers of the lost ones again: by its number alone the follower would
/// be up to date, or go on from the wrong history.
#[test]
fn a_primary_that_went_back_is_not_followed_from_its_new_history() {
    let way_out = |error: StoreError, before: &str, after: &str| {
        let error = error.to_string();
        let rest = error.split(before).nth(1).expect(&error).to_owned();
        rest.split(after).next().unwrap().to_owned()
    };
    for route in ["last record lost", "log cut", "log given up", "put back"] {
        for commits_after in 1..=2 {
            let mut pair = Pair::new(small(Some((HOUR, 0))));
            let path = pair.primary().directory().to_owned();
            let backup = pair.dir.path().join("backup");
            for i in 0..5 {
                person(pair.primary(), &format!("p{i}"), i);
            }
            pair.follow();
            drop(pair.primary.take());
            copy(&path, &backup);
            // The log of these is the only place they are in.
            pair.primary = Some(Database::open(&path, &pair.res).unwrap());
            for i in 5..10 {
                person(pair.primary(), &format!("p{i}"), i);
            }
            if route == "log given up" {
                pair.primary().flush_all().unwrap();
            }
            pair.follow();
            pair.check("before");
            assert_eq!(pair.seeds, 1);
            let held = pair.follower.as_ref().unwrap().sequence();
            drop(pair.primary.take());
            let log = newest_log(&path);
            let refused = || Database::open(&path, &pair.res).err().unwrap();
            match route {
                "last record lost" => {
                    let file = std::fs::File::options().write(true).open(&log).unwrap();
                    file.set_len(log.metadata().unwrap().len() - 3).unwrap();
                }
                "log cut" => {
                    let mut bytes = std::fs::read(&log).unwrap();
                    let middle = bytes.len() / 2;
                    bytes[middle] ^= 0xff;
                    std::fs::write(&log, &bytes).unwrap();
                    let at = way_out(refused(), "truncate -s ", "`");
                    let file = std::fs::File::options().write(true).open(&log).unwrap();
                    file.set_len(at.parse().unwrap()).unwrap();
                }
                "log given up" => {
                    for file in std::fs::read_dir(&path).unwrap() {
                        let file = file.unwrap().path();
                        if file.extension().is_some_and(|x| x == "log") {
                            std::fs::remove_file(file).unwrap();
                        }
                    }
                    let empty = way_out(refused(), "empty file ", " to start");
                    std::fs::write(empty, "").unwrap();
                }
                _ => put_back(&backup, &path),
            }
            pair.primary = Some(Database::open(&path, &pair.res).unwrap());
            let when = format!("{route}, {commits_after}");
            let sequence = pair.primary().latest_sequence();
            assert!(sequence < held || route == "log given up", "{when}");
            // To the very number the follower holds, then past it.
            let write = |operations: u64| {
                let mut txn = pair.primary().begin();
                for i in 0..operations {
                    txn.put(Cf::Note, i.to_be_bytes().to_vec(), b"new".to_vec());
                }
                txn.commit().unwrap();
                pair.primary().latest_sequence()
            };
            if sequence < held {
                let own = write(1) - sequence - 1;
                let missing = held - pair.primary().latest_sequence();
                assert_eq!(write(missing - own), held, "{when}");
            }
            if commits_after == 2 {
                write(1);
            }
            assert!(
                matches!(pair.pull(1 << 20), Err(StandbyError::SeedAgain(_))),
                "{when}"
            );
            pair.follow();
            pair.check(&when);
        }
    }
}

fn copy(from: &Path, to: &Path) {
    let mut cp = std::process::Command::new("cp");
    assert!(cp.arg("-Rp").args([from, to]).status().unwrap().success());
}

/// Kept logs are deleted for room at any moment, also under a copy in progress.
#[test]
fn a_kept_log_deleted_during_a_copy_does_not_fail_it() {
    let pair = Pair::new(small(Some((HOUR, 0))));
    let (db, done) = (pair.primary(), AtomicBool::new(false));
    let archives = BTreeSet::from([db.directory().join(ARCHIVE)]);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            while !done.load(Ordering::Relaxed) {
                delete_oldest(&archives, u64::MAX);
            }
        });
        for i in 0..30 {
            person(db, &format!("p{i}"), i);
            db.flush_all().unwrap();
            person(db, &format!("p{i}"), i + 1);
            let copy = pair.dir.path().join("copy");
            let identity = db.seed(&copy);
            done.store(identity.is_err(), Ordering::Relaxed);
            identity.unwrap();
            std::fs::remove_dir_all(copy).unwrap();
        }
        done.store(true, Ordering::Relaxed);
    });
}

/// Someone promotes the old copy while the new one is being checked.
#[test]
fn a_copy_promoted_during_an_install_is_not_replaced() {
    let mut pair = Pair::new(small(None));
    pair.follow();
    let seed = pair.dir.path().join("seed");
    let identity = pair.primary().seed(&seed).unwrap();
    let files = digests(&seed).unwrap();
    let (at, res) = (pair.at(), small(None));
    MEANWHILE.set(Some(Box::new(move || {
        person(&Database::open(&at, &res).unwrap(), "mine", 1);
    })));
    let old = pair.follower.take();
    assert!(Follower::install(&seed, &identity, &files, &pair.at(), old).is_err());
    let promoted = Database::open(&pair.at(), &pair.res).unwrap();
    assert!(find(&promoted, "mine").is_some());
    // Nor one that is being promoted.
    drop(promoted);
    let mut pair = Pair::new(small(None));
    pair.follow();
    let seed = pair.dir.path().join("seed");
    let identity = pair.primary().seed(&seed).unwrap();
    let files = digests(&seed).unwrap();
    let at = pair.at();
    drop(pair.follower.take());
    MEANWHILE.set(Some(Box::new(move || {
        assert!(Follower::install(&seed, &identity, &files, &at, None).is_err());
    })));
    drop(pair.promote());
    assert!(!pair.at().join(FOLLOWING).exists());
    // Nor one that a follower holds open, in this process or another.
    let mut pair = Pair::new(small(None));
    pair.follow();
    let seed = pair.dir.path().join("seed");
    std::fs::create_dir(&seed).unwrap();
    assert!(matches!(
        Follower::install(&seed, "x", &BTreeMap::new(), &pair.at(), None),
        Err(StandbyError::Store(StoreError::Catalog(why))) if why.contains("in use")
    ));
    pair.check("still there");
}

#[test]
fn a_copy_promoted_while_a_follower_opens_it_does_not_follow() {
    let mut pair = Pair::new(small(None));
    pair.follow();
    drop(pair.follower.take());
    let (at, res) = (pair.at(), small(None));
    MEANWHILE.set(Some(Box::new(move || {
        person(&Database::open(&at, &res).unwrap(), "mine", 1);
    })));
    assert!(matches!(
        Follower::open(&pair.at(), &pair.res),
        Err(StandbyError::SeedAgain(_))
    ));
}

#[test]
fn only_a_followers_copy_is_removed() {
    let mut pair = Pair::new(small(None));
    pair.follow();
    let gone = pair.dir.path().join(".dropped-follower");
    std::fs::create_dir(&gone).unwrap();
    // Open, by someone else and by the caller.
    assert!(Follower::remove(&pair.at(), None, &gone).is_err());
    let held = pair.follower.take();
    Follower::remove(&pair.at(), held, &gone).unwrap();
    assert!(!pair.at().exists() && !gone.exists());
    pair.follow();
    drop(pair.promote());
    assert!(Follower::remove(&pair.at(), None, &gone).is_err());
    let promoted = Database::open(&pair.at(), &pair.res).unwrap();
    assert_eq!(pair.primary().latest_sequence(), promoted.latest_sequence());
}

/// Compare the whole content in stretches of `bytes`, as a standby does a little at a time.
fn agree(pair: &mut Pair, bytes: usize, meanwhile: impl Fn(&Database, i64)) -> bool {
    let mut from = Place::default();
    for i in 0.. {
        let checked = pair.primary().check_rows(&from, bytes).unwrap();
        // Commits that come after it are left for later.
        meanwhile(pair.primary(), i);
        let mut page = pair.page(usize::MAX).unwrap();
        page.up_to(checked.sequence);
        let follower = pair.follower.as_mut().unwrap();
        follower.apply(&page).unwrap();
        if !follower.agrees(&from, &checked).unwrap() {
            return false;
        }
        match checked.next {
            Some(next) => from = next,
            None => return i > 0 || bytes > 1 << 20,
        }
    }
    unreachable!()
}

#[test]
fn the_content_check_finds_any_difference_and_nothing_else() {
    let mut pair = Pair::new(small(None));
    for i in 0..200 {
        person(pair.primary(), &format!("p{i}"), i);
    }
    pair.follow();
    assert!(agree(&mut pair, usize::MAX, |_, _| {}));
    for bytes in [1, 100, 10_000] {
        assert!(agree(&mut pair, bytes, |_, _| {}));
        assert!(agree(&mut pair, bytes, |db, i| {
            person(db, "beside", i);
        }));
    }
    pair.follow();
    // One value, one row more, one less, and a row that moved to another family.
    let names: Vec<_> = pair.primary().all_family_names().collect();
    let mut found = 0;
    for name in names {
        let follower = pair.follower.as_ref().unwrap();
        let cf = follower.db.cf_handle(name).unwrap();
        let row = follower.db.iterator_cf(&cf, rocksdb::IteratorMode::End);
        let Some((key, value)) = row.map(Result::unwrap).next() else {
            continue;
        };
        found += 1;
        let more = [&*key, b"x"].concat();
        // The same bytes, told apart in another place.
        let (first, rest) = value.split_at(value.len().min(1));
        let moved = [&*key, first].concat();
        for change in 0..3 + first.len() {
            let checked = pair.primary().check_rows(&Place::default(), usize::MAX);
            let mut checked = checked.unwrap();
            let mut batch = WriteBatch::default();
            match change {
                0 => batch.put_cf(&cf, &key, [&*value, b"x"].concat()),
                1 => batch.put_cf(&cf, &more, b""),
                2 => batch.delete_cf(&cf, &key),
                _ => {
                    batch.delete_cf(&cf, &key);
                    batch.put_cf(&cf, &moved, rest);
                }
            }
            follower.db.write(batch).unwrap();
            checked.sequence = follower.sequence();
            assert!(!follower.agrees(&Place::default(), &checked).unwrap());
            let mut back = WriteBatch::default();
            back.delete_cf(&cf, &more);
            back.delete_cf(&cf, &moved);
            back.put_cf(&cf, &key, &value);
            follower.db.write(back).unwrap();
            checked.sequence = follower.sequence();
            assert!(follower.agrees(&Place::default(), &checked).unwrap());
            // At another sequence it is no answer, whatever the rows are.
            checked.sequence += 1;
            assert!(follower.agrees(&Place::default(), &checked).is_err());
        }
    }
    assert!(found > 5);
}

/// With no standby configured nothing is left on disk, and no log is kept.
#[test]
fn without_a_standby_the_store_is_as_it_was() {
    let mut pair = Pair::new(small(None));
    let mut db = pair.primary.take().unwrap();
    person(&db, "a", 1);
    commit(&db, |txn| {
        crate::vector::create_vector_index(txn, "Person", vector_index(), true)
    });
    bulk_load(&mut db, "Loaded", 10);
    db.flush_all().unwrap();
    let names = std::fs::read_dir(db.directory()).unwrap();
    for name in names.map(|file| file.unwrap().file_name()) {
        let name = name.to_string_lossy();
        assert!(!name.contains("standby") && name != ARCHIVE, "{name}");
    }
}

/// Run by the tests below in a process of its own, which they kill.
#[test]
fn a_process_to_be_killed() {
    use std::io::{stdin, BufRead};
    let Ok(told) = std::env::var("STANDBY_KILL") else {
        return;
    };
    let (role, dir) = told.split_once(' ').unwrap();
    let res = small(Some((HOUR, 0)));
    if role == "primary" {
        let db = Database::open(Path::new(dir), &res).unwrap();
        let round = db.latest_sequence();
        std::thread::scope(|scope| {
            for w in 0..6 {
                let db = &db;
                scope.spawn(move || {
                    for i in 0..i64::MAX {
                        person(db, &format!("{round}-{w}-{i}"), i % 90);
                        println!("committed {round}-{w}-{i}");
                    }
                });
            }
        });
    }
    // A page is one line: the records in hexadecimal.
    let mut follower = Follower::open(Path::new(dir), &res).unwrap();
    println!("holds {}", follower.sequence());
    for line in stdin().lock().lines() {
        let records = line.unwrap();
        let bytes = |hex: &str| {
            let digits = hex.as_bytes().chunks(2);
            digits
                .map(|two| u8::from_str_radix(std::str::from_utf8(two).unwrap(), 16).unwrap())
                .collect()
        };
        let page = LogPage {
            follows: follower.identity.clone(),
            identity: follower.identity.clone(),
            families: follower.families.clone(),
            latest: 0,
            records: records.split(' ').map(bytes).collect(),
        };
        println!("holds {}", follower.apply(&page).unwrap());
    }
}

fn spawn(role: &str, dir: &Path) -> std::process::Child {
    use std::process::{Command, Stdio};
    Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "standby::tests::a_process_to_be_killed",
            "--nocapture",
        ])
        .env("STANDBY_KILL", format!("{role} {}", dir.display()))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap()
}

#[test]
fn a_follower_killed_at_any_moment_goes_on_from_its_own_sequence() {
    use std::io::{BufRead, BufReader};
    let mut pair = Pair::new(small(Some((HOUR, 0))));
    pair.follow();
    for i in 0..600 {
        person(pair.primary(), &format!("p{}", i % 200), i);
    }
    let identity = pair.primary().standby_identity().unwrap();
    let latest = pair.primary().latest_sequence();
    let mut held = pair.follower.take().unwrap().sequence();
    let mut kills = 0;
    while held < latest {
        let mut child = spawn("follower", &pair.at());
        let mut input = child.stdin.take().unwrap();
        let mut said = BufReader::new(child.stdout.take().unwrap())
            .lines()
            .filter_map(|line| line.unwrap().split_once("holds ")?.1.parse::<u64>().ok());
        let found = said.next().unwrap();
        assert!(found >= held, "acknowledged {held}, holds {found}");
        held = found;
        // Killed a different time after each page was handed over, never waiting for the last.
        for page in 0..=kills % 4 {
            let records = pair.primary().read_log(&identity, held, 8_000).unwrap();
            if records.records.is_empty() {
                break;
            }
            let hex = |r: &Vec<u8>| r.iter().map(|b| format!("{b:02x}")).collect::<String>();
            let line: Vec<String> = records.records.iter().map(hex).collect();
            writeln!(input, "{}", line.join(" ")).unwrap();
            if page < kills % 4 {
                held = said.next().unwrap();
            }
        }
        std::thread::sleep(Duration::from_micros(kills * 137 % 4000));
        child.kill().unwrap();
        child.wait().unwrap();
        kills += 1;
        // What it holds is a moment of the primary, whole: checked in full at the end.
        let follower = Follower::open(&pair.at(), &pair.res).unwrap();
        assert!(follower.sequence() >= held);
        held = follower.sequence();
    }
    assert!(kills > 10, "{kills} kills");
    pair.follower = Some(Follower::open(&pair.at(), &pair.res).unwrap());
    pair.check("after the kills");
    let promoted = pair.promote();
    check_invariants(&promoted).unwrap();
}

#[test]
fn a_killed_primary_keeps_its_identity_and_its_follower() {
    use std::io::{BufRead, BufReader};
    let mut pair = Pair::new(small(Some((HOUR, 0))));
    pair.follow();
    let path = pair.primary().directory().to_owned();
    for round in 0..4 {
        drop(pair.primary.take());
        let mut child = spawn("primary", &path);
        let said = BufReader::new(child.stdout.take().unwrap()).lines();
        let acknowledged: Vec<String> = said
            .filter_map(|line| Some(line.unwrap().split_once("committed ")?.1.to_owned()))
            .take(150)
            .collect();
        child.kill().unwrap();
        child.wait().unwrap();
        if round == 3 {
            // As a power loss leaves it: the last record in part, never acknowledged.
            let logs = std::fs::read_dir(&path).unwrap();
            let newest = logs
                .map(|file| file.unwrap().path())
                .filter(|file| file.extension().is_some_and(|x| x == "log"))
                .max_by_key(|file| (file.metadata().unwrap().len() > 0, file.clone()))
                .unwrap();
            let file = std::fs::File::options().write(true).open(newest).unwrap();
            let len = file.metadata().unwrap().len();
            file.set_len(len - 3).unwrap();
        }
        pair.primary = Some(Database::open(&path, &pair.res).unwrap());
        person(pair.primary(), "between", round);
        pair.follow();
        pair.check(&format!("round {round}"));
        // The cut record may have been any of the last ones.
        for key in acknowledged.iter().take(if round == 3 { 100 } else { 150 }) {
            let found = find(pair.primary(), key);
            assert!(found.is_some(), "round {round}: {key} is missing");
        }
    }
    // Neither a restart nor a kill costs a copy.
    assert_eq!(pair.seeds, 1);
}

#[test]
fn a_typed_graph_is_followed_and_a_request_ledger_is_not() {
    let mut pair = Pair::new(small(None));
    drop(pair.primary.take());
    let path = pair.dir.path().join("typed");
    let mapping: GraphMapping = serde_json::from_str(
        r#"{"version":"1","nodes":[{"label":"Person","properties":["age"],
            "property_types":{"age":"integer"}}]}"#,
    )
    .unwrap();
    Database::create_typed(&path, &pair.res, &mapping).unwrap();
    pair.primary = Some(Database::open(&path, &pair.res).unwrap());
    pair.follow();
    let catalog = pair.primary().catalog().unwrap().unwrap();
    let row = BTreeMap::from([("age".to_owned(), Value::Int(3))]);
    commit(pair.primary(), |txn| {
        merge_node(txn, &catalog, "Person", "a", &row)
    });
    pair.follow();
    pair.check("typed");
    assert_eq!(pair.seeds, 1);
    let promoted = pair.promote();
    assert!(promoted.has_typed_property_format());
    assert_eq!(promoted.stats().unwrap().nodes, 1);
    let limits = crate::db::request_ledger::LedgerLimits {
        max_entries: 10,
        max_bytes: 1 << 20,
    };
    let path = pair.dir.path().join("ledger");
    let ledger = Database::create_with_request_ledger(&path, &pair.res, limits).unwrap();
    assert!(ledger.seed(&pair.dir.path().join("seed")).is_err());
}
