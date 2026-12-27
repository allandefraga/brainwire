//! The committed graph registry and concrete per-graph state machine.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use brainwire_core::schema::{Catalog, GraphMapping};
use brainwire_replication::{Application, Command, Reply};
use brainwire_store::db::Database;
use brainwire_store::replicated_apply::{self, ApplyLimits, Batch, Mutation};

use crate::databases::{valid_name, Databases, DROPPED};

pub(crate) fn bounded_read(path: &Path, limit: usize) -> Result<Vec<u8>, String> {
    use std::io::Read;
    let file = fs::File::open(path).map_err(|_| "cannot read cluster file")?;
    let mut bytes = Vec::new();
    file.take((limit as u64) + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| "cannot read cluster file")?;
    if bytes.len() > limit {
        return Err("cluster file exceeds limit".into());
    }
    Ok(bytes)
}

pub(super) fn durable_json(path: &Path, value: &impl serde::Serialize) -> Result<(), String> {
    use std::io::Write;
    let bytes = serde_json::to_vec(value).map_err(|_| "cannot encode cluster metadata")?;
    let temporary = path.with_extension("pending");
    let mut file = fs::OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&temporary)
        .map_err(|_| "cannot stage cluster metadata")?;
    file.write_all(&bytes)
        .map_err(|_| "cannot write cluster metadata")?;
    file.sync_all()
        .map_err(|_| "cannot sync cluster metadata")?;
    fs::rename(&temporary, path).map_err(|_| "cannot publish cluster metadata")?;
    fs::File::open(path.parent().ok_or("metadata parent missing")?)
        .and_then(|directory| directory.sync_all())
        .map_err(|_| "cannot sync metadata directory")?;
    Ok(())
}

/// The committed graphs of a voter, in its data directory.
pub(super) const REGISTRY_FILE: &str = ".brainwire-graphs.json";
/// The registry of a snapshot, beside its graphs.
const REGISTRY: &str = "graphs.json";
/// What `provision --from` loaded into this voter: a schema map for `cluster init`.
pub(super) const SEEDS: &str = ".brainwire-seeds.json";

/// In place of an ontology in the schema map: a graph that every voter already holds. The
/// digest is part of the committed command, so a voter with another copy does not take part.
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Seed {
    pub logical_sha256: String,
    pub catalog: Catalog,
}

const NO_FULLTEXT: &str = "full-text indexes are not supported on cluster graphs yet";

/// The catalog that a graph of the registry starts with, and the seed if it had rows.
fn initial(bytes: &[u8]) -> Result<(Catalog, Option<Seed>), String> {
    if let Ok(seed) = serde_json::from_slice::<Seed>(bytes) {
        return Ok((seed.catalog.clone(), Some(seed)));
    }
    let mapping: GraphMapping =
        serde_json::from_slice(bytes).map_err(|_| "invalid ontology JSON")?;
    // The catalog does not show these.
    if mapping
        .nodes
        .iter()
        .any(|spec| !spec.fulltext_fields.is_empty())
    {
        return Err(NO_FULLTEXT.into());
    }
    let catalog = Catalog::apply(&mapping, None).map_err(|_| "invalid initial ontology")?;
    Ok((catalog, None))
}

/// SHA-256 of every row of a graph, whatever files hold them.
pub(super) fn logical_digest(database: &Database) -> Result<String, String> {
    use brainwire_store::txn::Cf;
    use sha2::{Digest, Sha256};
    let families = [
        Cf::Meta,
        Cf::Node,
        Cf::Pk,
        Cf::Out,
        Cf::In,
        Cf::Lbl,
        Cf::Idx,
        Cf::Ident,
        Cf::Event,
        Cf::Acl,
        Cf::Note,
    ];
    let mut hash = Sha256::new();
    let txn = database.begin();
    for family in families {
        hash.update(family.name().as_bytes());
        txn.visit_prefix::<brainwire_store::db::StoreError>(family, &[], |key, value| {
            if family == Cf::Meta && key == b"commit/sequence" {
                return Ok(());
            }
            hash.update((key.len() as u64).to_be_bytes());
            hash.update(key);
            hash.update((value.len() as u64).to_be_bytes());
            hash.update(value);
            Ok(())
        })
        .map_err(|_| "cannot hash graph state")?;
    }
    Ok(format!("{:x}", hash.finalize()))
}

pub(super) fn sync_dir(path: &Path) -> Result<(), String> {
    fs::File::open(path)
        .and_then(|dir| dir.sync_all())
        .map_err(|e| format!("cannot sync {}: {e}", path.display()))
}

fn read_registry(path: &Path) -> Result<BTreeMap<String, Vec<u8>>, String> {
    let graphs = serde_json::from_slice(&bounded_read(path, 8 << 20)?)
        .map_err(|_| "invalid committed graph registry")?;
    validate_graphs(&graphs)?;
    Ok(graphs)
}

/// Moves the graphs of a snapshot in `from` to the data directory `root`, in place of the ones
/// there. No graph is open. Repeated after a stop, it goes on where it was.
pub(super) fn move_graphs(
    from: &Path,
    root: &Path,
) -> Result<Option<BTreeMap<String, Vec<u8>>>, String> {
    let registry = from.join(REGISTRY);
    if !registry.is_file() {
        return Ok(None);
    }
    let graphs = read_registry(&registry)?;
    let io = |e: std::io::Error| format!("cannot move the graphs of a snapshot: {e}");
    let remove = |path: &Path| match fs::remove_dir_all(path) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    };
    for name in graphs.keys() {
        let (new, now) = (from.join(name), root.join(name));
        let old = root.join(format!("{DROPPED}{name}"));
        if new.is_dir() {
            if now.exists() {
                remove(&old).map_err(io)?;
                fs::rename(&now, &old).map_err(io)?;
            }
            fs::rename(&new, &now).map_err(io)?;
        }
        remove(&old).map_err(io)?;
    }
    sync_dir(root)?;
    durable_json(&root.join(REGISTRY_FILE), &graphs)?;
    Ok(Some(graphs))
}

pub(crate) fn validate_graphs(graphs: &BTreeMap<String, Vec<u8>>) -> Result<(), String> {
    if graphs.is_empty()
        || graphs.len() > 64
        || graphs.values().map(Vec::len).sum::<usize>() > (1 << 20)
    {
        return Err("registry requires 1..64 graphs and at most 1 MiB of schemas".into());
    }
    for (name, bytes) in graphs {
        if !valid_name(name) {
            return Err("invalid graph name".into());
        }
        let (catalog, _) = initial(bytes)?;
        if catalog.has_property_types() {
            return Err("typed properties require standalone storage".into());
        }
        if catalog.node_types.iter().any(|ty| !ty.fulltext.is_empty()) {
            return Err(NO_FULLTEXT.into());
        }
        if catalog.node_types.iter().any(|ty| !ty.vector.is_empty()) {
            return Err("vector indexes are not supported on cluster graphs yet".into());
        }
    }
    Ok(())
}

pub(crate) struct GraphApplication {
    databases: Arc<Databases>,
    root: PathBuf,
    registry_path: PathBuf,
    graphs: Mutex<BTreeMap<String, Vec<u8>>>,
}

impl GraphApplication {
    pub(crate) fn open(databases: Arc<Databases>, root: &Path) -> Result<Self, String> {
        let registry_path = root.join(REGISTRY_FILE);
        let graphs = if registry_path.exists() {
            read_registry(&registry_path)?
        } else {
            BTreeMap::new()
        };
        let app = Self {
            databases,
            root: root.to_owned(),
            registry_path,
            graphs: Mutex::default(),
        };
        app.open_graphs(&graphs)?;
        *app.graphs.lock().map_err(|_| "registry lock poisoned")? = graphs;
        Ok(app)
    }

    fn open_graphs(&self, graphs: &BTreeMap<String, Vec<u8>>) -> Result<(), String> {
        // A published registry contains fully initialized stores. Pending creation
        // before publication is recovered by replay, never by guessing on disk.
        for (name, bytes) in graphs.iter() {
            let path = self.root.join(name);
            if !path.join("CURRENT").is_file() {
                return Err("committed graph store missing; restore the volume, or replace this voter with `cluster replace` on an empty one".into());
            }
            let database = self.databases.create(name)?;
            let (expected, _) = initial(bytes)?;
            if database
                .catalog()
                .map_err(|_| "cannot recover graph catalog")?
                .as_ref()
                != Some(&expected)
            {
                return Err("committed graph catalog missing or changed; refusing recovery".into());
            }
        }
        Ok(())
    }

    /// The graph that `provision --from` put here is the one the command means.
    /// Without a seed in the command, no rows may be here: another voter could hold others.
    fn check_seed(&self, name: &str, seed: Option<&Seed>) -> Result<(), String> {
        let path = self.root.join(SEEDS);
        let mut seeds = BTreeMap::<String, Seed>::new();
        if path.exists() {
            seeds = serde_json::from_slice(&bounded_read(&path, 8 << 20)?)
                .map_err(|_| "cannot read what this voter was provisioned with")?;
        }
        let here = seeds.remove(name);
        let Some(seed) = seed else {
            return match here {
                None => Ok(()),
                Some(_) => Err(format!(
                    "this voter was provisioned with a copy of graph {name:?}; initialize the \
                     cluster with the seeds file that `cluster provision --from` wrote"
                )),
            };
        };
        if here.is_none_or(|here| here.logical_sha256 != seed.logical_sha256)
            || !self.root.join(name).join("CURRENT").is_file()
        {
            return Err(format!(
                "this voter was not provisioned with the committed copy of graph {name:?}"
            ));
        }
        Ok(())
    }

    fn materialize(&self, graphs: &BTreeMap<String, Vec<u8>>) -> Result<(), String> {
        for (name, bytes) in graphs {
            let (expected, seed) = initial(bytes)?;
            self.check_seed(name, seed.as_ref())?;
            let database = self.databases.create(name)?;
            // Only a committed entry may initialize an unpublished store. Publish
            // the registry afterwards, so startup never recreates a lost graph.
            match database
                .catalog()
                .map_err(|_| "cannot inspect graph ontology")?
            {
                Some(existing) if existing != expected => {
                    return Err("unpublished graph catalog changed; refusing recovery".into());
                }
                Some(_) => {}
                None => {
                    let mapping =
                        serde_json::from_slice(bytes).map_err(|_| "invalid committed ontology")?;
                    database
                        .apply_replica_ontology(&mapping)
                        .map_err(|_| "cannot initialize committed ontology")?;
                }
            }
        }
        Ok(())
    }
}

impl Application for GraphApplication {
    fn accepts(&self, command: &Command) -> Result<(), String> {
        let schemas = match command {
            Command::Bootstrap { graphs, .. } => graphs.clone(),
            Command::CreateGraph { graph, schema, .. } => {
                BTreeMap::from([(graph.clone(), schema.clone())])
            }
            Command::Write { .. } => return Ok(()),
        };
        let graphs = self.graphs.lock().map_err(|_| "registry lock poisoned")?;
        for (name, schema) in schemas {
            if !graphs.contains_key(&name) {
                self.check_seed(&name, initial(&schema)?.1.as_ref())?;
            }
        }
        Ok(())
    }

    fn checkpoint(&self, to: &Path) -> Result<(), String> {
        let graphs = self.graphs.lock().map_err(|_| "registry lock poisoned")?;
        fs::create_dir(to).map_err(|e| format!("cannot make the snapshot: {e}"))?;
        if graphs.is_empty() {
            return Ok(());
        }
        for name in graphs.keys() {
            let database = self.databases.get(name).ok_or("committed graph not open")?;
            database
                .checkpoint(&to.join(name))
                .map_err(|e| format!("cannot make the snapshot of a graph: {e}"))?;
        }
        durable_json(&to.join(REGISTRY), &*graphs)
    }

    fn install(&self, from: &Path) -> Result<(), String> {
        let mut graphs = self.graphs.lock().map_err(|_| "registry lock poisoned")?;
        for name in graphs.keys() {
            self.databases.close(name)?;
        }
        let Some(next) = move_graphs(from, &self.root)? else {
            return if graphs.is_empty() {
                Ok(())
            } else {
                Err("the snapshot of a voter with graphs holds none".into())
            };
        };
        for name in next.keys() {
            self.databases.reopen(name)?;
        }
        self.open_graphs(&next)?;
        *graphs = next;
        Ok(())
    }

    fn apply(&self, command: &Command) -> Result<Reply, String> {
        match command {
            Command::Bootstrap {
                graphs: requested, ..
            } => {
                if validate_graphs(requested).is_err() {
                    return Ok(Reply::Conflict);
                }
                let mut graphs = self.graphs.lock().map_err(|_| "registry lock poisoned")?;
                if !graphs.is_empty() && *graphs != *requested {
                    return Ok(Reply::Conflict);
                }
                self.materialize(requested)?;
                durable_json(&self.registry_path, requested)?;
                *graphs = requested.clone();
                Ok(Reply::Initialized)
            }
            Command::CreateGraph { graph, schema, .. } => {
                let mut graphs = self.graphs.lock().map_err(|_| "registry lock poisoned")?;
                if let Some(existing) = graphs.get(graph) {
                    return Ok(if existing == schema {
                        Reply::Initialized
                    } else {
                        Reply::Conflict
                    });
                }
                let mut next = graphs.clone();
                next.insert(graph.clone(), schema.clone());
                // Only the first command can find a graph with rows in place.
                if validate_graphs(&next).is_err() || !matches!(initial(schema), Ok((_, None))) {
                    return Ok(Reply::Conflict);
                }
                self.materialize(&BTreeMap::from([(graph.clone(), schema.clone())]))?;
                durable_json(&self.registry_path, &next)?;
                *graphs = next;
                Ok(Reply::Initialized)
            }
            Command::Write {
                request_id,
                graph,
                expected_revision,
                batch,
            } => {
                let Some(database) = self.databases.get(graph) else {
                    return Ok(Reply::Conflict);
                };
                let limits = ApplyLimits {
                    max_bytes: 1 << 20,
                    ..ApplyLimits::default()
                };
                let Ok(mut batch) = Batch::from_canonical_bytes(batch, limits) else {
                    return Ok(Reply::Conflict);
                };
                if expected_revision.checked_add(1) != Some(batch.index) {
                    return Ok(Reply::Conflict);
                }
                const REQUEST_KEY: &[u8] = b"raft/command/v1";
                if batch
                    .mutations
                    .iter()
                    .any(|mutation| mutation.cf == "meta" && mutation.key == REQUEST_KEY)
                {
                    return Ok(Reply::Conflict);
                }
                // Bind the atomic graph ledger to this global command, so a
                // distinct stale request cannot masquerade as crash replay.
                batch.mutations.push(Mutation {
                    cf: "meta".into(),
                    key: REQUEST_KEY.to_vec(),
                    value: Some(request_id.as_bytes().to_vec()),
                });
                if batch.digest(limits).is_err() {
                    return Ok(Reply::Conflict);
                }
                let current = replicated_apply::applied_state(&database)
                    .map_err(|_| "invalid graph ledger")?;
                let revision = current.map_or(0, |state| state.index);
                if revision == batch.index {
                    if current.is_some_and(|state| batch.digest(limits).ok() == Some(state.digest))
                    {
                        return Ok(Reply::Applied { revision });
                    }
                    return Ok(Reply::Conflict);
                }
                if revision != *expected_revision {
                    return Ok(Reply::Conflict);
                }
                replicated_apply::apply(&database, &batch, limits)
                    .map_err(|_| "committed graph application failed")?;
                Ok(Reply::Applied {
                    revision: batch.index,
                })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use brainwire_cypher::QueryTransaction;

    fn config(root: &Path) -> Config {
        let mut config = Config::default();
        config.server.data_dir = root.into();
        config.memory.cache = crate::size::ByteSize(64 << 20);
        config.memory.memtables = crate::size::ByteSize(16 << 20);
        config
    }
    fn schema() -> Vec<u8> {
        br#"{"version":"1","nodes":[{"label":"Page","properties":["title"],"indexed_fields":["title"]}],"edges":[]}"#.to_vec()
    }
    fn typed_schema() -> Vec<u8> {
        br#"{"version":"1","nodes":[{"label":"Page","properties":["title"],"property_types":{"title":"string"}}]}"#.to_vec()
    }

    #[test]
    fn fulltext_ontology_is_refused_on_cluster_graphs() {
        let temp = tempfile::tempdir().unwrap();
        let config = config(temp.path());
        let databases = Arc::new(Databases::open_replica(&config).unwrap());
        let app = GraphApplication::open(databases.clone(), temp.path()).unwrap();
        let schema_with_fulltext = br#"{"version":"1","nodes":[{"label":"Page","properties":["title"],"fulltext_fields":["title"]}]}"#.to_vec();
        let graphs = BTreeMap::from([("search".into(), schema_with_fulltext.clone())]);
        assert_eq!(
            validate_graphs(&graphs).unwrap_err(),
            "full-text indexes are not supported on cluster graphs yet"
        );
        assert_eq!(
            app.apply(&Command::Bootstrap {
                request_id: "search".into(),
                graphs
            })
            .unwrap(),
            Reply::Conflict
        );
        assert_eq!(
            app.apply(&Command::Bootstrap {
                request_id: "ordinary".into(),
                graphs: BTreeMap::from([("ordinary".into(), schema())])
            })
            .unwrap(),
            Reply::Initialized
        );
        assert_eq!(
            app.apply(&Command::CreateGraph {
                request_id: "search".into(),
                graph: "search".into(),
                schema: schema_with_fulltext
            })
            .unwrap(),
            Reply::Conflict
        );
        assert!(!temp.path().join("search").exists());
        assert_eq!(databases.names(), vec!["ordinary"]);
    }

    #[test]
    fn typed_bootstrap_and_online_create_refuse_before_materializing() {
        let temp = tempfile::tempdir().unwrap();
        let config = config(temp.path());
        let databases = Arc::new(Databases::open_replica(&config).unwrap());
        let app = GraphApplication::open(databases.clone(), temp.path()).unwrap();
        let typed = BTreeMap::from([("typed".into(), typed_schema())]);
        assert!(validate_graphs(&typed).unwrap_err().contains("standalone"));
        assert_eq!(
            app.apply(&Command::Bootstrap {
                request_id: "typed".into(),
                graphs: typed
            })
            .unwrap(),
            Reply::Conflict
        );
        assert!(!temp.path().join("typed").exists());
        assert!(!app.registry_path.exists());

        assert_eq!(
            app.apply(&Command::Bootstrap {
                request_id: "ordinary".into(),
                graphs: BTreeMap::from([("ordinary".into(), schema())])
            })
            .unwrap(),
            Reply::Initialized
        );
        assert_eq!(
            app.apply(&Command::CreateGraph {
                request_id: "typed".into(),
                graph: "typed".into(),
                schema: typed_schema()
            })
            .unwrap(),
            Reply::Conflict
        );
        assert!(!temp.path().join("typed").exists());
        assert_eq!(databases.names(), vec!["ordinary"]);
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn replica_open_refuses_a_typed_volume_left_in_its_data_directory() {
        let temp = tempfile::tempdir().unwrap();
        let config = config(temp.path());
        let typed: GraphMapping = serde_json::from_slice(&typed_schema()).unwrap();
        Databases::create_typed(&config, "typed", &typed).unwrap();
        let error = Databases::open_replica(&config).err().unwrap();
        assert!(error.contains("standalone"), "{error}");
        let standalone = Databases::open_all(&config).unwrap();
        let database = standalone.get("typed").unwrap();
        let mut tx = QueryTransaction::begin(&database)
            .unwrap()
            .with_replicated_ids();
        tx.run(
            "CREATE (:Page {entity_id:'uncommitted', title:'valid'})",
            &BTreeMap::new(),
        )
        .unwrap();
        let result = tx.prepare_replication();
        assert!(result.err().unwrap().to_string().contains("standalone"));
        drop(tx);
        assert_eq!(database.stats().unwrap().nodes, 0);
    }
    fn write(databases: &Databases, graph: &str, request: &str) -> Command {
        let database = databases.get(graph).unwrap();
        let mut tx = QueryTransaction::begin(&database)
            .unwrap()
            .with_replicated_ids();
        tx.run(
            "MERGE (n:Page {entity_id:'p-1'}) SET n.title='committed' RETURN n",
            &BTreeMap::new(),
        )
        .unwrap();
        let prepared = tx.prepare_replication().unwrap().unwrap();
        Command::Write {
            request_id: request.into(),
            graph: graph.into(),
            expected_revision: prepared.expected_revision,
            batch: prepared.batch,
        }
    }
    #[test]
    fn graph_apply_replays_only_same_global_command_and_registry_ignores_orphans() {
        let temp = tempfile::tempdir().unwrap();
        let config = config(temp.path());
        let databases = Arc::new(Databases::open_replica(&config).unwrap());
        let app = GraphApplication::open(databases.clone(), temp.path()).unwrap();
        let bootstrap = Command::Bootstrap {
            request_id: "initial".into(),
            graphs: BTreeMap::from([("alpha".into(), schema()), ("beta".into(), schema())]),
        };
        assert_eq!(app.apply(&bootstrap).unwrap(), Reply::Initialized);
        let first = write(&databases, "alpha", "first");
        assert_eq!(app.apply(&first).unwrap(), Reply::Applied { revision: 1 });
        assert_eq!(app.apply(&first).unwrap(), Reply::Applied { revision: 1 });
        let Command::Write {
            graph,
            expected_revision,
            batch,
            ..
        } = first
        else {
            unreachable!()
        };
        let stale = Command::Write {
            request_id: "different-command".into(),
            graph,
            expected_revision,
            batch,
        };
        assert_eq!(app.apply(&stale).unwrap(), Reply::Conflict);
        assert_eq!(
            app.apply(&write(&databases, "beta", "second-graph"))
                .unwrap(),
            Reply::Applied { revision: 1 }
        );
        for name in ["alpha", "beta"] {
            brainwire_store::graph::check_invariants(&databases.get(name).unwrap()).unwrap();
        }
        databases.create("orphan").unwrap();
        drop(app);
        drop(databases);
        let databases = Arc::new(Databases::open_replica(&config).unwrap());
        let _restored = GraphApplication::open(databases.clone(), temp.path()).unwrap();
        assert_eq!(databases.names(), vec!["alpha", "beta"]);
    }
    fn voter(root: &Path) -> (Arc<Databases>, GraphApplication) {
        fs::create_dir_all(root).unwrap();
        let databases = Arc::new(Databases::open_replica(&config(root)).unwrap());
        let app = GraphApplication::open(databases.clone(), root).unwrap();
        (databases, app)
    }
    fn digest(databases: &Databases) -> String {
        logical_digest(&databases.get("pages").unwrap()).unwrap()
    }

    #[test]
    fn a_snapshot_replaces_open_graphs_and_a_stopped_move_goes_on() {
        let temp = tempfile::tempdir().unwrap();
        let bootstrap = Command::Bootstrap {
            request_id: "initial".into(),
            graphs: BTreeMap::from([("pages".into(), schema())]),
        };
        let (leader, leading) = voter(&temp.path().join("leader"));
        leading.apply(&bootstrap).unwrap();
        leading.apply(&write(&leader, "pages", "one")).unwrap();
        let (behind, following) = voter(&temp.path().join("behind"));
        following.apply(&bootstrap).unwrap();
        assert_ne!(digest(&leader), digest(&behind));

        let copy = temp.path().join("copy");
        leading.checkpoint(&copy).unwrap();
        following.install(&copy).unwrap();
        assert_eq!(digest(&leader), digest(&behind));
        // It goes on from there, as the leader does.
        let next = write(&leader, "pages", "two");
        for app in [&leading, &following] {
            assert_eq!(app.apply(&next).unwrap(), Reply::Applied { revision: 2 });
        }
        assert_eq!(digest(&leader), digest(&behind));

        // Stopped after the old graph was put aside and before the new one took its place.
        drop((behind, following));
        let root = temp.path().join("behind");
        let copy = temp.path().join("again");
        leading.checkpoint(&copy).unwrap();
        fs::rename(root.join("pages"), root.join(".dropped-pages")).unwrap();
        for _ in 0..2 {
            assert!(move_graphs(&copy, &root).unwrap().is_some());
            assert!(!root.join(".dropped-pages").exists());
        }
        let (behind, _following) = voter(&root);
        assert_eq!(digest(&leader), digest(&behind));
    }

    #[test]
    fn voters_start_from_one_standalone_graph_and_a_different_copy_is_refused() {
        use brainwire_store::db::{Resources, StoreConfig};
        let temp = tempfile::tempdir().unwrap();
        let from = temp.path().join("standalone");
        let resources = Resources::new(StoreConfig::for_tests());
        let add = |id: &str| {
            let database = Database::open(&from.join("pages"), &resources).unwrap();
            let mapping = serde_json::from_slice(&schema()).unwrap();
            database.apply_ontology(&mapping).unwrap();
            let mut tx = QueryTransaction::begin(&database).unwrap();
            let text = format!("CREATE (:Page {{entity_id:'{id}', title:'t'}})");
            tx.run(&text, &BTreeMap::new()).unwrap();
            tx.commit().unwrap();
        };
        fs::create_dir(&from).unwrap();
        add("loaded");
        let seeded = |name: &str| {
            let root = temp.path().join(name);
            fs::create_dir(&root).unwrap();
            super::super::seed(&config(&root), &from).unwrap();
            root
        };
        let (one, two, seeded_again) = (seeded("one"), seeded("two"), seeded("three"));
        add("later");
        let other = seeded("other");

        let seeds: BTreeMap<String, serde_json::Value> =
            serde_json::from_slice(&fs::read(one.join(SEEDS)).unwrap()).unwrap();
        let graphs: BTreeMap<_, _> = seeds
            .iter()
            .map(|(name, seed)| (name.clone(), serde_json::to_vec(seed).unwrap()))
            .collect();
        let bootstrap = Command::Bootstrap {
            request_id: "seeds".into(),
            graphs: graphs.clone(),
        };
        let (first, app) = voter(&one);
        assert_eq!(app.apply(&bootstrap).unwrap(), Reply::Initialized);
        // Replayed after a stop, when the graph and the registry are there.
        assert_eq!(app.apply(&bootstrap).unwrap(), Reply::Initialized);
        let (second, app_two) = voter(&two);
        assert_eq!(app_two.apply(&bootstrap).unwrap(), Reply::Initialized);
        let next = write(&first, "pages", "after");
        app.apply(&next).unwrap();
        app_two.apply(&next).unwrap();
        assert_eq!(first.get("pages").unwrap().stats().unwrap().nodes, 2);
        assert_eq!(digest(&first), digest(&second));

        // The plain ontology would hide that the copies differ. The leader refuses it before it
        // is in the log, and a voter that finds it there stops.
        let plain = BTreeMap::from([("pages".to_string(), schema())]);
        let plain = Command::Bootstrap {
            request_id: "plain".into(),
            graphs: plain,
        };
        let late = voter(&seeded_again).1;
        assert!(late.accepts(&bootstrap).is_ok());
        for refused in [late.accepts(&plain), late.apply(&plain).map(|_| ())] {
            assert!(refused.unwrap_err().contains("seeds file"));
        }

        // No reply that differs from the other voters: this one stops.
        for root in [other, temp.path().join("empty")] {
            let refused = voter(&root).1.apply(&bootstrap).unwrap_err();
            assert!(refused.contains("not provisioned"), "{refused}");
        }
        let (_, app) = voter(&temp.path().join("late"));
        let create = Command::CreateGraph {
            request_id: "seed".into(),
            graph: "pages".into(),
            schema: graphs["pages"].clone(),
        };
        assert_eq!(app.apply(&create).unwrap(), Reply::Conflict);
    }

    #[test]
    fn missing_acknowledged_store_is_refused_and_unpublished_creation_replays() {
        let temp = tempfile::tempdir().unwrap();
        let config = config(temp.path());
        let databases = Arc::new(Databases::open_replica(&config).unwrap());
        let app = GraphApplication::open(databases.clone(), temp.path()).unwrap();
        let schemas = BTreeMap::from([("pages".into(), schema())]);
        // Physical initialization can finish before registry publication; a
        // committed Bootstrap replay safely adopts that unpublished directory.
        app.materialize(&schemas).unwrap();
        drop(app);
        drop(databases);
        let databases = Arc::new(Databases::open_replica(&config).unwrap());
        let app = GraphApplication::open(databases.clone(), temp.path()).unwrap();
        assert!(databases.names().is_empty());
        app.apply(&Command::Bootstrap {
            request_id: "initialize".into(),
            graphs: schemas,
        })
        .unwrap();
        app.apply(&write(&databases, "pages", "acked-write"))
            .unwrap();
        drop(app);
        drop(databases);
        std::fs::remove_dir_all(temp.path().join("pages")).unwrap();
        let databases = Arc::new(Databases::open_replica(&config).unwrap());
        assert!(GraphApplication::open(databases, temp.path()).is_err());
        assert!(!temp.path().join("pages").exists());
    }
    #[test]
    fn conflicting_unpublished_catalog_cannot_publish_a_registry() {
        for create_graph in [false, true] {
            let temp = tempfile::tempdir().unwrap();
            let config = config(temp.path());
            let databases = Arc::new(Databases::open_replica(&config).unwrap());
            let app = GraphApplication::open(databases.clone(), temp.path()).unwrap();
            if create_graph {
                app.apply(&Command::Bootstrap {
                    request_id: "initialize".into(),
                    graphs: BTreeMap::from([("initial".into(), schema())]),
                })
                .unwrap();
            }
            let registry_before = fs::read(&app.registry_path).ok();
            let conflicting: GraphMapping = serde_json::from_slice(
                br#"{"version":"1","nodes":[{"label":"Other","properties":[]}],"edges":[]}"#,
            )
            .unwrap();
            let original = databases
                .create("pages")
                .unwrap()
                .apply_replica_ontology(&conflicting)
                .unwrap();
            drop(app);
            drop(databases);

            // Recovery must not adopt an orphan initialized with another schema.
            let databases = Arc::new(Databases::open_replica(&config).unwrap());
            let app = GraphApplication::open(databases.clone(), temp.path()).unwrap();
            let command = if create_graph {
                Command::CreateGraph {
                    request_id: "create".into(),
                    graph: "pages".into(),
                    schema: schema(),
                }
            } else {
                Command::Bootstrap {
                    request_id: "initialize".into(),
                    graphs: BTreeMap::from([("pages".into(), schema())]),
                }
            };
            assert!(app.apply(&command).is_err(), "create_graph={create_graph}");
            assert_eq!(fs::read(&app.registry_path).ok(), registry_before);
            assert!(!app.graphs.lock().unwrap().contains_key("pages"));
            assert_eq!(
                databases.get("pages").unwrap().catalog().unwrap(),
                Some(original)
            );
            drop(app);
            drop(databases);
            let databases = Arc::new(Databases::open_replica(&config).unwrap());
            GraphApplication::open(databases.clone(), temp.path()).unwrap();
            assert_eq!(
                databases.names(),
                if create_graph {
                    vec!["initial"]
                } else {
                    vec![]
                }
            );
        }
    }
    #[test]
    fn matching_unpublished_catalog_allows_create_graph_replay() {
        let temp = tempfile::tempdir().unwrap();
        let config = config(temp.path());
        let databases = Arc::new(Databases::open_replica(&config).unwrap());
        let app = GraphApplication::open(databases.clone(), temp.path()).unwrap();
        app.apply(&Command::Bootstrap {
            request_id: "initialize".into(),
            graphs: BTreeMap::from([("initial".into(), schema())]),
        })
        .unwrap();
        app.materialize(&BTreeMap::from([("pages".into(), schema())]))
            .unwrap();
        drop(app);
        drop(databases);

        let databases = Arc::new(Databases::open_replica(&config).unwrap());
        let app = GraphApplication::open(databases.clone(), temp.path()).unwrap();
        assert!(databases.get("pages").is_none());
        let command = Command::CreateGraph {
            request_id: "create".into(),
            graph: "pages".into(),
            schema: schema(),
        };
        assert_eq!(app.apply(&command).unwrap(), Reply::Initialized);
        assert_eq!(app.apply(&command).unwrap(), Reply::Initialized);
        drop(app);
        drop(databases);

        let databases = Arc::new(Databases::open_replica(&config).unwrap());
        GraphApplication::open(databases.clone(), temp.path()).unwrap();
        assert_eq!(databases.names(), vec!["initial", "pages"]);
    }
    #[test]
    fn invalid_schema_or_batch_is_a_deterministic_rejection() {
        let temp = tempfile::tempdir().unwrap();
        let databases = Arc::new(Databases::open_replica(&config(temp.path())).unwrap());
        let app = GraphApplication::open(databases, temp.path()).unwrap();
        assert_eq!(
            app.apply(&Command::Bootstrap {
                request_id: "bad".into(),
                graphs: BTreeMap::from([("../escape".into(), schema())])
            })
            .unwrap(),
            Reply::Conflict
        );
        assert_eq!(
            app.apply(&Command::Write {
                request_id: "bad".into(),
                graph: "absent".into(),
                expected_revision: 0,
                batch: vec![1]
            })
            .unwrap(),
            Reply::Conflict
        );
        assert!(!temp.path().join(REGISTRY_FILE).exists());
    }
}
