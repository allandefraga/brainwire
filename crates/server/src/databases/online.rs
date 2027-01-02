//! Online administration of virtual graphs and attachments (`dbms.vgraph.*`, `db.hybrid.*`,
//! docs/hybrid-graphs.md). Definitions persist in the data directory, through the same checks
//! as `vgraph create` and `hgraph attach`; credentials live in this process only. A running
//! transaction keeps the graphs it began with: changes replace the registry's `Arc`s.
use super::Databases;
use brainwire_virtual::check::SourceReport;
use brainwire_virtual::credentials::{self, Credentials};
use brainwire_virtual::duck::DuckOptions;
use brainwire_virtual::error::VirtualError;
use brainwire_virtual::graph::VirtualGraph;
use brainwire_virtual::hybrid::{self, HybridDefinition, Opener};
use brainwire_virtual::mapping::{SourceSpec, VirtualMapping};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};

type BoundCredentials = (SourceSpec, Credentials);
type Creds = Arc<RwLock<BTreeMap<String, BoundCredentials>>>;

#[derive(Default)]
pub(super) struct Online {
    /// The serving DuckDB options and the cache root, once the virtual graphs are loaded.
    serving: Option<(DuckOptions, PathBuf)>,
    /// Why a defined graph is not served (`credentials required ...` or the open error).
    failed: RwLock<BTreeMap<String, String>>,
    /// Set by `dbms.vgraph.setCredentials`; never written anywhere.
    credentials: Creds,
    /// One administrative change at a time.
    admin: Mutex<()>,
}

/// Opens `name` with its online credentials, if any. A source that needs credentials, has none
/// set and does not open (no environment fallback either) is `credentials required ...`, unless
/// the mapping is what is wrong.
fn open_graph(
    name: &str,
    mut mapping: VirtualMapping,
    credentials: &Creds,
    (options, cache_root): &(DuckOptions, PathBuf),
) -> Result<VirtualGraph, String> {
    mapping.credentials = credentials
        .read()
        .unwrap_or_else(|p| p.into_inner())
        .get(name)
        .filter(|(source, _)| source == &mapping.source)
        .map(|(_, secret)| secret.clone());
    let online = mapping.credentials.is_some();
    let needs = mapping.source.needs_credentials();
    VirtualGraph::open_with_cache(name, mapping, options, Some(cache_root)).map_err(|e| {
        if needs && !online && !matches!(e, VirtualError::Mapping(_)) {
            eprintln!("virtual graph {name}: {e}");
            credentials::required(name)
        } else {
            e.to_string()
        }
    })
}

impl Online {
    pub(super) fn configure(&mut self, options: DuckOptions, cache_root: PathBuf) {
        self.serving = Some((options, cache_root));
    }

    fn serving(&self) -> Result<&(DuckOptions, PathBuf), String> {
        self.serving
            .as_ref()
            .ok_or_else(|| "virtual graphs are not served by this process".to_string())
    }

    pub(super) fn open(&self, name: &str, mapping: VirtualMapping) -> Result<VirtualGraph, String> {
        open_graph(name, mapping, &self.credentials, self.serving()?)
    }

    pub(super) fn fail(&self, name: &str, why: String) {
        self.failed
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .insert(name.to_string(), why);
    }

    pub(super) fn failure(&self, name: &str) -> Option<String> {
        self.failed
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .get(name)
            .cloned()
    }

    fn served(&self, name: &str) {
        self.failed
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .remove(name);
    }

    fn credentials(&self, name: &str) -> Option<BoundCredentials> {
        self.credentials
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .get(name)
            .cloned()
    }

    fn set_credentials(&self, name: &str, credentials: Option<BoundCredentials>) {
        let mut all = self.credentials.write().unwrap_or_else(|p| p.into_inner());
        match credentials {
            Some(c) => all.insert(name.to_string(), c),
            None => all.remove(name),
        };
    }

    /// Forgets the credentials and failures of graphs no longer defined; returns how many.
    fn forget_undefined(&self, defined: &std::collections::BTreeSet<String>) -> u64 {
        let mut all = self.credentials.write().unwrap_or_else(|p| p.into_inner());
        let before = all.len();
        all.retain(|name, _| defined.contains(name));
        self.failed
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .retain(|name, _| defined.contains(name));
        (before - all.len()) as u64
    }

    /// How an attachment reopens a graph that failed: today's definition and credentials.
    pub(super) fn opener(&self, data_dir: &Path) -> Opener {
        let (data_dir, credentials, serving) = (
            data_dir.to_path_buf(),
            Arc::clone(&self.credentials),
            self.serving.clone(),
        );
        Arc::new(move |name: &str| {
            let serving = serving
                .as_ref()
                .ok_or("virtual graphs are not served by this process")?;
            let mapping =
                brainwire_virtual::catalog::load_one(&data_dir, name).map_err(|e| e.to_string())?;
            open_graph(name, mapping, &credentials, serving)
        })
    }
}

/// One row of `dbms.vgraph.list()`.
pub(crate) struct VgraphRow {
    pub name: String,
    pub kind: String,
    pub status: String,
    pub credentials: &'static str,
    /// SHA-256 of the stored mapping's canonical JSON; empty for an invalid definition.
    pub mapping_digest: String,
}

/// One row of `db.hybrid.status()`.
pub(crate) struct AttachmentRow {
    pub vgraph: String,
    pub status: &'static str,
    pub detail: Option<String>,
}

fn status_of(why: &str) -> &'static str {
    if why.starts_with(credentials::REQUIRED) {
        "credentials_required"
    } else {
        "failed"
    }
}

impl Databases {
    /// Virtual-graph housekeeping (docs/guides/housekeeping.md): cache snapshots and spill
    /// directories no source uses, and the credentials of graphs dropped meanwhile (by
    /// `vgraph drop` beside the server). `(routine, (items, bytes, detail))` per routine.
    pub(crate) fn sweep_virtual(&self) -> Vec<(&'static str, (u64, u64, String))> {
        let Some((options, cache_root)) = self.online.serving.as_ref() else {
            return vec![];
        };
        let (cache, cache_bytes) = brainwire_virtual::sweep_cache(cache_root);
        let (spill, spill_bytes) = options.spill.as_ref().map_or((0, 0), |(base, _)| {
            brainwire_virtual::duck::sweep_spill(base)
        });
        let credentials = {
            let _admin = self.admin();
            match brainwire_virtual::catalog::load_catalog(&self.data_dir) {
                Ok(loaded) => {
                    let defined = loaded
                        .ok
                        .iter()
                        .map(|(n, _)| n.clone())
                        .chain(loaded.invalid.iter().map(|(n, _)| n.clone()))
                        .collect();
                    self.online.forget_undefined(&defined)
                }
                Err(_) => 0,
            }
        };
        vec![
            ("vgraph_cache", (cache, cache_bytes, String::new())),
            ("vgraph_spill", (spill, spill_bytes, String::new())),
            ("vgraph_credentials", (credentials, 0, String::new())),
        ]
    }

    fn admin(&self) -> std::sync::MutexGuard<'_, ()> {
        self.online.admin.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// A query on virtual graph `name` that waits for its credentials fails with this.
    pub(crate) fn credentials_required(&self, name: &str) -> Option<String> {
        self.online
            .failure(name)
            .filter(|why| why.starts_with(credentials::REQUIRED))
    }

    /// Serves `name` from `mapping` now, or records why not; returns its status.
    fn serve(&self, name: &str, mapping: VirtualMapping) -> String {
        match self.online.open(name, mapping) {
            Ok(graph) => {
                self.virtuals
                    .write()
                    .expect("registry")
                    .insert(name.to_string(), Arc::new(graph));
                self.online.served(name);
                "ok".into()
            }
            Err(why) => {
                self.unserve(name);
                let status = status_of(&why);
                self.online.fail(name, why);
                status.into()
            }
        }
    }

    fn unserve(&self, name: &str) {
        self.virtuals.write().expect("registry").remove(name);
    }

    /// Rebuilds stored graph `graph`'s attachment from its definition and today's graphs.
    fn reload_attachment(&self, graph: &str) -> Result<(), String> {
        let loaded =
            brainwire_virtual::catalog::load_catalog(&self.data_dir).map_err(|e| e.to_string())?;
        let mappings = loaded.ok.into_iter().collect();
        let invalid = loaded.invalid.into_iter().collect();
        let opener = self.online.opener(&self.data_dir);
        let attached = self.attachment(graph, &mappings, &invalid, &opener);
        let mut hybrids = self.hybrids.write().expect("registry");
        match attached {
            Some(a) => hybrids.insert(graph.to_string(), Arc::new(a)),
            None => hybrids.remove(graph),
        };
        Ok(())
    }

    /// The stored graphs whose definition attaches `vgraph`.
    fn attached_to(&self, vgraph: &str) -> Vec<String> {
        self.names()
            .into_iter()
            .filter(|g| {
                hybrid::load(&self.data_dir, g)
                    .ok()
                    .flatten()
                    .is_some_and(|d| d.attach.iter().any(|a| a == vgraph))
            })
            .collect()
    }

    fn reload_attachments_of(&self, vgraph: &str) -> Result<(), String> {
        for graph in self.attached_to(vgraph) {
            self.reload_attachment(&graph)?;
        }
        Ok(())
    }

    /// `dbms.vgraph.create`: the CLI's checks, then stored and served (or waiting for
    /// credentials). `replace` replaces an existing definition; attached graphs pick it up.
    /// Returns the status and what the check left out ([`SourceReport::left_out`]).
    pub(crate) fn vgraph_create(
        &self,
        name: &str,
        mapping: &str,
        replace: bool,
    ) -> Result<(String, Option<String>), String> {
        let _admin = self.admin();
        let (options, _) = self.online.serving()?;
        if self.get(name).is_some() {
            return Err(format!("{name:?} is already the name of a stored graph"));
        }
        let previous = brainwire_virtual::catalog::load_one(&self.data_dir, name).ok();
        if brainwire_virtual::catalog::exists(&self.data_dir, name) && !replace {
            return Err(format!(
                "virtual graph {name:?} already exists; pass {{replace: true}} to replace it"
            ));
        }
        // The same mapping again, already served: nothing to reopen or check (a client that
        // pushes its mappings at every start would otherwise rescan its sources each time).
        if replace
            && previous.as_ref().is_some_and(|p| {
                crate::admin::normalized_mapping(name, mapping, None).is_ok_and(|m| {
                    crate::admin::mapping_digest(&m) == crate::admin::mapping_digest(p)
                })
            })
            && self.virtuals.read().expect("registry").contains_key(name)
        {
            return Ok(("unchanged".into(), None));
        }
        let source = VirtualMapping::from_json(mapping)
            .map_err(|e| e.to_string())?
            .source;
        // A replacement may never reuse a secret on another destination.
        let credentials = self
            .online
            .credentials(name)
            .filter(|(bound, _)| bound == &source);
        let (parsed, report) = crate::admin::checked_mapping(
            &self.data_dir,
            name,
            mapping,
            None,
            options,
            credentials.as_ref().map(|(_, secret)| secret),
            true,
        )?;
        if replace {
            brainwire_virtual::catalog::replace(&self.data_dir, name, &parsed)
        } else {
            brainwire_virtual::catalog::save(&self.data_dir, name, &parsed)
        }
        .map_err(|e| e.to_string())?;
        self.online.set_credentials(name, credentials);
        let detail = report.as_ref().and_then(SourceReport::left_out);
        let status = if report.is_some() {
            self.serve(name, parsed)
        } else {
            self.unserve(name);
            self.online.fail(name, credentials::required(name));
            "credentials_required".into()
        };
        self.reload_attachments_of(name)?;
        Ok((status, detail))
    }

    /// `dbms.vgraph.drop`: refused while a stored graph attaches it.
    pub(crate) fn vgraph_drop(&self, name: &str) -> Result<(), String> {
        let _admin = self.admin();
        if let Some(graph) = self.attached_to(name).first() {
            return Err(format!(
                "virtual graph {name:?} is attached to graph {graph:?}; detach it first \
                 (db.hybrid.detach)"
            ));
        }
        brainwire_virtual::catalog::remove(&self.data_dir, name).map_err(|e| e.to_string())?;
        self.unserve(name);
        self.online.served(name);
        self.online.set_credentials(name, None);
        Ok(())
    }

    /// `dbms.vgraph.list`: every defined graph, its source kind, whether it is served and
    /// whether its credentials are set (`present`), missing (`required`) or not needed (the
    /// kind takes none, or the server's environment supplies them).
    pub(crate) fn vgraph_list(&self) -> Result<Vec<VgraphRow>, String> {
        let loaded =
            brainwire_virtual::catalog::load_catalog(&self.data_dir).map_err(|e| e.to_string())?;
        let served = self.virtuals.read().expect("registry");
        let mut rows: Vec<VgraphRow> = loaded
            .ok
            .iter()
            .map(|(name, mapping)| {
                let status = if served.contains_key(name) {
                    "ok"
                } else {
                    self.online
                        .failure(name)
                        .map_or("not_loaded", |why| status_of(&why))
                };
                let credentials = if self.online.credentials(name).is_some() {
                    "present"
                } else if mapping.source.needs_credentials() && status != "ok" {
                    "required"
                } else {
                    "not_needed"
                };
                VgraphRow {
                    name: name.clone(),
                    kind: mapping.source.kind().into(),
                    status: status.into(),
                    credentials,
                    mapping_digest: crate::admin::mapping_digest(mapping),
                }
            })
            .collect();
        rows.extend(loaded.invalid.iter().map(|(name, _)| VgraphRow {
            name: name.clone(),
            kind: String::new(),
            status: "failed".into(),
            credentials: "not_needed",
            mapping_digest: String::new(),
        }));
        rows.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(rows)
    }

    /// `dbms.vgraph.show`: the stored definition, which `dbms.vgraph.create` takes back. One that
    /// is not valid is an error: a password, for one, is refused there and never shown.
    pub(crate) fn vgraph_show(&self, name: &str) -> Result<String, String> {
        brainwire_virtual::catalog::load_one(&self.data_dir, name)
            .and_then(|_| brainwire_virtual::catalog::read_raw(&self.data_dir, name))
            .map_err(|e| e.to_string())
    }

    /// `dbms.vgraph.setCredentials`: kept only once the source opens with them. Returns the
    /// status and what the check left out, as `vgraph_create`.
    pub(crate) fn vgraph_set_credentials(
        &self,
        name: &str,
        values: &BTreeMap<String, String>,
    ) -> Result<(String, Option<String>), String> {
        let _admin = self.admin();
        let serving = self.online.serving()?;
        let mapping = brainwire_virtual::catalog::load_one(&self.data_dir, name)
            .map_err(|e| e.to_string())?;
        let given = credentials::parse(mapping.source.kind(), values)?;
        credentials::check_endpoints(
            &mapping.source,
            &std::env::var("BRAINWIRE_CREDENTIAL_ENDPOINTS").unwrap_or_default(),
        )?;
        // Kept only if the source opens and checks with them (a warehouse logs in on its first
        // statement, so opening alone proves nothing).
        let report = brainwire_virtual::duck::DuckSource::open_with(
            &mapping.source,
            &serving.0,
            brainwire_virtual::warehouse::list_columns(&mapping),
            Some(&given),
        )
        .and_then(|source| brainwire_virtual::check::check_source(&mapping, &source))
        .map_err(|e| {
            // Blamed only for a login or a connection: a mapping or source error is its own.
            let why =
                if !matches!(e, VirtualError::Mapping(_)) && credentials::refused(&e.to_string()) {
                    "the credentials did not open it: "
                } else {
                    ""
                };
            format!("virtual graph {name}: {why}{e}")
        })?;
        let given = (mapping.source.clone(), given);
        let trial: Creds = Arc::new(RwLock::new(BTreeMap::from([(
            name.to_string(),
            given.clone(),
        )])));
        let graph = open_graph(name, mapping, &trial, serving)
            .map_err(|e| format!("virtual graph {name}: {e}"))?;
        self.online.set_credentials(name, Some(given));
        self.virtuals
            .write()
            .expect("registry")
            .insert(name.to_string(), Arc::new(graph));
        self.online.served(name);
        self.reload_attachments_of(name)?;
        Ok(("ok".into(), report.left_out()))
    }

    /// `db.hybrid.attach`: the CLI's checks against the live catalog, then stored and served.
    /// Replaces `graph`'s attachment set.
    pub(crate) fn hybrid_attach(
        &self,
        graph: &str,
        definition: &str,
    ) -> Result<Vec<String>, String> {
        let _admin = self.admin();
        let def = HybridDefinition::from_json(definition).map_err(|e| e.to_string())?;
        let db = self
            .get(graph)
            .ok_or_else(|| format!("database {graph:?} not found"))?;
        let catalog = db.catalog().map_err(|e| e.to_string())?;
        crate::admin::checked_attachment(&self.data_dir, &def, catalog.as_ref(), &|name, m| {
            match self.virtual_graph(name) {
                Some(served) => Ok((*served).clone()),
                None => self.online.open(name, m),
            }
        })?;
        hybrid::save(&self.data_dir, graph, &def).map_err(|e| e.to_string())?;
        self.reload_attachment(graph)?;
        Ok(def.attach)
    }

    /// `db.hybrid.detach`: removes one attached graph (and its links) from `graph`'s set.
    pub(crate) fn hybrid_detach(&self, graph: &str, vgraph: &str) -> Result<Vec<String>, String> {
        let _admin = self.admin();
        let mut def = hybrid::load(&self.data_dir, graph)
            .map_err(|e| e.to_string())?
            .ok_or_else(|| format!("graph {graph:?} has no attachment"))?;
        if !def.attach.iter().any(|a| a == vgraph) {
            return Err(format!(
                "virtual graph {vgraph:?} is not attached to {graph:?}"
            ));
        }
        def.attach.retain(|a| a != vgraph);
        def.links.retain(|l| l.graph != vgraph);
        if def.attach.is_empty() {
            hybrid::remove(&self.data_dir, graph).map_err(|e| e.to_string())?;
        } else {
            hybrid::save(&self.data_dir, graph, &def).map_err(|e| e.to_string())?;
        }
        self.reload_attachment(graph)?;
        Ok(def.attach)
    }

    /// `db.hybrid.status`: each attached graph as the server serves it now.
    pub(crate) fn hybrid_status(&self, graph: &str) -> Vec<AttachmentRow> {
        let Some(attached) = self.hybrid(graph) else {
            return vec![];
        };
        attached
            .states()
            .into_iter()
            .map(|s| {
                let (status, detail) = match s.state {
                    Ok(()) => ("ok", None),
                    Err((why, _)) => (status_of(&why), Some(crate::admin::redact_secrets(&why))),
                };
                AttachmentRow {
                    vgraph: s.graph,
                    status,
                    detail,
                }
            })
            .collect()
    }
}
