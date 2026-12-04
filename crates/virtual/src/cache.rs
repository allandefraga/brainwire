//! The local sorted cache of a virtual graph (docs §13): the mapped columns of every table in one
//! DuckDB file, node tables sorted by key and each edge table twice (by source, by target), in
//! 4,096-row groups whose min/max let DuckDB's join filters skip most of a table.
//!
//! A transaction reads a generation only when it was built from exactly the snapshot the
//! transaction reads (its `cache_token`); otherwise it reads the source and a rebuild for its
//! token is requested. One build runs per graph at a time; a request during a build is kept
//! (the latest only) and runs after it.
use crate::duck::{open_build, quote, DuckOptions, DuckSource, SourceTxn};
use crate::error::VirtualError;
use crate::mapping::VirtualMapping;
use crate::sql::quote_ident as ident;
use crate::translate::{cache_edge_table, cache_node_table};
use duckdb::Connection;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

/// One built cache file, attached read-only to the serving instance as `alias`. Dropped when it
/// is neither current nor held by a transaction: then it is detached and its file deleted.
pub struct Generation {
    pub(crate) alias: String,
    token: String,
    file: PathBuf,
    serving: Arc<Mutex<Connection>>,
}

impl Drop for Generation {
    fn drop(&mut self) {
        let detached = match self.serving.lock() {
            Ok(c) => c
                .execute_batch(&format!("DETACH {}", self.alias))
                .map_err(|e| e.to_string()),
            Err(_) => Err("serving connection poisoned".into()),
        };
        match detached {
            Ok(()) => {
                let _ = std::fs::remove_file(&self.file);
            }
            // Left on disk: startup deletes every cache file.
            Err(e) => eprintln!("virtual graph cache {}: detach failed: {e}", self.alias),
        }
    }
}

struct Request {
    token: String,
    snapshot: Option<u64>,
    pins: Vec<String>,
}

#[derive(Default)]
struct State {
    current: Option<Arc<Generation>>,
    /// The token being built.
    building: Option<String>,
    /// The latest request made during a build.
    pending: Option<Request>,
    generations: u64,
}

struct Shared {
    graph: String,
    dir: PathBuf,
    mapping: VirtualMapping,
    options: DuckOptions,
    serving: Arc<Mutex<Connection>>,
    state: Mutex<State>,
}

pub(crate) struct Cache(Arc<Shared>);

impl Cache {
    /// The cache of `graph` under `root/<graph>`, emptied first (the cache is derived data).
    pub fn new(
        graph: &str,
        root: &Path,
        mapping: &VirtualMapping,
        options: &DuckOptions,
        source: &DuckSource,
    ) -> Result<Self, VirtualError> {
        let dir = root.join(graph);
        crate::discovery::private_dir(&dir)
            .map_err(|e| VirtualError::Source(format!("cache {}: {e}", dir.display())))?;
        Ok(Self(Arc::new(Shared {
            graph: graph.into(),
            dir,
            mapping: mapping.clone(),
            options: options.clone(),
            serving: Arc::new(Mutex::new(source.connection()?)),
            state: Mutex::default(),
        })))
    }

    /// The ready generation when it was built from exactly what `txn` reads; otherwise `None`
    /// (the transaction reads the source) and a build for `txn`'s snapshot is requested.
    pub fn lookup(&self, txn: &SourceTxn) -> Option<Arc<Generation>> {
        let token = txn.cache_token();
        let mut st = self.0.state.lock().ok()?;
        if let Some(g) = st.current.as_ref().filter(|g| g.token == token) {
            return Some(Arc::clone(g));
        }
        if st.building.as_ref() == Some(&token) {
            st.pending = None;
            return None;
        }
        let request = Request {
            token: token.clone(),
            snapshot: txn.snapshot(),
            pins: txn.pins().to_vec(),
        };
        if st.building.is_some() {
            st.pending = Some(request);
        } else {
            st.building = Some(token);
            let shared = Arc::clone(&self.0);
            std::thread::spawn(move || run(&shared, request));
        }
        None
    }
}

/// Builds `request`, then whatever was requested meanwhile, until nothing is pending. A failure
/// is logged and leaves reads on the source; the next request retries.
fn run(shared: &Shared, mut request: Request) {
    loop {
        let id = match shared.state.lock() {
            Ok(mut st) => {
                st.generations += 1;
                st.generations
            }
            Err(_) => return,
        };
        let built = build(shared, &request, id);
        let Ok(mut st) = shared.state.lock() else {
            return;
        };
        let old = match built {
            Ok(g) => st.current.replace(Arc::new(g)),
            Err(e) => {
                eprintln!(
                    "virtual graph '{}': cache build failed, reading the source: {e}",
                    shared.graph
                );
                None
            }
        };
        let next = st
            .pending
            .take()
            .filter(|r| st.current.as_ref().is_none_or(|g| g.token != r.token));
        st.building = next.as_ref().map(|r| r.token.clone());
        drop(st);
        // Detached here unless a transaction still holds it.
        drop(old);
        match next {
            Some(r) => request = r,
            None => return,
        }
    }
}

/// `a.b.c` quoted per part, as a mapped table is named.
fn table(s: &str) -> String {
    s.split('.').map(ident).collect::<Vec<_>>().join(".")
}

/// Each cache table: its name, the mapped source table, the columns copied and the sort order.
fn copies(m: &VirtualMapping) -> Vec<(String, &str, Vec<&String>, &[String])> {
    fn distinct<'a>(cols: impl IntoIterator<Item = &'a String>) -> Vec<&'a String> {
        let mut out: Vec<&String> = vec![];
        for c in cols {
            if !out.contains(&c) {
                out.push(c);
            }
        }
        out
    }
    let mut out = vec![];
    for v in &m.nodes {
        let acl = v.acl.iter().flat_map(|a| {
            [
                Some(&a.allow),
                a.deny.as_ref(),
                a.connector_ids.as_ref(),
                a.source_table.as_ref(),
                a.sources.as_ref(),
                a.document_id.as_ref(),
            ]
            .into_iter()
            .flatten()
        });
        let cols = distinct(v.key.iter().chain(v.properties.values()).chain(acl));
        out.push((
            cache_node_table(&v.table),
            v.table.as_str(),
            cols,
            &v.key[..],
        ));
    }
    for e in &m.edges {
        let cols = distinct(
            e.key
                .iter()
                .chain(&e.source.columns)
                .chain(&e.target.columns)
                .chain(e.properties.values()),
        );
        out.push((
            cache_edge_table(e, false),
            e.table.as_str(),
            cols.clone(),
            &e.source.columns[..],
        ));
        out.push((
            cache_edge_table(e, true),
            e.table.as_str(),
            cols,
            &e.target.columns[..],
        ));
    }
    out
}

const BUILD: &str = "bwcache_build";

/// One generation: a separate in-memory instance (the serving instance of a DuckDB file is
/// read-only) reads the source at the request's snapshot into a temp file, checkpoints and
/// closes it; the file is renamed into place and attached read-only to the serving instance.
fn build(shared: &Shared, request: &Request, id: u64) -> Result<Generation, VirtualError> {
    let alias = format!("bwcache_{id}");
    let tmp = shared.dir.join(format!("{alias}.tmp"));
    let file = shared.dir.join(format!("{alias}.duckdb"));
    let cleanup = || {
        let _ = std::fs::remove_file(&tmp);
        let _ = std::fs::remove_file(shared.dir.join(format!("{alias}.tmp.wal")));
    };
    let result = (|| {
        let (conn, spill) = open_build(&shared.mapping.source, &shared.options, request.snapshot)?;
        // A `files` source reads the same Delta versions and Parquet files as the transaction.
        let mut sql = request.pins.concat();
        sql += &format!(
            "ATTACH {} AS {BUILD} (ROW_GROUP_SIZE 4096);",
            quote(&tmp.to_string_lossy())
        );
        for (name, source, cols, order) in copies(&shared.mapping) {
            let cols: Vec<String> = cols.iter().map(|c| ident(c)).collect();
            let order: Vec<String> = order.iter().map(|c| ident(c)).collect();
            sql += &format!(
                "CREATE TABLE {BUILD}.main.{} AS SELECT {} FROM {} ORDER BY {};",
                ident(&name),
                cols.join(", "),
                table(source),
                order.join(", ")
            );
        }
        sql += &format!("CHECKPOINT {BUILD}; DETACH {BUILD};");
        conn.execute_batch(&sql)
            .map_err(|e| VirtualError::Source(e.to_string()))?;
        drop(conn);
        drop(spill);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600))
                .map_err(|e| VirtualError::Source(e.to_string()))?;
        }
        std::fs::rename(&tmp, &file).map_err(|e| VirtualError::Source(e.to_string()))?;
        let attached = shared
            .serving
            .lock()
            .map_err(|_| VirtualError::Source("serving connection poisoned".into()))?
            .execute_batch(&format!(
                "ATTACH {} AS {alias} (READ_ONLY);",
                quote(&file.to_string_lossy())
            ));
        if let Err(e) = attached {
            let _ = std::fs::remove_file(&file);
            return Err(VirtualError::Source(e.to_string()));
        }
        Ok(())
    })();
    cleanup();
    result?;
    Ok(Generation {
        alias,
        token: request.token.clone(),
        file,
        serving: Arc::clone(&shared.serving),
    })
}
