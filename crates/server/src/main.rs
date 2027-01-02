//! Brainwire configuration, synthetic observatory and embedded Cypher CLI.

#[macro_use(eprintln)]
extern crate brainwire_core;

mod acl_verify;
mod admin;
mod auth_setup;
mod availability;
mod bulk_session;
mod client_auth;
mod cluster;
mod config;
mod credentials;
mod cypher;
mod databases;
mod disk_reserve;
mod engine;
mod housekeeping;
#[cfg(feature = "virtual-duckdb-engine")]
mod materialize;
mod memory_pressure;
mod metrics;
mod probe;
mod process_memory;
mod remote;
mod remote_graph;
mod remote_indexes;
mod remote_memory;
mod serve;
mod size;
mod standby;
mod status;
mod temporal_pack;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use availability::Mode;
use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(name = "brainwire", version, about = "Brainwire graph database")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Create private admin and health service credentials for one graph.
    Auth {
        #[command(subcommand)]
        command: AuthCommands,
    },
    /// Check whether a local Bolt server accepts sessions and queries.
    Probe {
        /// Bolt listen address to check from this machine or container.
        #[arg(long, default_value = "127.0.0.1:7687")]
        address: String,
        /// Live checks a Bolt session; ready also runs a read-only query.
        #[arg(long, value_enum, default_value_t = probe::Mode::Ready)]
        mode: probe::Mode,
        /// Total deadline for connection and probe exchange in milliseconds.
        #[arg(long, default_value_t = 2000)]
        timeout_ms: u64,
        /// Say, as a proxy does, that this connection is its own. Needed when the server takes
        /// this machine for a proxy (`server.proxy_protocol_from`).
        #[arg(long)]
        proxy_protocol: bool,
    },
    /// Serve named durable databases over Bolt/Cypher.
    Serve {
        #[command(flatten)]
        files: ModeFiles,
        /// Config file; otherwise uses ./brainwire.toml. Environment overrides it.
        #[arg(long)]
        config: Option<PathBuf>,
        /// Allow unauthenticated non-loopback serving on isolated development networks only.
        #[arg(long)]
        allow_unauthenticated_remote: bool,
        /// Do not start when the data directory has no default graph, instead of creating an
        /// empty one: for a server that already holds data.
        #[arg(long, conflicts_with = "cluster_config")]
        refuse_empty: bool,
    },
    /// What this server is, whether it is healthy, who leads, how far behind the others are, and
    /// what to do when something is wrong. Fails unless all is well.
    Status {
        /// Config file of the server; otherwise uses ./brainwire.toml. Environment overrides it.
        #[arg(long)]
        config: Option<PathBuf>,
        #[command(flatten)]
        files: ModeFiles,
        #[arg(long)]
        json: bool,
    },
    /// Look at an experimental standby, or make it the primary.
    Standby {
        #[command(subcommand)]
        command: StandbyCommands,
    },
    /// Administer an authenticated private consensus endpoint.
    Cluster {
        /// Its configuration as a file; otherwise the BRAINWIRE_AVAILABILITY_* and
        /// BRAINWIRE_QUORUM_* variables, or the config file.
        #[arg(long)]
        cluster_config: Option<PathBuf>,
        /// Config file of the server; otherwise uses ./brainwire.toml. Environment overrides it.
        #[arg(long, global = true)]
        config: Option<PathBuf>,
        #[command(subcommand)]
        command: ClusterCommands,
    },
    /// Execute one atomic query against an embedded local store (exclusive access).
    #[command(
        long_about = "Execute one atomic Cypher query against an embedded local store. Cannot attach to an already-open server database. Output is JSON {fields, rows}; nodes use {type: node, id, label, properties}, including entity_id. Ontology is applied separately before the query. memory.query bounds conservative per-RUN allocation accounting, not process RSS; output errors may follow committed writes."
    )]
    Cypher {
        /// Directory holding the local database; RocksDB requires exclusive access.
        #[arg(long)]
        database: PathBuf,
        /// One query in the supported Cypher subset.
        #[arg(long)]
        query: String,
        /// Graph-mapping JSON used to initialize or update the ontology.
        #[arg(long)]
        ontology: Option<PathBuf>,
        /// JSON object of named parameters; integers must fit signed i64.
        #[arg(long, conflicts_with = "params_file")]
        params: Option<String>,
        /// File containing the same JSON object of named parameters as --params.
        #[arg(long, value_name = "JSON_FILE")]
        params_file: Option<PathBuf>,
        /// Config file; otherwise uses ./brainwire.toml. Environment overrides it.
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// Open the synthetic observatory, local overview or read-only server snapshot.
    Shell {
        /// Use the bounded synthetic demo fixture.
        #[arg(long, conflicts_with = "overview")]
        demo: bool,
        /// Inspect every named local graph (requires exclusive database access).
        #[arg(long, conflicts_with = "demo")]
        overview: bool,
        /// Fetch a read-only server snapshot over Bolt (IP:PORT).
        #[arg(long, conflicts_with_all = ["demo", "overview", "config", "estimated"], requires = "graph")]
        connect: Option<String>,
        /// Total connection/fetch deadline in milliseconds (1..10000).
        #[arg(long, requires = "connect", default_value_t = 3000)]
        timeout_ms: u64,
        /// Config file for --overview; otherwise uses ./brainwire.toml.
        #[arg(long, requires = "overview")]
        config: Option<PathBuf>,
        /// Named graph for --overview or --connect; required with --connect.
        #[arg(long)]
        graph: Option<String>,
        /// Source node type for the bounded connected Graph preview.
        #[arg(long, requires = "connect")]
        node_label: Option<String>,
        /// Source entity identity for the connected Graph preview (not a Cypher expression).
        #[arg(long, requires = "connect")]
        entity_id: Option<String>,
        /// Outgoing relationship type for the connected Graph preview.
        #[arg(long, requires = "connect")]
        edge_type: Option<String>,
        /// Target node type for the connected Graph preview.
        #[arg(long, requires = "connect")]
        target_label: Option<String>,
        /// Use quick RocksDB key-count estimates instead of full scans.
        #[arg(long, requires = "overview")]
        estimated: bool,
        /// Interface language: en (default) or pt-BR.
        #[arg(long, default_value = "en")]
        lang: String,
        /// Disable animations (the current demo uses a static layout).
        #[arg(long)]
        no_anim: bool,
        /// Render one plain-text frame without a terminal.
        #[arg(long)]
        snapshot: bool,
        /// Initial view; defaults to workspace with --connect, otherwise graph.
        #[arg(long)]
        view: Option<String>,
        /// Snapshot columns (80..240).
        #[arg(long, default_value_t = 160)]
        width: u16,
        /// Snapshot rows (24..80).
        #[arg(long, default_value_t = 48)]
        height: u16,
    },
    /// Manage named local databases (requires exclusive access to each store).
    Db {
        #[command(subcommand)]
        command: DbCommands,
    },
    /// Manage read-only virtual graphs defined over DuckDB or DuckLake (needs no store access).
    Vgraph {
        #[command(subcommand)]
        command: VgraphCommands,
    },
    /// Attach a virtual graph to a stored graph (a hybrid graph); stop the server first.
    Hgraph {
        #[command(subcommand)]
        command: HgraphCommands,
    },
    /// Test what a restricted login reads (stop the server first).
    Acl {
        #[command(subcommand)]
        command: AclCommands,
    },
    /// Inspect or create the config file.
    Config {
        #[command(subcommand)]
        command: ConfigCommands,
    },
}

/// The older way to set `availability.mode`: a file of its own for each mode.
#[derive(clap::Args)]
struct ModeFiles {
    /// Be one of three voters, configured by this file and not by variables.
    #[arg(long)]
    cluster_config: Option<PathBuf>,
    /// Experimental: keep a copy of every graph on a second server, or be that server, configured
    /// by this file and not by variables.
    #[arg(long, conflicts_with = "cluster_config")]
    standby_config: Option<PathBuf>,
}

impl ModeFiles {
    fn chosen(&self) -> Option<(Mode, &Path)> {
        let cluster = self.cluster_config.as_deref().map(|p| (Mode::Quorum, p));
        cluster.or(self.standby_config.as_deref().map(|p| (Mode::Standby, p)))
    }
}

#[derive(Subcommand)]
enum AuthCommands {
    /// Initialize a new private directory; never overwrites credentials.
    Init {
        #[arg(long)]
        directory: PathBuf,
        /// The graph to grant, or `prefix*` for every graph whose name begins so, also those
        /// made later. With a prefix the health login reads the graph `default` alone.
        #[arg(long, default_value = "default")]
        graph: String,
    },
}

#[derive(Subcommand)]
enum StandbyCommands {
    /// What the server on this data directory last said of the link and of each copy. Fails when
    /// it is not running or not connected.
    Status {
        /// Config file of that server; otherwise uses ./brainwire.toml.
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long)]
        json: bool,
    },
    /// Make this standby the primary; its server must be stopped. Refuses while the old primary
    /// answers, or when a copy cannot be served as it is.
    Promote {
        /// Config file of that server; otherwise uses ./brainwire.toml.
        #[arg(long)]
        config: Option<PathBuf>,
        /// Its standby configuration as a file, of either role; otherwise the
        /// BRAINWIRE_AVAILABILITY_* and BRAINWIRE_STANDBY_* variables, or the config file.
        #[arg(long)]
        standby_config: Option<PathBuf>,
        /// Promote in spite of the problems found. The old primary has to be off: what it wrote
        /// after the last copied position is lost.
        #[arg(long)]
        force: bool,
    },
}

#[derive(Subcommand)]
enum ClusterCommands {
    /// Probe this local Raft member; readiness requires leader and quorum read barrier.
    Probe {
        #[arg(long, default_value = "readiness", value_parser = ["liveness", "readiness"])]
        kind: String,
    },
    /// Sample all three peers; diagnostics do not prove quorum or write/read readiness.
    Inspect,
    /// Inspect leader, membership and durable progress.
    Status,
    /// Provision one new voter once, before cluster initialization; never reuse lost IDs.
    Provision {
        /// Data directory of a stopped standalone server: the voter starts with its graphs.
        /// Give every voter the same one, then `init` with the schema file this names.
        #[arg(long)]
        from: Option<PathBuf>,
    },
    /// Rebuild this voter, which lost its disk, from the leader. Its data directory is empty,
    /// it does not run, and both other voters do.
    Replace,
    /// Audit committed graphs offline after stopping every replica.
    Audit,
    /// Initialize the configured three voters, then commit initial graph schemas.
    Init {
        #[arg(long)]
        schemas: PathBuf,
        #[arg(long)]
        request_id: Option<String>,
    },
    /// Commit one new named graph and its initial ontology.
    Create {
        #[arg(long)]
        graph: String,
        #[arg(long)]
        ontology: PathBuf,
        #[arg(long)]
        request_id: Option<String>,
    },
    /// Apply an ontology to a graph on all voters, as `db apply-ontology` does on a standalone server.
    Ontology {
        #[arg(long)]
        graph: String,
        #[arg(long)]
        ontology: PathBuf,
        #[arg(long)]
        request_id: Option<String>,
    },
    /// Inspect the durable outcome key reported by an uncertain Bolt commit.
    Request {
        #[arg(long)]
        id: String,
    },
}

#[derive(Subcommand)]
enum VgraphCommands {
    /// Validate a mapping against its source and store it as a virtual graph.
    Create {
        name: String,
        /// Mapping JSON, or with --ddl the companion JSON (version, source, governed, acl).
        #[arg(long)]
        mapping: PathBuf,
        /// SQL/PGQ `CREATE PROPERTY GRAPH` file; --mapping is then its companion.
        #[arg(long)]
        ddl: Option<PathBuf>,
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// Print a proposed mapping for a source, with the reason for each key and relationship.
    /// Nothing is created: review it and give it to `vgraph create`.
    Draft {
        /// A DuckDB file, a DuckLake catalog (`ducklake:<catalog>`), or a JSON file that holds a
        /// mapping's `source` object.
        source: String,
        /// The DuckLake's data directory, when the catalog does not record it.
        #[arg(long)]
        data_path: Option<String>,
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// List the defined virtual graphs (source kind, governed, cache) without opening any source.
    List {
        #[arg(long)]
        json: bool,
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// Print a virtual graph's stored mapping and the status of its source.
    Show {
        name: String,
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// Open each source and print its row counts, or the reason it cannot be opened.
    Status {
        name: Option<String>,
        #[arg(long)]
        json: bool,
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// Remove a virtual graph definition; the source data is untouched.
    Drop {
        name: String,
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// Copy a virtual graph into a stored graph (offline); later runs write only what changed.
    Materialize {
        name: String,
        /// The stored graph to write; created with the virtual graph's ontology if missing.
        #[arg(long)]
        into: String,
        /// Rewrite every row and reconcile the mapped labels and relationship types: delete
        /// stored nodes and `edge_key` relationships of mapped types that the source lacks.
        #[arg(long)]
        full: bool,
        /// Rows per store transaction (1 to 100000).
        #[arg(long, default_value_t = 2000)]
        batch_size: usize,
        /// Load a first run through store transactions instead of the bulk loader.
        #[arg(long)]
        no_bulk: bool,
        /// Memory budget of the bulk loader's buffers and key maps (for example 512MiB).
        #[arg(long, default_value = "1GiB")]
        bulk_memory: crate::size::ByteSize,
        /// Hash every source row instead of reading a DuckLake change feed or skipping
        /// unchanged DuckDB files.
        #[arg(long)]
        no_feed: bool,
        #[arg(long)]
        config: Option<PathBuf>,
    },
}

#[derive(Subcommand)]
enum HgraphCommands {
    /// Validate a hybrid definition and store it for the stored graph `name`.
    Attach {
        name: String,
        #[arg(long)]
        definition: PathBuf,
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// Print the stored definition and whether the attached source opens.
    Status {
        name: String,
        #[arg(long)]
        json: bool,
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// Remove the attachment; both graphs are untouched.
    Detach {
        name: String,
        #[arg(long)]
        config: Option<PathBuf>,
    },
}

#[derive(Subcommand)]
enum AclCommands {
    /// Ask queries as a login, and again on a copy of the graph without what that login may not
    /// see: the answers have to be the same. A test, not a proof.
    #[command(
        long_about = "Ask queries as a login of server.auth_file, and again on a copy of the graph from which everything hidden from that login was deleted: the answers have to be the same. A test of the queries asked, not a proof for the others. The graph is only read; the copies are made in the data directory with hard links and removed at the end. Values are never printed.\n\nExit code: 0 every answer that can be compared is the same and at least one query depends on hidden data; 1 the test could not run; 3 an answer differs; 4 no query depends on hidden data, so nothing was tested."
    )]
    Verify {
        name: String,
        /// The login to test: the `id` of a principal in the policy file.
        #[arg(long = "as", value_name = "LOGIN")]
        login: String,
        /// For a login with visibility_delegate: a JSON file with the visibility of one caller,
        /// as the application sends it in brainwire_visibility.
        #[arg(long, value_name = "FILE")]
        visibility: Option<PathBuf>,
        /// Cypher queries that only read, separated by `;`. Without it, some made from the schema.
        #[arg(long, value_name = "FILE")]
        queries: Option<PathBuf>,
        #[arg(long)]
        json: bool,
        #[arg(long)]
        config: Option<PathBuf>,
    },
}

#[derive(Subcommand)]
enum ConfigCommands {
    /// Write a config file with every key at its default.
    Init {
        /// Where to write the file.
        #[arg(long, default_value = "brainwire.toml")]
        path: PathBuf,
        /// Overwrite the file if it already exists.
        #[arg(long)]
        force: bool,
    },
    /// Print the effective config: each key's value and where it came from.
    Show {
        /// Config file to load. Defaults to ./brainwire.toml if it exists.
        #[arg(long)]
        config: Option<PathBuf>,
    },
}

#[derive(Subcommand)]
enum DbCommands {
    /// List databases in the configured data directory.
    List {
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// Summarize every named graph, including exact node and relationship counts.
    Overview {
        /// Emit one JSON document for the backoffice.
        #[arg(long)]
        json: bool,
        /// Use quick RocksDB key-count estimates instead of full scans.
        #[arg(long)]
        estimated: bool,
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// Audit graph and ready scalar-index consistency (full offline scan).
    Check {
        name: String,
        #[arg(long)]
        json: bool,
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// Count persisted nodes and relationships (scans the database).
    Stats {
        name: String,
        /// Emit one JSON object for scripts and future backoffice integration.
        #[arg(long)]
        json: bool,
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// Show the latest durable local commit sequence without scanning graph records.
    CommitState {
        name: String,
        #[arg(long)]
        json: bool,
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// Show the persisted ontology catalog and current index implementation status.
    Schema {
        name: String,
        /// Emit the full catalog as JSON.
        #[arg(long)]
        json: bool,
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// Create one graph's consistent local checkpoint (offline; destination must be new).
    Checkpoint {
        name: String,
        #[arg(long)]
        destination: PathBuf,
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// Inspect database file metadata and native SST families/levels (offline).
    Files {
        name: String,
        #[arg(long)]
        json: bool,
        #[arg(long, default_value_t = 256)]
        limit: usize,
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// Show per-column-family RocksDB estimates (offline administration).
    Metrics {
        name: String,
        /// Emit metrics as JSON.
        #[arg(long)]
        json: bool,
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// Create a database and optionally apply its ontology.
    Create {
        name: String,
        #[arg(long)]
        ontology: Option<PathBuf>,
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// Apply an additive graph-mapping JSON ontology.
    ApplyOntology {
        name: String,
        file: PathBuf,
        /// Check the ontology and list what it would change, without writing anything.
        #[arg(long)]
        dry_run: bool,
        #[arg(long)]
        config: Option<PathBuf>,
    },
}

/// Stack of the threads that run queries, unless `RUST_MIN_STACK` says otherwise. DuckDB plans a
/// deeply nested expression by recursion and refuses it at its own depth limit, which it reaches
/// only past the 2 MiB a Rust thread has by default: the overflow ends the whole process.
/// Unoptimized builds on macOS need more than 32 MiB for the longest query the parser accepts.
/// Address space only; a thread occupies what it touches.
const THREAD_STACK_BYTES: &str = "67108864";

/// Asks for every open file the system lets this process have. Each graph keeps about 17 open and
/// a large one many more, and services often start with 1,024 allowed.
fn raise_open_files() -> u64 {
    use rustix::process::{getrlimit, setrlimit, Resource, Rlimit};
    let limit = getrlimit(Resource::Nofile);
    let wanted = limit.maximum.unwrap_or(1 << 20);
    // macOS says "unlimited" and then refuses more than its own maximum.
    for current in [wanted, 65_536, 10_240] {
        let raised = Rlimit {
            current: Some(current),
            maximum: limit.maximum,
        };
        if limit.current.is_none_or(|now| now >= current)
            || setrlimit(Resource::Nofile, raised).is_ok()
        {
            break;
        }
    }
    getrlimit(Resource::Nofile).current.unwrap_or(u64::MAX)
}

fn run_standby(command: StandbyCommands) -> Result<(), String> {
    match command {
        StandbyCommands::Status { config, json } => {
            let loaded = config::load_here(config.as_deref(), None)?;
            standby::print_status(&loaded.config.server.data_dir, json)
        }
        StandbyCommands::Promote {
            config,
            standby_config,
            force,
        } => {
            let file = standby_config.as_deref().map(|path| (Mode::Standby, path));
            let config = config::load_here(config.as_deref(), file)?.config;
            standby::promote(&config, &standby::StandbyConfig::ready(&config)?, force)
        }
    }
}

fn main() {
    // Before the first thread starts: the standard library reads it once.
    if std::env::var_os("RUST_MIN_STACK").is_none() {
        std::env::set_var("RUST_MIN_STACK", THREAD_STACK_BYTES);
    }
    let open_files = raise_open_files();
    let cli = Cli::parse();
    let names: Vec<String> = std::env::vars_os()
        .filter_map(|(name, _)| name.into_string().ok())
        .collect();
    for warning in config::unknown_settings(names.iter().map(String::as_str)) {
        eprintln!("warning: {warning}");
    }

    let result = match cli.command {
        Commands::Auth {
            command: AuthCommands::Init { directory, graph },
        } => auth_setup::run(&directory, &graph),
        Commands::Probe {
            address,
            mode,
            timeout_ms,
            proxy_protocol,
        } => probe::run(&address, mode, timeout_ms, proxy_protocol),
        Commands::Serve {
            config,
            files,
            allow_unauthenticated_remote,
            refuse_empty,
        } => {
            if open_files < 65_536 {
                eprintln!("warning: this process may keep {open_files} files open, enough for about {} graphs; raise the limit (ulimit -n, LimitNOFILE, --ulimit nofile)", open_files / 20);
            }
            serve::run(
                config.as_deref(),
                files.chosen(),
                allow_unauthenticated_remote,
                refuse_empty,
            )
        }
        Commands::Standby { command } => run_standby(command),
        Commands::Status {
            config,
            files,
            json,
        } => status::run(config.as_deref(), files.chosen(), json),
        Commands::Cluster {
            cluster_config,
            config,
            command,
        } => run_cluster(cluster_config.as_deref(), config.as_deref(), command),
        Commands::Cypher {
            database,
            query,
            ontology,
            params,
            params_file,
            config,
        } => cypher::run(
            &database,
            &query,
            ontology.as_deref(),
            params.as_deref(),
            params_file.as_deref(),
            config.as_deref(),
        ),
        Commands::Shell {
            demo,
            overview,
            connect,
            timeout_ms,
            config,
            graph,
            node_label,
            entity_id,
            edge_type,
            target_label,
            estimated,
            lang,
            no_anim,
            snapshot,
            view,
            width,
            height,
        } => {
            let view = view.unwrap_or_else(|| {
                if connect.is_some() {
                    "workspace"
                } else {
                    "graph"
                }
                .into()
            });
            let options = brainwire_tui::Options {
                demo,
                lang,
                no_anim,
                snapshot,
                view,
                width,
                height,
            };
            if let Some(address) = connect {
                let graph = graph
                    .as_deref()
                    .expect("clap requires --graph with --connect");
                let fetch_graph = || {
                    let missing = "Graph preview needs --node-label, --entity-id, --edge-type and --target-label";
                    remote_graph::graph(
                        &address,
                        graph,
                        timeout_ms,
                        node_label.as_deref().ok_or(missing)?,
                        entity_id.as_deref().ok_or(missing)?,
                        edge_type.as_deref().ok_or(missing)?,
                        target_label.as_deref().ok_or(missing)?,
                    )
                };
                match options.view.as_str() {
                    "graph" => brainwire_tui::run_connected_graph(&options, &address, graph, fetch_graph),
                    "ontology" => {
                        brainwire_tui::run_connected_ontology(&options, &address, graph, || {
                            remote::schema_marked(&address, graph, timeout_ms)
                        })
                    }
                    "memory" => {
                        brainwire_tui::run_connected_memory(&options, &address, graph, || {
                            remote_memory::memory(&address, graph, timeout_ms)
                        })
                    }
                    "indexes" => {
                        brainwire_tui::run_connected_indexes(&options, &address, graph, || {
                            remote_indexes::indexes(&address, graph, timeout_ms)
                        })
                    }
                    "workspace" => {
                        use brainwire_tui::{ConnectedSnapshot, ConnectedView};
                        brainwire_tui::run_connected_workspace_with_requests(&options, &address, graph, |view| {
                            match view {
                                ConnectedView::Ontology => remote::schema_marked(&address, graph, timeout_ms)
                                    .map(ConnectedSnapshot::Ontology),
                                ConnectedView::Memory => remote_memory::memory(&address, graph, timeout_ms)
                                    .map(ConnectedSnapshot::Memory),
                                ConnectedView::Indexes => remote_indexes::indexes(&address, graph, timeout_ms)
                                    .map(ConnectedSnapshot::Indexes),
                                ConnectedView::Graph => fetch_graph().map(ConnectedSnapshot::Graph),
                                ConnectedView::Disk => remote_memory::disk(&address, graph, timeout_ms)
                                    .map(ConnectedSnapshot::Disk),
                            }
                        }, |seed| remote::request_outcome(&address, graph, timeout_ms, seed))
                    }
                    _ => Err(
                        "--connect requires --view ontology, --view memory, --view indexes, --view graph or --view workspace"
                            .into(),
                    ),
                }
            } else if overview {
                // Opening the schema should never require a full instance count scan.
                let quick_counts = estimated || options.view == "ontology";
                admin::graph_summaries(config.as_deref(), quick_counts).and_then(|graphs| {
                    if let Some(name) = graph.as_deref() {
                        if !graphs.iter().any(|g| g.name == name) {
                            admin::refuse_virtual_overview(config.as_deref(), name)?;
                        }
                    }
                    brainwire_tui::run_overview(&options, graphs, graph.as_deref())
                })
            } else {
                if graph.is_some() {
                    Err("--graph requires --overview or --connect".into())
                } else {
                    brainwire_tui::run(options)
                }
            }
        }
        Commands::Hgraph { command } => match command {
            HgraphCommands::Attach {
                name,
                definition,
                config,
            } => admin::hgraph_attach(&name, &definition, config.as_deref()),
            HgraphCommands::Status { name, json, config } => {
                admin::hgraph_status(&name, json, config.as_deref())
            }
            HgraphCommands::Detach { name, config } => {
                admin::hgraph_detach(&name, config.as_deref())
            }
        },
        Commands::Vgraph { command } => match command {
            VgraphCommands::Create {
                name,
                mapping,
                ddl,
                config,
            } => admin::vgraph_create(&name, &mapping, ddl.as_deref(), config.as_deref()),
            VgraphCommands::Draft {
                source,
                data_path,
                config,
            } => admin::vgraph_draft(&source, data_path, config.as_deref()),
            VgraphCommands::List { json, config } => admin::vgraph_list(json, config.as_deref()),
            VgraphCommands::Show { name, config } => admin::vgraph_show(&name, config.as_deref()),
            VgraphCommands::Status { name, json, config } => {
                admin::vgraph_status(name.as_deref(), json, config.as_deref())
            }
            VgraphCommands::Drop { name, config } => admin::vgraph_drop(&name, config.as_deref()),
            VgraphCommands::Materialize {
                name,
                into,
                full,
                batch_size,
                no_bulk,
                bulk_memory,
                no_feed,
                config,
            } => admin::vgraph_materialize(
                &name,
                &into,
                (full, batch_size),
                (!no_bulk, bulk_memory.0),
                !no_feed,
                config.as_deref(),
            ),
        },
        Commands::Db { command } => match command {
            DbCommands::List { config } => admin::list(config.as_deref()),
            DbCommands::Overview {
                json,
                estimated,
                config,
            } => admin::overview(json, estimated, config.as_deref()),
            DbCommands::Check { name, json, config } => {
                admin::check(&name, json, config.as_deref())
            }
            DbCommands::Stats { name, json, config } => {
                admin::stats(&name, json, config.as_deref())
            }
            DbCommands::CommitState { name, json, config } => {
                admin::commit_state(&name, json, config.as_deref())
            }
            DbCommands::Schema { name, json, config } => {
                admin::schema(&name, json, config.as_deref())
            }
            DbCommands::Checkpoint {
                name,
                destination,
                config,
            } => admin::checkpoint(&name, &destination, config.as_deref()),
            DbCommands::Files {
                name,
                json,
                limit,
                config,
            } => admin::files(&name, json, limit, config.as_deref()),
            DbCommands::Metrics { name, json, config } => {
                admin::metrics(&name, json, config.as_deref())
            }
            DbCommands::Create {
                name,
                ontology,
                config,
            } => admin::create(&name, ontology.as_deref(), config.as_deref()),
            DbCommands::ApplyOntology {
                name,
                file,
                dry_run,
                config,
            } => admin::apply_ontology(&name, &file, dry_run, config.as_deref()),
        },
        Commands::Acl {
            command:
                AclCommands::Verify {
                    name,
                    login,
                    visibility,
                    queries,
                    json,
                    config,
                },
        } => match acl_verify::run(
            &name,
            &login,
            visibility.as_deref(),
            queries.as_deref(),
            json,
            config.as_deref(),
        ) {
            Ok(0) => Ok(()),
            Ok(code) => std::process::exit(code),
            Err(message) => Err(message),
        },
        Commands::Config { command } => match command {
            ConfigCommands::Init { path, force } => run_config_init(&path, force),
            ConfigCommands::Show { config } => run_config_show(config.as_deref()),
        },
    };

    if let Err(message) = result {
        eprintln!("error: {message}");
        std::process::exit(1);
    }
}

fn run_config_init(path: &Path, force: bool) -> Result<(), String> {
    if path.exists() && !force {
        return Err(format!(
            "{} already exists; pass --force to overwrite",
            path.display()
        ));
    }
    std::fs::write(path, config::default_file())
        .map_err(|e| format!("cannot write {}: {e}", path.display()))?;
    println!("wrote {}", path.display());
    Ok(())
}

fn run_config_show(explicit_path: Option<&Path>) -> Result<(), String> {
    let env: BTreeMap<String, String> = std::env::vars().collect();
    let path = match explicit_path {
        Some(p) => Some(p.to_path_buf()),
        None => {
            let cwd = std::env::current_dir()
                .map_err(|e| format!("cannot read the current directory: {e}"))?;
            config::find_file(&cwd)
        }
    };

    let loaded = config::load(path.as_deref(), &env).map_err(|e| e.to_string())?;

    for (key, value, origin) in config::describe(&loaded) {
        println!("{key:<24} = {value:<14} ({origin})");
    }
    println!("{}", config::memory_budget_summary(&loaded));

    Ok(())
}

fn run_cluster(
    file: Option<&Path>,
    server_config: Option<&Path>,
    command: ClusterCommands,
) -> Result<(), String> {
    use brainwire_replication::{
        network::{RpcRequest, RpcResponse},
        Command,
    };
    let file = file.map(|path| (Mode::Quorum, path));
    let server = config::load_here(server_config, file)?.config;
    let config = cluster::ClusterConfig::of(&server)?;
    let response = match command {
        ClusterCommands::Provision { from } => {
            return cluster::provision(&config, &server, from.as_deref())
        }
        ClusterCommands::Replace => return cluster::replace(&config, &server),
        ClusterCommands::Audit => return cluster::audit(&config, &server),
        ClusterCommands::Probe { kind } => return cluster::probe(&config, &kind),
        ClusterCommands::Inspect => return cluster::inspect(&config),
        ClusterCommands::Status => cluster::control(&config, RpcRequest::Status)?,
        ClusterCommands::Request { id } => {
            cluster::control(&config, RpcRequest::Lookup { request_id: id })?
        }
        ClusterCommands::Init {
            schemas,
            request_id,
        } => {
            let bytes = cluster::bounded_read(&schemas, 1 << 20)?;
            if bytes.len() > 1 << 20 {
                return Err("schema registry exceeds 1 MiB".into());
            }
            let mappings: BTreeMap<String, serde_json::Value> = serde_json::from_slice(&bytes)
                .map_err(|_| "schema registry must be a graph-name to ontology JSON map")?;
            let graphs = mappings
                .into_iter()
                .map(|(name, value)| serde_json::to_vec(&value).map(|value| (name, value)))
                .collect::<Result<BTreeMap<_, _>, _>>()
                .map_err(|_| "cannot encode schema registry")?;
            cluster::validate_graphs(&graphs)?;
            let status = cluster::control(&config, RpcRequest::Status)?;
            let expected = config.members()?.keys().copied().collect::<Vec<_>>();
            if !matches!(status,RpcResponse::Status(ref status) if status.membership == expected) {
                let initialized = cluster::control(
                    &config,
                    RpcRequest::Initialize {
                        members: config.members()?,
                    },
                )?;
                if matches!(initialized, RpcResponse::Rejected { .. }) {
                    return Err("cluster initialization rejected; inspect status".into());
                }
            }
            cluster::propose_control(
                &config,
                Command::Bootstrap {
                    request_id: request_id.unwrap_or_else(|| uuid::Uuid::new_v4().to_string()),
                    graphs,
                },
            )?
        }
        ClusterCommands::Create {
            graph,
            ontology,
            request_id,
        } => {
            let schema = cluster::bounded_read(&ontology, 1 << 20)?;
            cluster::validate_graphs(&BTreeMap::from([(graph.clone(), schema.clone())]))?;
            cluster::propose_control(
                &config,
                Command::CreateGraph {
                    request_id: request_id.unwrap_or_else(|| uuid::Uuid::new_v4().to_string()),
                    graph,
                    schema,
                },
            )?
        }
        ClusterCommands::Ontology {
            graph,
            ontology,
            request_id,
        } => cluster::propose_control(
            &config,
            Command::ChangeOntology {
                request_id: request_id.unwrap_or_else(|| uuid::Uuid::new_v4().to_string()),
                graph,
                schema: cluster::bounded_read(&ontology, 1 << 20)?,
            },
        )?,
    };
    if matches!(
        response,
        RpcResponse::Rejected { .. }
            | RpcResponse::Proposed {
                reply: brainwire_replication::Reply::Conflict,
                ..
            }
    ) {
        return Err("cluster control operation rejected; inspect leader/quorum status".into());
    }
    println!(
        "{}",
        serde_json::to_string_pretty(&response).map_err(|_| "cannot encode cluster status")?
    );
    Ok(())
}
