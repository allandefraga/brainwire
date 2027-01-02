//! The Bolt 5.1+ server state machine, independent of the network.

use std::collections::VecDeque;
use std::time::Duration;

use crate::audit::{Audit, Statement};
use crate::auth::AccessContext;
pub use crate::auth::AuthMode;
use crate::message::{Request, Response};
use crate::packstream::PackValue;
use brainwire_core::acl::ReadVisibility;

/// The `server` value of the HELLO answer. Driver 5.x refuses a server whose
/// agent does not start with `Neo4j/`; the rest says what Brainwire is, so it
/// never passes for Neo4j itself (Memgraph uses the same form).
const SERVER_AGENT: &str = "Neo4j/5.26.0 compatible graph database server - Brainwire";

/// Opaque accounting ownership shared with an engine without a transport dependency.
#[derive(Clone)]
pub struct OutputMemory {
    _owner: std::sync::Arc<dyn Send + Sync>,
}
impl OutputMemory {
    pub fn new(value: impl Send + Sync + 'static) -> Self {
        Self {
            _owner: std::sync::Arc::new(value),
        }
    }
}
impl std::fmt::Debug for OutputMemory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("OutputMemory")
    }
}

/// What a RUN did that a rollback does not undo.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Lasting {
    #[default]
    No,
    /// It took effect at once, or failed, and nothing stops it on its way: its answer is true.
    Answered,
    /// If it failed, or was stopped, a part of it may have stayed.
    Partly,
}

/// Responses retain their result accounting until consumed or dropped.
/// The owned iterator must stay alive while each yielded response is processed.
#[derive(Debug)]
pub struct ResponseBatch {
    responses: Vec<Response>,
    memory: Option<OutputMemory>,
    /// A commit was tried, or a statement took effect without one: the client must see how it
    /// ended, whatever it asked for since.
    pub(crate) settled: bool,
}
impl std::ops::Deref for ResponseBatch {
    type Target = [Response];
    fn deref(&self) -> &Self::Target {
        &self.responses
    }
}
impl PartialEq<Vec<Response>> for ResponseBatch {
    fn eq(&self, other: &Vec<Response>) -> bool {
        self.responses == *other
    }
}
pub struct ResponseIter {
    responses: std::vec::IntoIter<Response>,
    _memory: Option<OutputMemory>,
}
impl Iterator for ResponseIter {
    type Item = Response;
    fn next(&mut self) -> Option<Self::Item> {
        self.responses.next()
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.responses.size_hint()
    }
}
impl IntoIterator for ResponseBatch {
    type Item = Response;
    type IntoIter = ResponseIter;
    fn into_iter(self) -> Self::IntoIter {
        ResponseIter {
            responses: self.responses.into_iter(),
            _memory: self.memory,
        }
    }
}

pub struct QueryResult {
    pub fields: Vec<String>,
    pub rows: Vec<Vec<PackValue>>,
    /// Engines without shared accounting leave this unset.
    pub memory: Option<OutputMemory>,
    /// Entries for the summary, the metadata of the result's last SUCCESS: `type` (`r` when
    /// absent), `db`, `stats`, `plan`.
    pub summary: Vec<(String, PackValue)>,
}

#[derive(Debug)]
pub struct EngineError {
    pub code: String,
    pub message: String,
}

/// A memory refusal another try may not meet (docs/design/memory-error-contract.md): nothing
/// of the transaction was applied, so the caller may retry it, smaller or later.
pub const MEMORY_REFUSED: &str = "Neo.TransientError.General.MemoryPressure";
/// A statement that needs more than `memory.query` by itself. The same statement fails every
/// time, so this is a client error: drivers retry transient ones for as long as 30 seconds.
pub const MEMORY_LIMIT: &str = "Neo.ClientError.Statement.MemoryLimitExceeded";

impl EngineError {
    /// A memory refusal with its machine-readable size hint. `reason` is one of
    /// `statement_limit`, `query_pool`, `process_limit`, `process_monitor`, `cgroup`, `ingress`.
    pub fn memory_refused(reason: &str, requested: u64, available: u64, detail: &str) -> Self {
        crate::metrics::memory_refused(reason);
        EngineError {
            code: match reason {
                "statement_limit" => MEMORY_LIMIT,
                _ => MEMORY_REFUSED,
            }
            .into(),
            message: format!(
                "{detail}; the transaction was rolled back and may be retried smaller \
                 [brainwire.memory reason={reason} requested_bytes={requested} \
                 available_bytes={available} rolled_back=true]"
            ),
        }
    }
}

fn durable_request_id(extra: &PackValue) -> Result<Option<&str>, Response> {
    if matches!(extra, PackValue::Map(fields) if fields.iter().filter(|(key,_)| key == "tx_metadata").count() > 1)
    {
        return Err(invalid("duplicate transaction metadata"));
    }
    let Some(metadata) = extra.get("tx_metadata") else {
        return Ok(None);
    };
    let PackValue::Map(fields) = metadata else {
        return Err(invalid("transaction metadata must be a map"));
    };
    if fields
        .iter()
        .filter(|(key, _)| key == "brainwire_request_id")
        .count()
        > 1
    {
        return Err(invalid("duplicate durable request identity"));
    }
    match metadata.get("brainwire_request_id") {
        None => Ok(None),
        Some(PackValue::String(id))
            if !id.is_empty()
                && id.len() <= 128
                && id
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"-_:.".contains(&c)) =>
        {
            Ok(Some(id))
        }
        _ => Err(invalid(
            "brainwire_request_id must be an ASCII identifier of 1..128 bytes",
        )),
    }
}

/// The caller visibility a delegating reader sends for this transaction
/// (`tx_metadata.brainwire_visibility`), validated like a static policy.
fn delegated_visibility(extra: &PackValue) -> Result<Option<ReadVisibility>, Response> {
    let Some(metadata) = extra.get("tx_metadata") else {
        return Ok(None);
    };
    if matches!(metadata, PackValue::Map(fields) if fields.iter().filter(|(key, _)| key == VISIBILITY_KEY).count() > 1)
    {
        return Err(invalid("duplicate delegated visibility"));
    }
    let Some(value) = metadata.get(VISIBILITY_KEY) else {
        return Ok(None);
    };
    let PackValue::Map(fields) = value else {
        return Err(invalid("brainwire_visibility must be a map"));
    };
    // Validate borrowed input before to_json clones it and collapses duplicate keys.
    if fields.len() > 10 {
        return Err(invalid("brainwire_visibility is not a valid visibility"));
    }
    for (index, (key, value)) in fields.iter().enumerate() {
        if fields[..index].iter().any(|(previous, _)| previous == key) {
            return Err(invalid("duplicate visibility field"));
        }
        let valid = match key.as_str() {
            "allow_all" | "deny_all" | "entry_strict" => matches!(value, PackValue::Bool(_)),
            "allowed_connectors" | "knowledge_grants" | "table_scope" | "property_scope"
                if matches!(value, PackValue::Null) =>
            {
                true
            }
            // `{names: [table, ...], allow: bool}`; the lists are checked by `validate`.
            "table_scope" => matches!(value, PackValue::Map(f)
            if f.len() <= 2
            && f.iter().all(|(k, v)| match k.as_str() {
                "allow" => matches!(v, PackValue::Bool(_)),
                "names" => matches!(v, PackValue::List(items)
                    if items.len() <= brainwire_core::acl::MAX_ACL_ITEMS
                    && items.iter().all(|i| matches!(i, PackValue::String(_)))),
                _ => false,
            })),
            "property_scope" => property_scope_shape(value),
            "principals" | "allowed_connectors" | "open_connectors" | "knowledge_grants"
            | "denied_tables" => {
                matches!(value, PackValue::List(items)
                    if items.len() <= brainwire_core::acl::MAX_ACL_ITEMS
                    && items.iter().all(|item| matches!(item, PackValue::String(text)
                        if !text.is_empty() && text.len() <= brainwire_core::acl::MAX_ACL_TEXT_BYTES)))
            }
            _ => false,
        };
        if !valid {
            return Err(invalid("brainwire_visibility is not a valid visibility"));
        }
    }
    let json = value
        .to_json()
        .ok_or_else(|| invalid("brainwire_visibility holds a value that is not JSON"))?;
    let visibility: ReadVisibility = serde_json::from_value(json)
        .map_err(|_| invalid("brainwire_visibility is not a valid visibility"))?;
    visibility
        .validate()
        .map_err(|_| invalid("brainwire_visibility is not a valid visibility"))?;
    Ok(Some(visibility))
}

/// `{property: {tables: [table, ...], writer: property}, ...}`, no name twice (the later of two
/// would replace the first). Names and sizes are checked when the policy is built.
fn property_scope_shape(value: &PackValue) -> bool {
    let PackValue::Map(rules) = value else {
        return false;
    };
    let mut names = std::collections::HashSet::new();
    rules.len() <= brainwire_core::acl::MAX_ACL_ITEMS
        && rules.iter().all(|(name, rule)| {
            names.insert(name)
                && matches!(rule, PackValue::Map(parts)
                if !(parts.len() == 2 && parts[0].0 == parts[1].0)
                && parts.len() <= 2
                && parts.iter().all(|(key, part)| match key.as_str() {
                    "tables" => matches!(part, PackValue::List(tables)
                        if tables.len() <= brainwire_core::acl::MAX_ACL_ITEMS
                        && tables.iter().all(|t| matches!(t, PackValue::String(_)))),
                    "writer" => matches!(part, PackValue::String(_)),
                    _ => false,
                }))
        })
}

/// The snapshot this transaction reads (`tx_metadata.brainwire_snapshot`): a version or a date
/// as text. The engine judges it.
fn requested_snapshot(extra: &PackValue) -> Result<Option<&PackValue>, Response> {
    let Some(PackValue::Map(fields)) = extra.get("tx_metadata") else {
        return Ok(None);
    };
    let mut values = fields.iter().filter(|(key, _)| key == SNAPSHOT_KEY);
    match (values.next(), values.next()) {
        (_, Some(_)) => Err(invalid("duplicate brainwire_snapshot")),
        (Some((_, value @ (PackValue::Int(_) | PackValue::String(_)))), None) => Ok(Some(value)),
        (Some(_), None) => Err(invalid("brainwire_snapshot must be a version or a date")),
        (None, None) => Ok(None),
    }
}

fn transaction_timeout(extra: &PackValue) -> Result<Option<Duration>, Response> {
    if matches!(extra, PackValue::Map(fields) if fields.iter().filter(|(name, _)| name == "tx_timeout").count() > 1)
    {
        return Err(invalid("duplicate transaction timeout"));
    }
    match extra.get("tx_timeout") {
        None | Some(PackValue::Int(0)) => Ok(None),
        Some(PackValue::Int(ms)) if *ms > 0 => Ok(Some(Duration::from_millis(*ms as u64))),
        _ => Err(invalid(
            "tx_timeout must be a nonnegative integer in milliseconds",
        )),
    }
}

const VISIBILITY_KEY: &str = "brainwire_visibility";
const SNAPSHOT_KEY: &str = "brainwire_snapshot";

/// What ROUTE answers.
pub struct Route {
    /// The database's name; the default one when the request names none.
    pub db: String,
    /// The Bolt address of the leader and those of all members; `None`: this server is alone.
    pub group: Option<(String, Vec<String>)>,
}

impl Route {
    pub fn here(db: impl Into<String>) -> Self {
        Self {
            db: db.into(),
            group: None,
        }
    }
}

pub trait QueryEngine {
    /// Engines must explicitly support protected identities; legacy engines fail closed.
    fn set_access(&mut self, access: AccessContext) -> Result<(), EngineError> {
        match access {
            AccessContext::Unrestricted => Ok(()),
            _ => Err(EngineError {
                code: "Neo.ClientError.Security.Forbidden".into(),
                message: "engine does not support protected access".into(),
            }),
        }
    }
    /// Begin one transaction, bound to this database until completion.
    /// A failure may leave partial state: the session will call `abort`.
    fn begin(&mut self, db: Option<&str>) -> Result<(), EngineError>;
    /// Legacy engines must not silently treat a READ transaction as writable.
    fn begin_read_only(&mut self, _db: Option<&str>) -> Result<(), EngineError> {
        Err(EngineError {
            code: "Neo.ClientError.Security.Forbidden".into(),
            message: "engine does not support read-only transactions".into(),
        })
    }
    /// Optional durable request identity; unsupported engines reject it explicitly.
    fn begin_with_request_id(
        &mut self,
        db: Option<&str>,
        read_only: bool,
        request_id: Option<&str>,
    ) -> Result<(), EngineError> {
        if request_id.is_some() {
            return Err(EngineError {
                code: "Neo.ClientError.Request.Invalid".into(),
                message: "engine does not support durable request identities".into(),
            });
        }
        if read_only {
            self.begin_read_only(db)
        } else {
            self.begin(db)
        }
    }
    /// Begin a read transaction filtered by a visibility the authenticated principal
    /// delegates for its caller. Engines without delegation refuse it.
    fn begin_delegated(
        &mut self,
        _db: Option<&str>,
        _read_only: bool,
        _request_id: Option<&str>,
        _visibility: ReadVisibility,
    ) -> Result<(), EngineError> {
        Err(EngineError {
            code: "Neo.ClientError.Security.Forbidden".into(),
            message: "engine does not support delegated visibility".into(),
        })
    }
    /// The snapshot the next begun transaction reads. Engines without snapshots refuse it.
    fn set_snapshot(&mut self, _snapshot: &PackValue) -> Result<(), EngineError> {
        Err(EngineError {
            code: "Neo.ClientError.Statement.NotSupported".into(),
            message: "engine does not support reading an earlier snapshot".into(),
        })
    }
    /// Positive client timeout, bounded by the engine's server ceiling.
    /// Legacy engines reject requested timeouts instead of silently ignoring them.
    fn begin_with_timeout(
        &mut self,
        db: Option<&str>,
        read_only: bool,
        request_id: Option<&str>,
        visibility: Option<ReadVisibility>,
        timeout: Option<Duration>,
    ) -> Result<(), EngineError> {
        if timeout.is_some() {
            return Err(EngineError {
                code: "Neo.ClientError.Statement.NotSupported".into(),
                message: "engine does not support transaction timeouts".into(),
            });
        }
        match visibility {
            Some(visibility) => self.begin_delegated(db, read_only, request_id, visibility),
            None => self.begin_with_request_id(db, read_only, request_id),
        }
    }
    /// Begin the implicit transaction of one autocommit RUN. Engines may use
    /// the distinction to restrict fresh-view administrative/status procedures.
    fn begin_autocommit_with_timeout(
        &mut self,
        db: Option<&str>,
        read_only: bool,
        request_id: Option<&str>,
        visibility: Option<ReadVisibility>,
        timeout: Option<Duration>,
    ) -> Result<(), EngineError> {
        self.begin_with_timeout(db, read_only, request_id, visibility, timeout)
    }
    /// Where transactions on `db` go, if they can go somewhere now. Asked outside a
    /// transaction, for ROUTE.
    fn route(&mut self, db: Option<&str>) -> Result<Route, EngineError> {
        Ok(Route::here(db.unwrap_or("default")))
    }
    /// Check before delivering buffered output from an active transaction.
    fn check_transaction(&mut self) -> Result<(), EngineError> {
        Ok(())
    }
    /// Commit and optionally return an engine-owned bookmark.
    /// Return success only after completion; a failure is followed by `abort`.
    fn commit(&mut self) -> Result<Option<String>, EngineError>;
    /// Discard pending work. Implementations must make repeated calls safe.
    fn abort(&mut self) -> Result<(), EngineError>;
    fn run(
        &mut self,
        db: Option<&str>,
        query: &str,
        params: &PackValue,
    ) -> Result<QueryResult, EngineError>;
    /// What a statement does and its text without values, for the audit log: `None` when the
    /// engine cannot tell. Only called while that log is on.
    fn describe(&self, _query: &str) -> Option<(&'static str, String)> {
        None
    }
    /// Rows of the last RUN the engine still holds after its `QueryResult` rows:
    /// the session asks for them with [`QueryEngine::pull`]. Zero for engines that
    /// answer RUN with every row.
    fn deferred_rows(&self) -> usize {
        0
    }
    /// Whether the session has every row of the last RUN, and neither `check_transaction` nor
    /// `commit` has to wait for anything.
    fn all_told(&self) -> bool {
        false
    }
    /// Up to *n* more of the last RUN's deferred rows, or drop *n* of them unread
    /// when *discard*. Only called while [`QueryEngine::deferred_rows`] is nonzero.
    /// Transfer accounting for the rows returned by the last pull. It follows
    /// those rows through the session and ResponseBatch until written or dropped.
    fn take_pull_memory(&mut self) -> Option<OutputMemory> {
        None
    }
    /// A flag the transport sets when the client closed its connection while the engine works.
    fn client_gone(&self) -> Option<std::sync::Arc<std::sync::atomic::AtomicBool>> {
        None
    }
    /// Whether something of the last RUN stays when its transaction does not.
    fn lasting(&self) -> Lasting {
        Lasting::No
    }
    /// Actual rows consumed by the most recent pull, including discarded rows.
    /// Lazy engines must report this because their remaining size is unknown.
    fn last_pull_consumed(&self) -> Option<usize> {
        None
    }
    /// Accounts for rows of a result the session keeps in memory because the transaction runs
    /// its next statement. Only for rows that did not come with memory of their own.
    fn hold(&mut self, _rows: &[Vec<PackValue>]) -> Result<Option<OutputMemory>, EngineError> {
        Ok(None)
    }
    fn pull(&mut self, _n: usize, _discard: bool) -> Result<Vec<Vec<PackValue>>, EngineError> {
        Err(EngineError {
            code: "Neo.ClientError.Request.Invalid".into(),
            message: "engine has no deferred rows".into(),
        })
    }
}

/// Deferred rows the session asks the engine for at once: the memory one PULL
/// materializes, whatever the client's `n`.
const PULL_PAGE: usize = 1000;

/// Results one explicit transaction may have open at once. Their rows count against the query
/// memory; this bounds what each costs besides.
const MAX_OPEN_RESULTS: usize = 64;

/// Answers `RETURN <integer> [AS <name>]` only. The Cypher plan replaces it.
pub struct StubEngine;

impl QueryEngine for StubEngine {
    fn set_access(&mut self, access: AccessContext) -> Result<(), EngineError> {
        match access {
            AccessContext::Unrestricted | AccessContext::Unauthenticated => Ok(()),
            AccessContext::Authenticated(_) => Err(EngineError {
                code: "Neo.ClientError.Security.Forbidden".into(),
                message: "stub engine does not support protected access".into(),
            }),
        }
    }
    // Synthetic results have no persistent state or durable bookmark.
    fn begin(&mut self, _: Option<&str>) -> Result<(), EngineError> {
        Ok(())
    }
    fn begin_read_only(&mut self, db: Option<&str>) -> Result<(), EngineError> {
        self.begin(db)
    }
    fn commit(&mut self) -> Result<Option<String>, EngineError> {
        Ok(None)
    }
    fn abort(&mut self) -> Result<(), EngineError> {
        Ok(())
    }
    fn run(
        &mut self,
        _db: Option<&str>,
        query: &str,
        _params: &PackValue,
    ) -> Result<QueryResult, EngineError> {
        let refuse = || EngineError {
            code: "Neo.ClientError.Statement.SyntaxError".into(),
            message: "the stub engine only answers RETURN <integer> [AS <name>]".into(),
        };
        let words: Vec<&str> = query.split_whitespace().collect();
        let (value, name) = match words.as_slice() {
            [r, v] if r.eq_ignore_ascii_case("RETURN") => (*v, *v),
            [r, v, a, n] if r.eq_ignore_ascii_case("RETURN") && a.eq_ignore_ascii_case("AS") => {
                (*v, *n)
            }
            _ => return Err(refuse()),
        };
        let int: i64 = value.parse().map_err(|_| refuse())?;
        Ok(QueryResult {
            memory: None,
            summary: vec![],
            fields: vec![name.to_string()],
            rows: vec![vec![PackValue::Int(int)]],
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    Connected,
    Authentication,
    Ready,
    Streaming,
    TxReady,
    TxStreaming,
    Failed,
    Defunct,
}

/// What a health probe calls itself in HELLO, up to its version, and the statement it runs.
pub const PROBE_AGENT: &str = "brainwire-probe/";
pub const PROBE_QUERY: &str = "RETURN 1 AS ready";

/// Whether a connection in a probe's place may ask this. Anyone can say it is a probe, so the
/// place is worth nothing to others: it answers that the server works, and that is all.
pub(crate) fn of_a_probe(request: &Request) -> bool {
    match request {
        Request::Hello { extra } => matches!(extra.get("user_agent"),
            Some(PackValue::String(agent)) if agent.starts_with(PROBE_AGENT)),
        Request::Run { query, .. } => query == PROBE_QUERY,
        Request::Logon { .. }
        | Request::Pull { .. }
        | Request::Discard { .. }
        | Request::Reset
        | Request::Goodbye => true,
        _ => false,
    }
}

/// One result the client has not read to its end.
#[derive(Default)]
struct OpenResult {
    qid: i64,
    rows: VecDeque<Vec<PackValue>>,
    /// Rows the engine still holds (`QueryEngine::pull`). Only the last RUN has any.
    deferred: usize,
    output_memory: Option<OutputMemory>,
    pull_memory: Option<OutputMemory>,
    summary: Vec<(String, PackValue)>,
    /// Time spent in RUN.
    running: std::time::Duration,
    /// Time spent in PULL and DISCARD.
    consuming: std::time::Duration,
    /// For the audit log, when it is on.
    statement: Option<Statement>,
}

pub struct Session<E: QueryEngine> {
    engine: E,
    state: State,
    /// The result PULL and DISCARD read now.
    open: OpenResult,
    /// The other open results of the transaction.
    others: Vec<OpenResult>,
    /// RUNs of this transaction so far: the next `qid`.
    runs: i64,
    response_memory: Vec<OutputMemory>,
    /// Socket transport yields after one real engine page, even below PULL_PAGE.
    transport_page: bool,
    db: Option<String>,
    pending: bool,
    /// The request in hand reached the engine's commit.
    settled: bool,
    /// This transaction did something that its rollback does not undo.
    lasts: bool,
    /// LOGOFF ended the last login of this connection.
    logged_off: bool,
    /// The address this server is reached by, for the routing table: what the client says it
    /// connected to, or else the socket's own.
    address: Option<String>,
    auth: AuthMode,
    /// What this session logged in with; `None` before LOGON, after LOGOFF, without a policy.
    login: Option<crate::auth::Login>,
    /// What this session tells the audit log, when it is on.
    audit: Option<Audit>,
}

fn milliseconds(time: std::time::Duration) -> PackValue {
    PackValue::Int(i64::try_from(time.as_millis()).unwrap_or(i64::MAX))
}

/// The bookmarks a client brings, `brainwire:<name>:<number>` as COMMIT gives them out. One
/// server's transactions always see every earlier commit, so there is nothing to wait for; a
/// bookmark this server cannot have given out is refused, as Neo4j refuses it.
fn check_bookmarks(bookmarks: Option<&PackValue>) -> Result<(), Response> {
    let valid = |bookmark: &PackValue| {
        matches!(bookmark, PackValue::String(text)
            if text.strip_prefix("brainwire:")
                .and_then(|rest| rest.rsplit_once(':'))
                .is_some_and(|(name, number)| !name.is_empty() && number.parse::<u64>().is_ok()))
    };
    match bookmarks {
        None | Some(PackValue::Null) => Ok(()),
        Some(PackValue::List(bookmarks)) if bookmarks.iter().all(valid) => Ok(()),
        // The text is not repeated: it may be long, or not for this server's logs.
        Some(_) => Err(Response::Failure {
            code: "Neo.ClientError.Transaction.InvalidBookmark".into(),
            message: "a bookmark was not given out by this server".into(),
        }),
    }
}

/// How long a driver keeps a routing table; Neo4j's own default.
const ROUTING_TTL_SECONDS: i64 = 300;

/// The `address` of a routing context: the host and port the driver was given. It only ever
/// goes back to the client that sent it.
fn client_address(routing: &PackValue) -> Option<String> {
    match routing.get("address") {
        Some(PackValue::String(address))
            if (1..=300).contains(&address.len())
                && address.contains(':')
                && !address.contains(|c: char| c.is_whitespace() || c.is_control()) =>
        {
            Some(address.clone())
        }
        _ => None,
    }
}

fn meta(pairs: Vec<(&str, PackValue)>) -> Response {
    Response::Success(pairs.into_iter().map(|(k, v)| (k.to_string(), v)).collect())
}

fn invalid(message: &str) -> Response {
    Response::Failure {
        code: "Neo.ClientError.Request.Invalid".into(),
        message: message.into(),
    }
}

impl<E: QueryEngine> Session<E> {
    pub fn new(engine: E, auth: AuthMode) -> Session<E> {
        Session {
            engine,
            state: State::Connected,
            open: OpenResult::default(),
            others: Vec::new(),
            runs: 0,
            response_memory: Vec::new(),
            transport_page: false,
            db: None,
            pending: false,
            settled: false,
            lasts: false,
            logged_off: false,
            address: None,
            auth,
            login: None,
            audit: None,
        }
    }

    /// From here on this session, of the client at `peer`, is in the audit log.
    pub(crate) fn audited(
        &mut self,
        log: std::sync::Arc<crate::audit::Log>,
        peer: std::net::SocketAddr,
    ) {
        self.audit = Some(Audit::new(log, peer));
    }

    pub fn state(&self) -> State {
        self.state
    }

    /// The socket's own address, used when the client does not say what it connected to.
    pub(crate) fn listens_on(&mut self, address: Option<std::net::SocketAddr>) {
        self.address = address.map(|address| address.to_string());
    }

    /// One server is the whole table: it writes, reads and routes. In a group the leader writes
    /// and reads, and every member routes.
    fn route(
        &mut self,
        routing: &PackValue,
        bookmarks: &PackValue,
        extra: &PackValue,
    ) -> Result<Response, Response> {
        let db = Self::database(extra)?;
        check_bookmarks(Some(bookmarks))?;
        let route = self.engine.route(db.as_deref()).map_err(|error| {
            // For `fail`, which clears it.
            self.db = db;
            Self::engine_failure(error)
        })?;
        let (leader, routers) = match route.group {
            Some(group) => group,
            None => {
                let address = client_address(routing)
                    .or_else(|| self.address.clone())
                    .ok_or_else(|| invalid("ROUTE needs the address in its routing context"))?;
                (address.clone(), vec![address])
            }
        };
        let leader = vec![leader];
        let roles = [("WRITE", &leader), ("READ", &leader), ("ROUTE", &routers)];
        let servers = roles.map(|(role, addresses)| {
            let addresses = addresses.iter().cloned().map(PackValue::String);
            PackValue::Map(vec![
                ("addresses".into(), PackValue::List(addresses.collect())),
                ("role".into(), PackValue::String(role.into())),
            ])
        });
        let table = PackValue::Map(vec![
            ("ttl".into(), PackValue::Int(ROUTING_TTL_SECONDS)),
            ("db".into(), PackValue::String(route.db)),
            ("servers".into(), PackValue::List(servers.into())),
        ]);
        Ok(meta(vec![("rt", table)]))
    }

    fn cleanup(&mut self) -> Result<(), EngineError> {
        if let Some(audit) = &mut self.audit {
            // What ran and was not read to its end is told too: its rows may have been.
            let unread = self
                .others
                .drain(..)
                .chain([std::mem::take(&mut self.open)]);
            for statement in unread.filter_map(|result| result.statement) {
                audit.abandoned(statement);
            }
            audit.ended("rollback", "ok");
        }
        self.open = OpenResult::default();
        self.others.clear();
        self.runs = 0;
        if self.pending {
            self.engine.abort()?;
            self.pending = false;
        }
        self.db = None;
        Ok(())
    }

    fn engine_failure(error: EngineError) -> Response {
        Response::Failure {
            code: error.code,
            message: error.message,
        }
    }

    fn fail(&mut self, response: Response) -> Vec<Response> {
        if let Response::Failure { code, .. } = &response {
            crate::metrics::failed(code);
            if let Some(audit) = &mut self.audit {
                if audit.running.is_none() {
                    audit.running = self.open.statement.take();
                }
                if audit.running.is_some() {
                    audit.finish(code);
                } else {
                    audit.refused(self.db.as_deref(), code);
                }
            }
        }
        match self.cleanup() {
            Ok(()) => {
                self.state = State::Failed;
                vec![response]
            }
            Err(error) => {
                self.state = State::Defunct;
                vec![Self::engine_failure(error)]
            }
        }
    }

    /// A request refused before it reached the engine (input memory): the session fails
    /// like any statement failure, rolling back its transaction, and RESET recovers it.
    pub fn refuse(&mut self, error: EngineError) -> Vec<Response> {
        if self.state == State::Failed {
            return vec![Response::Ignored];
        }
        if let Some(audit) = &mut self.audit {
            audit.request();
        }
        self.fail(Self::engine_failure(error))
    }

    fn defunct(&mut self, response: Response) -> Vec<Response> {
        let out = self.fail(response);
        self.state = State::Defunct;
        out
    }

    pub(crate) fn client_gone(&self) -> Option<std::sync::Arc<std::sync::atomic::AtomicBool>> {
        self.engine.client_gone()
    }

    /// A RESET is behind this request: drop the open work now and answer IGNORED until it.
    pub(crate) fn interrupt(&mut self) {
        self.state = match self.cleanup() {
            Ok(()) => State::Failed,
            Err(_) => State::Defunct,
        };
    }

    /// This transaction did something that its rollback does not undo.
    pub(crate) fn lasts(&self) -> bool {
        self.lasts
    }

    /// A statement on its own that did its work: only its result is left to read.
    pub(crate) fn done(&self) -> bool {
        self.lasts && self.state == State::Streaming
    }

    /// Release pending engine state before a transport-level failure is written.
    pub(crate) fn close(&mut self) {
        let _ = self.cleanup();
        self.state = State::Defunct;
    }

    fn revoke(&mut self) -> Result<(), EngineError> {
        self.login = None;
        let cleanup = self.cleanup();
        // Revoke even if abort fails; the connection will close in that case.
        let revoke = self.engine.set_access(AccessContext::Unauthenticated);
        if let Some(audit) = &mut self.audit {
            audit.logged_off();
        }
        cleanup.and(revoke)
    }

    fn logon(&mut self, auth: &PackValue) -> Vec<Response> {
        let access = match &self.auth {
            AuthMode::AllowAll => {
                // Once: the start said it too, and this says that somebody uses it (L5).
                static WARNED: std::sync::Once = std::sync::Once::new();
                WARNED.call_once(|| {
                    eprintln!("warning: unauthenticated Bolt sessions (no server.auth_file): development mode only");
                });
                AccessContext::Unrestricted
            }
            AuthMode::Required(policy) => match policy.login(auth) {
                Ok(login) => {
                    let principal = login.principal();
                    self.login = Some(login);
                    AccessContext::Authenticated(principal)
                }
                Err((reason, login)) => {
                    crate::metrics::login_refused();
                    let _ = self.revoke();
                    if let Some(audit) = &mut self.audit {
                        let code = "Neo.ClientError.Security.Unauthorized";
                        audit.login(login, code, Some(reason));
                    }
                    self.state = State::Defunct;
                    return vec![Response::Failure {
                        code: "Neo.ClientError.Security.Unauthorized".into(),
                        message: "authentication failed".into(),
                    }];
                }
            },
        };
        let login = self.login.as_ref().map(|login| login.id().to_owned());
        match self.engine.set_access(access) {
            Ok(()) => {
                if let Some(audit) = &mut self.audit {
                    audit.login(login, "ok", None);
                }
                self.state = State::Ready;
                vec![meta(vec![])]
            }
            Err(error) => {
                let _ = self.revoke();
                if let Some(audit) = &mut self.audit {
                    audit.login(login, &error.code, None);
                }
                self.state = State::Defunct;
                vec![Self::engine_failure(error)]
            }
        }
    }

    fn database(extra: &PackValue) -> Result<Option<String>, Response> {
        if extra.get("imp_user").is_some() {
            return Err(invalid("impersonation is not supported"));
        }
        match extra.get("db") {
            None | Some(PackValue::Null) => Ok(None),
            Some(PackValue::String(db)) => Ok(Some(db.clone())),
            _ => Err(invalid("db must be a string")),
        }
    }

    fn begin(&mut self, extra: &PackValue, autocommit: bool) -> Result<(), Response> {
        if let Some(audit) = &mut self.audit {
            audit.begin(Self::database(extra).ok().flatten(), !autocommit);
        }
        self.db = Self::database(extra)?;
        check_bookmarks(extra.get("bookmarks"))?;
        if matches!(extra, PackValue::Map(fields) if fields.iter().filter(|(name, _)| name == "mode").count() > 1)
        {
            return Err(invalid("duplicate transaction mode"));
        }
        let read_only = match extra.get("mode") {
            None => false,
            Some(PackValue::String(mode)) if mode == "w" => false,
            Some(PackValue::String(mode)) if mode == "r" => true,
            _ => return Err(invalid("mode must be r or w")),
        };
        let request_id = durable_request_id(extra)?;
        let visibility = delegated_visibility(extra)?;
        let timeout = transaction_timeout(extra)?;
        let snapshot = requested_snapshot(extra)?;
        self.lasts = false;
        // A failed begin may still own partially initialized engine state.
        self.pending = true;
        if let Some(snapshot) = snapshot {
            self.engine
                .set_snapshot(snapshot)
                .map_err(Self::engine_failure)?;
        }
        let result = if autocommit {
            self.engine.begin_autocommit_with_timeout(
                self.db.as_deref(),
                read_only,
                request_id,
                visibility,
                timeout,
            )
        } else {
            self.engine.begin_with_timeout(
                self.db.as_deref(),
                read_only,
                request_id,
                visibility,
                timeout,
            )
        };
        result.map_err(Self::engine_failure)
    }

    fn commit(&mut self) -> Result<Option<String>, EngineError> {
        self.settled = true;
        let bookmark = self.engine.commit()?;
        self.pending = false;
        self.lasts = false;
        self.db = None;
        self.runs = 0;
        Ok(bookmark)
    }

    /// Before the next RUN of a transaction with a result still open: the engine runs one
    /// statement at a time and a write may change what the rest of that result would read, so
    /// what the engine still holds is read now, under the query memory limits.
    fn keep_open_result(&mut self) -> Result<(), EngineError> {
        if self.others.len() + 1 >= MAX_OPEN_RESULTS {
            return Err(EngineError {
                code: "Neo.ClientError.Request.Invalid".into(),
                message: format!(
                    "a transaction may have {MAX_OPEN_RESULTS} open results; \
                     read or discard some first"
                ),
            });
        }
        // The engine's rows belong to its last RUN, whichever result is being read.
        if let Some(live) = self.others.iter().position(|result| result.deferred > 0) {
            std::mem::swap(&mut self.open, &mut self.others[live]);
        }
        let mut memory = vec![self.open.output_memory.take(), self.open.pull_memory.take()];
        if !self.open.rows.is_empty() {
            memory.push(self.engine.hold(self.open.rows.make_contiguous())?);
        }
        while self.open.deferred > 0 {
            let page = self.engine.pull(PULL_PAGE, false)?;
            self.open.deferred = self.engine.deferred_rows();
            memory.push(match self.engine.take_pull_memory() {
                None if !page.is_empty() => self.engine.hold(&page)?,
                own => own,
            });
            self.open.rows.extend(page);
        }
        memory.retain(Option::is_some);
        self.open.output_memory = Some(OutputMemory::new(memory));
        self.others.push(std::mem::take(&mut self.open));
        Ok(())
    }

    /// Makes the result PULL or DISCARD names the current one. `false`: it is not open.
    fn select(&mut self, extra: &PackValue) -> bool {
        let qid = match extra.get("qid") {
            None | Some(PackValue::Int(-1)) => self.runs - 1,
            Some(PackValue::Int(qid)) => *qid,
            _ => return false,
        };
        if self.open.qid != qid {
            if let Some(other) = self.others.iter_mut().find(|result| result.qid == qid) {
                std::mem::swap(&mut self.open, other);
            }
        }
        self.open.qid == qid
    }

    fn start_query(&mut self, query: &str, params: &PackValue, in_tx: bool) -> Vec<Response> {
        if self.state == State::TxStreaming {
            if let Err(error) = self.keep_open_result() {
                return self.fail(Self::engine_failure(error));
            }
        }
        let started = std::time::Instant::now();
        let result = self.engine.run(self.db.as_deref(), query, params);
        let lasting = self.engine.lasting();
        self.lasts |= lasting != Lasting::No;
        self.settled |= match lasting {
            Lasting::No => false,
            Lasting::Answered => true,
            Lasting::Partly => result.is_ok(),
        };
        match result {
            Ok(result) => {
                let kind = result.summary.iter().find_map(|(name, value)| match value {
                    PackValue::String(kind) if name == "type" => Some(kind.as_str()),
                    _ => None,
                });
                let statement = self.audit.as_mut().and_then(|audit| audit.ran(kind));
                self.open = OpenResult {
                    statement,
                    qid: self.runs,
                    rows: result.rows.into(),
                    deferred: self.engine.deferred_rows(),
                    output_memory: result.memory,
                    summary: result.summary,
                    running: started.elapsed(),
                    ..OpenResult::default()
                };
                self.runs += 1;
                self.state = if in_tx {
                    State::TxStreaming
                } else {
                    State::Streaming
                };
                let fields =
                    PackValue::List(result.fields.into_iter().map(PackValue::String).collect());
                let mut pairs = vec![
                    ("fields", fields),
                    ("t_first", milliseconds(started.elapsed())),
                ];
                if in_tx {
                    pairs.push(("qid", PackValue::Int(self.open.qid)));
                }
                vec![meta(pairs)]
            }
            Err(e) => self.fail(Response::Failure {
                code: e.code,
                message: e.message,
            }),
        }
    }

    fn pull(&mut self, extra: &PackValue, discard: bool) -> Vec<Response> {
        if !self.select(extra) {
            return self.fail(invalid("qid names no open result of this transaction"));
        }
        let started = std::time::Instant::now();
        if let Err(error) = self.engine.check_transaction() {
            return self.fail(Self::engine_failure(error));
        }
        let n = match extra.get("n") {
            None | Some(PackValue::Int(-1)) => usize::MAX,
            Some(PackValue::Int(n)) if *n >= 0 => usize::try_from(*n).unwrap_or(usize::MAX),
            _ => return self.fail(invalid("n must be -1 or a nonnegative integer")),
        };
        let mut out = Vec::new();
        let unlimited = n == usize::MAX;
        let mut left = n;
        loop {
            while left > 0 {
                let Some(row) = self.open.rows.pop_front() else {
                    break;
                };
                if !discard {
                    out.push(Response::Record(row));
                    if let Some(statement) = &mut self.open.statement {
                        statement.rows += 1;
                    }
                }
                if !unlimited {
                    left -= 1;
                }
            }
            if left == 0 || self.open.deferred == 0 {
                break;
            }
            if self.transport_page && !discard && !out.is_empty() {
                break;
            }
            // Deferred rows are materialized a page at a time; discarded ones never.
            let ask = if discard {
                left.min(self.open.deferred)
            } else {
                left.min(self.open.deferred).min(PULL_PAGE)
            };
            let before = self.open.deferred;
            match self.engine.pull(ask, discard) {
                Ok(rows) => {
                    // The engine says what is left: a lazy result does not know its size.
                    self.open.deferred = self.engine.deferred_rows();
                    if discard {
                        if !unlimited {
                            let consumed = self.engine.last_pull_consumed().or_else(|| {
                                (before != usize::MAX && self.open.deferred != usize::MAX)
                                    .then(|| before.checked_sub(self.open.deferred))
                                    .flatten()
                                    .filter(|count| *count <= ask)
                            });
                            match consumed {
                                Some(count)
                                    if count <= ask && (count > 0 || self.open.deferred == 0) =>
                                {
                                    left -= count
                                }
                                _ => {
                                    return self.fail(Self::engine_failure(EngineError {
                                        code: "Neo.DatabaseError.General.UnknownError".into(),
                                        message: "engine did not report discarded row progress"
                                            .into(),
                                    }))
                                }
                            }
                        }
                        self.engine.take_pull_memory();
                        continue;
                    }
                    self.open.pull_memory = self.engine.take_pull_memory();
                    if let Some(memory) = &self.open.pull_memory {
                        self.response_memory.push(memory.clone());
                    }
                    self.open.rows.extend(rows);
                }
                Err(error) => {
                    out.extend(self.fail(Self::engine_failure(error)));
                    return out;
                }
            }
        }
        // The response owns leases of delivered rows. Keep a session copy only
        // while this page still has buffered rows, not into the next PULL.
        if self.open.rows.is_empty() {
            self.open.pull_memory.take();
        }
        let in_tx = self.state == State::TxStreaming;
        self.open.consuming += started.elapsed();
        if self.open.rows.is_empty() && self.open.deferred == 0 {
            let done = std::mem::take(&mut self.open);
            self.open = match self.others.pop() {
                Some(other) => other,
                // No qid is negative: until the next RUN no result is open.
                None => OpenResult {
                    qid: -1,
                    ..OpenResult::default()
                },
            };
            if let Some(audit) = &mut self.audit {
                audit.running = done.statement;
            }
            let mut summary = done.summary;
            // Nothing hangs on how the commit of a read ended, unless it did more than read.
            let read = !self.lasts
                && (summary.iter())
                    .any(|(name, kind)| name == "type" && *kind == PackValue::String("r".into()));
            if !summary.iter().any(|(name, _)| name == "type") {
                summary.push(("type".into(), PackValue::String("r".into())));
            }
            summary.push(("t_last".into(), milliseconds(done.consuming)));
            if !in_tx {
                let committed = self.commit();
                self.settled &= !read;
                match committed {
                    Ok(Some(bookmark)) => {
                        summary.push(("bookmark".into(), PackValue::String(bookmark)))
                    }
                    Ok(None) => {}
                    Err(error) => {
                        out.extend(self.fail(Self::engine_failure(error)));
                        return out;
                    }
                }
            }
            crate::metrics::finished(done.running + done.consuming);
            if let Some(audit) = &mut self.audit {
                audit.finish("ok");
            }
            self.state = match (in_tx, self.open.qid) {
                (false, _) => State::Ready,
                (true, -1) => State::TxReady,
                (true, _) => State::TxStreaming,
            };
            out.push(Response::Success(summary));
        } else {
            if let (Some(audit), Some(statement)) = (&self.audit, &mut self.open.statement) {
                audit.paused(statement);
            }
            out.push(meta(vec![("has_more", PackValue::Bool(true))]));
        }
        out
    }

    pub fn handle(&mut self, req: Request) -> ResponseBatch {
        if let Request::Pull { extra } | Request::Discard { extra } = &req {
            self.select(extra);
        }
        // Retain before PULL: commit or failure may clear Session's own lease.
        let memory = self.open.output_memory.clone();
        let previous_page = self.open.pull_memory.clone();
        self.settled = false;
        let responses = self.handle_inner(req);
        let pages = std::mem::take(&mut self.response_memory);
        let memory = responses
            .iter()
            .any(|r| matches!(r, Response::Record(_)))
            .then(|| OutputMemory::new((memory, previous_page, pages)));
        ResponseBatch {
            responses,
            memory,
            settled: self.settled,
        }
    }

    /// Whether `req` asks for rows that are here, and nothing else is left to do: it needs no
    /// thread that may block. An audit log is written to a file.
    pub(crate) fn at_hand(&self, req: &Request) -> bool {
        matches!(req, Request::Pull { .. })
            && self.state == State::Streaming
            && self.audit.is_none()
            && self.engine.all_told()
    }

    /// Bound each transport batch even when the client asks for every remaining row.
    /// The transport writes this batch before resuming `continuation`; intermediate
    /// has_more summaries are internal, so one wire PULL still has one summary.
    pub(crate) fn handle_page(&mut self, mut req: Request) -> (ResponseBatch, Option<Request>) {
        let remaining = match &mut req {
            Request::Pull {
                extra: PackValue::Map(fields),
            } => {
                let remaining = match fields
                    .iter()
                    .find(|(name, _)| name == "n")
                    .map(|(_, value)| value)
                {
                    None | Some(PackValue::Int(-1)) => usize::MAX,
                    Some(PackValue::Int(n)) if *n >= 0 => usize::try_from(*n).unwrap_or(usize::MAX),
                    _ => return (self.handle(req), None),
                };
                if let Some((_, value)) = fields.iter_mut().find(|(name, _)| name == "n") {
                    *value = PackValue::Int(remaining.min(PULL_PAGE) as i64);
                } else {
                    fields.push(("n".into(), PackValue::Int(PULL_PAGE as i64)));
                }
                Some(remaining)
            }
            _ => None,
        };
        if remaining.is_none() {
            return (self.handle(req), None);
        }
        self.transport_page = true;
        let mut batch = self.handle(req.clone());
        self.transport_page = false;
        let delivered = batch
            .responses
            .iter()
            .filter(|r| matches!(r, Response::Record(_)))
            .count();
        let more = matches!(batch.responses.last(), Some(Response::Success(extra))
            if extra.iter().any(|(name, value)| name == "has_more" && value == &PackValue::Bool(true)));
        if let Some(remaining) = remaining.filter(|n| *n > delivered && more && delivered > 0) {
            let left = if remaining == usize::MAX {
                -1
            } else {
                (remaining - delivered) as i64
            };
            if let Request::Pull {
                extra: PackValue::Map(fields),
            } = &mut req
            {
                fields.iter_mut().find(|(name, _)| name == "n").unwrap().1 = PackValue::Int(left);
            }
            batch.responses.pop();
            (batch, Some(req))
        } else {
            (batch, None)
        }
    }

    /// The code and message that end this session, if the policy or key file it logged in
    /// under says something else about it now, or its token expired. Drivers drop the
    /// connection on both codes and log in again; on `TokenExpired` one that was given a way to
    /// get tokens gets a new one first.
    fn login_ended(&mut self) -> Option<(&'static str, &'static str)> {
        let (AuthMode::Required(policy), Some(login)) = (&self.auth, &mut self.login) else {
            return None;
        };
        if !policy.holds(login) {
            return Some((
                "Neo.ClientError.Security.AuthorizationExpired",
                "the login of this session changed or was removed; log in again",
            ));
        }
        login.token_expired().then_some((
            "Neo.ClientError.Security.TokenExpired",
            "the token of this session expired; log in with a new one",
        ))
    }

    fn handle_inner(&mut self, req: Request) -> Vec<Response> {
        use State::*;
        if let Some(audit) = &mut self.audit {
            audit.request();
            if let (Ready | TxReady | TxStreaming, Request::Run { query, .. }) = (self.state, &req)
            {
                audit.run(query, self.engine.describe(query));
            }
        }
        // LOGOFF may end a login that is over: a driver with a new token sends it before LOGON.
        let ended = match (self.state, &req) {
            (Defunct, _) | (_, Request::Goodbye | Request::Logoff) => None,
            _ => self.login_ended(),
        };
        if let Some((code, message)) = ended {
            // The open transaction goes with the login.
            if let Some(audit) = &mut self.audit {
                // A statement that came with this request was not looked at.
                audit.running = None;
                let login = self.login.as_ref().map(|login| login.id().to_owned());
                audit.login(login, code, None);
            }
            let _ = self.revoke();
            self.state = Defunct;
            return vec![Response::Failure {
                code: code.into(),
                message: message.into(),
            }];
        }
        match (self.state, req) {
            (Defunct, _) => vec![],
            (_, Request::Goodbye) => {
                self.close();
                vec![]
            }
            (Connected, Request::Hello { extra }) => {
                self.state = Authentication;
                if let Some(address) = extra.get("routing").and_then(client_address) {
                    self.address = Some(address);
                }
                // The exact release is for who logged in (`dbms.components()`): before that it
                // only tells a stranger which advisories apply.
                let hints = match self.auth {
                    AuthMode::AllowAll => vec![(
                        "brainwire.version".into(),
                        PackValue::String(env!("CARGO_PKG_VERSION").into()),
                    )],
                    AuthMode::Required(_) => vec![],
                };
                vec![meta(vec![
                    ("server", PackValue::String(SERVER_AGENT.into())),
                    ("connection_id", PackValue::String("bw-1".into())),
                    ("hints", PackValue::Map(hints)),
                ])]
            }
            // HELLO is only ever valid right after the handshake (research/
            // bolt.md 3.5: "State: only in NEGOTIATION. In any other state
            // it is a violation and closes the connection."); a second
            // HELLO -- even from Ready -- is fatal, not merely refused.
            (_, Request::Hello { .. }) => {
                self.defunct(invalid("HELLO is only valid right after the handshake"))
            }
            (Authentication, Request::Logon { auth }) => self.logon(&auth),
            (_, Request::Logon { .. }) => {
                let _ = self.revoke();
                self.state = Defunct;
                vec![invalid("LOGON is only valid in authentication state")]
            }
            (TxReady | TxStreaming, Request::Logoff) => self.fail(invalid(
                "LOGOFF is not allowed in a transaction: COMMIT or ROLLBACK first",
            )),
            (Ready | Streaming | Failed, Request::Logoff) => match self.revoke() {
                Ok(()) => {
                    self.state = Authentication;
                    self.logged_off = true;
                    vec![meta(vec![])]
                }
                Err(error) => {
                    self.state = Defunct;
                    vec![Self::engine_failure(error)]
                }
            },
            // After LOGOFF a pool may still send RESET, and a request that needs an identity
            // only fails: LOGON is next either way.
            (Authentication, Request::Reset) if self.logged_off => vec![meta(vec![])],
            (Authentication, _) if self.logged_off => vec![invalid(
                "a session that logged off accepts only LOGON, RESET and GOODBYE",
            )],
            // Anything else while the session has not logged on yet is a
            // protocol violation, and unlike the same violation post-login it
            // is fatal (3.1, 3.5, 6.6): no RESET recovers a connection that
            // never reached READY, so it can never land in Failed here, only
            // Defunct. This must stay ahead of the generic RESET/ROUTE/
            // catch-all arms below, which are for states that already
            // reached Ready at least once.
            (Connected | Authentication, _) => self.defunct(invalid(
                "a session that has not logged on accepts only HELLO, LOGON and GOODBYE",
            )),
            (_, Request::Reset) => match self.cleanup() {
                Ok(()) => {
                    self.state = Ready;
                    vec![meta(vec![])]
                }
                Err(error) => {
                    self.state = Defunct;
                    vec![Self::engine_failure(error)]
                }
            },
            (Failed, _) => vec![Response::Ignored],
            (
                Ready,
                Request::Route {
                    routing,
                    bookmarks,
                    extra,
                },
            ) => match self.route(&routing, &bookmarks, &extra) {
                Ok(table) => vec![table],
                Err(response) => self.fail(response),
            },
            (Ready | TxReady, Request::Telemetry) => vec![meta(vec![])],
            (
                Ready,
                Request::Run {
                    query,
                    params,
                    extra,
                },
            ) => {
                if let Err(response) = self.begin(&extra, true) {
                    return self.fail(response);
                }
                self.start_query(&query, &params, false)
            }
            (Ready, Request::Begin { extra }) => {
                if let Err(response) = self.begin(&extra, false) {
                    return self.fail(response);
                }
                self.state = TxReady;
                vec![meta(vec![])]
            }
            (
                TxReady | TxStreaming,
                Request::Run {
                    query,
                    params,
                    extra,
                },
            ) => {
                match Self::database(&extra) {
                    Err(response) => return self.fail(response),
                    Ok(Some(db)) if self.db.as_deref() != Some(db.as_str()) => {
                        return self.fail(invalid("RUN cannot change the transaction database"));
                    }
                    _ => {}
                }
                if extra.get("tx_timeout").is_some() {
                    return self.fail(invalid(
                        "tx_timeout is set by BEGIN, not RUN inside a transaction",
                    ));
                }
                self.start_query(&query, &params, true)
            }
            (Streaming | TxStreaming, Request::Pull { extra }) => self.pull(&extra, false),
            (Streaming | TxStreaming, Request::Discard { extra }) => self.pull(&extra, true),
            (TxReady, Request::Commit) => match self.commit() {
                Ok(bookmark) => {
                    if let Some(audit) = &mut self.audit {
                        audit.ended("commit", "ok");
                    }
                    self.state = Ready;
                    vec![meta(
                        bookmark
                            .into_iter()
                            .map(|b| ("bookmark", PackValue::String(b)))
                            .collect(),
                    )]
                }
                Err(error) => {
                    if let Some(audit) = &mut self.audit {
                        audit.ended("commit", &error.code);
                    }
                    self.fail(Self::engine_failure(error))
                }
            },
            (TxReady, Request::Rollback) => match self.cleanup() {
                Ok(()) => {
                    self.state = Ready;
                    vec![meta(vec![])]
                }
                Err(error) => {
                    self.state = Defunct;
                    vec![Self::engine_failure(error)]
                }
            },
            (_, _) => self.fail(invalid("message not allowed in the current state")),
        }
    }
}

impl<E: QueryEngine> Drop for Session<E> {
    fn drop(&mut self) {
        let _ = self.cleanup();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct MemoryOwner(std::sync::Arc<std::sync::atomic::AtomicUsize>);
    impl Drop for MemoryOwner {
        fn drop(&mut self) {
            self.0.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
        }
    }
    struct DeferredMemory {
        remaining: usize,
        page_size: usize,
        occupied: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        memory: Option<OutputMemory>,
    }
    impl QueryEngine for DeferredMemory {
        fn begin(&mut self, _: Option<&str>) -> Result<(), EngineError> {
            Ok(())
        }
        fn run(
            &mut self,
            _: Option<&str>,
            _: &str,
            _: &PackValue,
        ) -> Result<QueryResult, EngineError> {
            self.remaining = 4;
            Ok(QueryResult {
                fields: vec!["x".into()],
                rows: vec![],
                memory: None,
                summary: vec![],
            })
        }
        fn deferred_rows(&self) -> usize {
            self.remaining
        }
        fn pull(&mut self, n: usize, _: bool) -> Result<Vec<Vec<PackValue>>, EngineError> {
            let count = n.min(self.remaining).min(self.page_size);
            self.remaining -= count;
            self.occupied
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.memory = Some(OutputMemory::new(MemoryOwner(self.occupied.clone())));
            Ok(vec![vec![PackValue::Int(1)]; count])
        }
        fn take_pull_memory(&mut self) -> Option<OutputMemory> {
            self.memory.take()
        }
        fn commit(&mut self) -> Result<Option<String>, EngineError> {
            Ok(None)
        }
        fn abort(&mut self) -> Result<(), EngineError> {
            self.remaining = 0;
            self.memory.take();
            Ok(())
        }
    }

    struct PagedDiscard {
        next: usize,
        consumed: usize,
        report_progress: bool,
        initial_row: bool,
        commits: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    }
    impl QueryEngine for PagedDiscard {
        fn begin(&mut self, _: Option<&str>) -> Result<(), EngineError> {
            Ok(())
        }
        fn run(
            &mut self,
            _: Option<&str>,
            _: &str,
            _: &PackValue,
        ) -> Result<QueryResult, EngineError> {
            self.next = usize::from(self.initial_row);
            Ok(QueryResult {
                fields: vec!["x".into()],
                rows: if self.initial_row {
                    vec![vec![PackValue::Int(0)]]
                } else {
                    vec![]
                },
                memory: None,
                summary: vec![],
            })
        }
        fn deferred_rows(&self) -> usize {
            if self.next < 5 {
                usize::MAX
            } else {
                0
            }
        }
        fn pull(&mut self, n: usize, discard: bool) -> Result<Vec<Vec<PackValue>>, EngineError> {
            if discard && n == usize::MAX {
                self.next = 5;
                self.consumed = 0;
                return Ok(vec![]);
            }
            self.consumed = n.min(1).min(5 - self.next);
            let row = self.next as i64;
            self.next += self.consumed;
            Ok(if discard || self.consumed == 0 {
                vec![]
            } else {
                vec![vec![PackValue::Int(row)]]
            })
        }
        fn last_pull_consumed(&self) -> Option<usize> {
            self.report_progress.then_some(self.consumed)
        }
        fn commit(&mut self) -> Result<Option<String>, EngineError> {
            self.commits
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(None)
        }
        fn abort(&mut self) -> Result<(), EngineError> {
            self.next = 5;
            Ok(())
        }
    }

    #[test]
    fn finite_discard_consumes_only_requested_lazy_rows_without_early_commit() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let commits = std::sync::Arc::new(AtomicUsize::new(0));
        let mut session = ready(PagedDiscard {
            next: 0,
            consumed: 0,
            report_progress: true,
            initial_row: false,
            commits: commits.clone(),
        });
        session.handle(run("RETURN x"));
        session.handle(Request::Discard {
            extra: map(&[("n", PackValue::Int(0))]),
        });
        assert_eq!(commits.load(Ordering::SeqCst), 0);
        let response = session.handle(Request::Discard {
            extra: map(&[("n", PackValue::Int(3))]),
        });
        assert!(
            matches!(&response[0], Response::Success(meta) if meta.iter().any(|(key, value)| key == "has_more" && *value == PackValue::Bool(true)))
        );
        assert_eq!(session.state(), State::Streaming);
        assert_eq!(commits.load(Ordering::SeqCst), 0);
        let next = session.handle(pull(1));
        assert_eq!(next[0], Response::Record(vec![PackValue::Int(3)]));
        assert_eq!(commits.load(Ordering::SeqCst), 0);
        session.handle(pull(-1));
        assert_eq!(commits.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn finite_lazy_discard_fails_closed_without_consumed_count() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let commits = std::sync::Arc::new(AtomicUsize::new(0));
        let mut session = ready(PagedDiscard {
            next: 0,
            consumed: 0,
            report_progress: false,
            initial_row: false,
            commits: commits.clone(),
        });
        session.handle(run("RETURN x"));
        let response = session.handle(Request::Discard {
            extra: map(&[("n", PackValue::Int(3))]),
        });
        assert!(matches!(&response[0], Response::Failure { .. }));
        assert_eq!(session.state(), State::Failed);
        assert_eq!(commits.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn unlimited_discard_preserves_cancellation_after_buffered_rows() {
        let mut session = ready(PagedDiscard {
            next: 0,
            consumed: 0,
            report_progress: true,
            initial_row: true,
            commits: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        });
        session.handle(run("RETURN x"));
        session.handle(Request::Discard {
            extra: map(&[("n", PackValue::Int(-1))]),
        });
        assert_eq!(session.state(), State::Ready);
        assert_eq!(
            session.engine.consumed, 0,
            "unlimited discard enumerated the lazy tail"
        );
    }

    #[test]
    fn finite_discard_above_lazy_cardinality_finishes() {
        let mut session = ready(PagedDiscard {
            next: 0,
            consumed: 0,
            report_progress: true,
            initial_row: false,
            commits: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        });
        session.handle(run("RETURN x"));
        let response = session.handle(Request::Discard {
            extra: map(&[("n", PackValue::Int(8))]),
        });
        assert!(matches!(&response[0], Response::Success(_)));
        assert_eq!(session.state(), State::Ready);
    }

    #[test]
    fn finite_discard_uses_known_cardinality_for_legacy_engines() {
        let mut session = ready(DeferredMemory {
            remaining: 0,
            page_size: 1,
            occupied: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            memory: None,
        });
        session.handle(run("RETURN x"));
        session.handle(Request::Discard {
            extra: map(&[("n", PackValue::Int(2))]),
        });
        assert_eq!(session.state(), State::Streaming);
        assert_eq!(session.engine.remaining, 2);
        assert_eq!(
            session
                .handle(pull(-1))
                .iter()
                .filter(|r| matches!(r, Response::Record(_)))
                .count(),
            2
        );
    }

    #[test]
    fn transport_flushes_small_engine_pages_before_fetching_another() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        for requested in [1000, -1] {
            let occupied = std::sync::Arc::new(AtomicUsize::new(0));
            let mut session = ready(DeferredMemory {
                remaining: 0,
                page_size: 1,
                occupied: occupied.clone(),
                memory: None,
            });
            session.handle(run("RETURN x"));
            let mut request = Some(pull(requested));
            let mut count = 0;
            let mut summaries = 0;
            while let Some(next) = request {
                let (batch, continuation) = session.handle_page(next);
                let records = batch
                    .iter()
                    .filter(|response| matches!(response, Response::Record(_)))
                    .count();
                assert_eq!(records, 1, "transport retained multiple engine pages");
                assert_eq!(occupied.load(Ordering::SeqCst), 1);
                count += records;
                summaries += batch
                    .iter()
                    .filter(|response| matches!(response, Response::Success(_)))
                    .count();
                drop(batch);
                assert_eq!(occupied.load(Ordering::SeqCst), 0);
                request = continuation;
            }
            assert_eq!(count, 4);
            assert_eq!(summaries, 1);
            assert_eq!(session.state(), State::Ready);
        }
    }

    #[test]
    fn consumed_page_credit_belongs_only_to_live_response_batches() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let occupied = std::sync::Arc::new(AtomicUsize::new(0));
        let mut session = ready(DeferredMemory {
            remaining: 0,
            page_size: usize::MAX,
            occupied: occupied.clone(),
            memory: None,
        });
        session.handle(run("RETURN x"));
        let first = session.handle(pull(2));
        assert_eq!(occupied.load(Ordering::SeqCst), 1);
        drop(first);
        assert_eq!(
            occupied.load(Ordering::SeqCst),
            0,
            "session retained an empty page"
        );
        let second = session.handle(pull(1));
        let third = session.handle(pull(1));
        assert_eq!(
            occupied.load(Ordering::SeqCst),
            2,
            "live response batches lost their credits"
        );
        session.handle(Request::Reset);
        assert_eq!(occupied.load(Ordering::SeqCst), 2);
        drop(second);
        assert_eq!(occupied.load(Ordering::SeqCst), 1);
        drop(third);
        assert_eq!(occupied.load(Ordering::SeqCst), 0);
    }

    struct CommitFailureWithRows(std::sync::Arc<std::sync::atomic::AtomicUsize>);
    impl QueryEngine for CommitFailureWithRows {
        fn begin(&mut self, _: Option<&str>) -> Result<(), EngineError> {
            Ok(())
        }
        fn run(
            &mut self,
            _: Option<&str>,
            _: &str,
            _: &PackValue,
        ) -> Result<QueryResult, EngineError> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(QueryResult {
                fields: vec!["x".into()],
                rows: vec![vec![PackValue::Int(1)]; 2],
                memory: Some(OutputMemory::new(MemoryOwner(self.0.clone()))),
                summary: vec![],
            })
        }
        fn commit(&mut self) -> Result<Option<String>, EngineError> {
            Err(EngineError {
                code: "test.commit".into(),
                message: "commit failed".into(),
            })
        }
        fn abort(&mut self) -> Result<(), EngineError> {
            Ok(())
        }
    }

    #[test]
    fn record_prefix_keeps_accounting_when_commit_fails_and_reset_clears_session() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let occupied = std::sync::Arc::new(AtomicUsize::new(0));
        let mut session = Session::new(CommitFailureWithRows(occupied.clone()), AuthMode::AllowAll);
        session.handle(Request::Hello { extra: map(&[]) });
        session.handle(Request::Logon { auth: map(&[]) });
        session.handle(run("query"));
        let responses = session.handle(pull(-1));
        assert!(matches!(responses[0], Response::Record(_)));
        assert!(matches!(responses.last(), Some(Response::Failure { .. })));
        assert_eq!(session.state(), State::Failed);
        session.handle(Request::Reset);
        assert_eq!(
            occupied.load(Ordering::SeqCst),
            1,
            "failure prefix still owns its rows"
        );
        drop(responses);
        assert_eq!(occupied.load(Ordering::SeqCst), 0);
    }

    fn map(pairs: &[(&str, PackValue)]) -> PackValue {
        PackValue::Map(
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.clone()))
                .collect(),
        )
    }

    fn run(q: &str) -> Request {
        Request::Run {
            query: q.into(),
            params: map(&[]),
            extra: map(&[]),
        }
    }

    fn pull(n: i64) -> Request {
        Request::Pull {
            extra: map(&[("n", PackValue::Int(n))]),
        }
    }

    fn ready<E: QueryEngine>(engine: E) -> Session<E> {
        let mut s = Session::new(engine, AuthMode::AllowAll);
        let hello = s.handle(Request::Hello { extra: map(&[]) });
        match &hello[0] {
            Response::Success(meta) => {
                let server = meta
                    .iter()
                    .find(|(k, _)| k == "server")
                    .map(|(_, v)| v.clone());
                assert_eq!(
                    server,
                    Some(PackValue::String(
                        "Neo4j/5.26.0 compatible graph database server - Brainwire".into()
                    ))
                );
            }
            other => panic!("unexpected {other:?}"),
        }
        assert_eq!(s.handle(Request::Logon { auth: map(&[]) }).len(), 1);
        assert_eq!(s.state(), State::Ready);
        s
    }

    struct ThreeRows;

    #[test]
    fn invalid_transaction_timeouts_fail_before_begin() {
        for value in [
            PackValue::Null,
            PackValue::Bool(true),
            PackValue::Float(1.0),
            PackValue::String("10".into()),
            PackValue::Int(-1),
        ] {
            for implicit in [false, true] {
                let mut session = ready(StubEngine);
                let extra = map(&[("tx_timeout", value.clone())]);
                let request = if implicit {
                    Request::Run {
                        query: "RETURN 1".into(),
                        params: map(&[]),
                        extra,
                    }
                } else {
                    Request::Begin { extra }
                };
                assert!(
                    matches!(&session.handle(request)[0], Response::Failure {code,..}
                    if code == "Neo.ClientError.Request.Invalid")
                );
            }
        }
        let mut session = ready(StubEngine);
        let extra = map(&[
            ("tx_timeout", PackValue::Int(1)),
            ("tx_timeout", PackValue::Int(2)),
        ]);
        assert!(
            matches!(&session.handle(Request::Begin {extra})[0], Response::Failure {code,..}
            if code == "Neo.ClientError.Request.Invalid")
        );
    }

    #[test]
    fn unsupported_timeout_is_not_silently_ignored_but_zero_is_unlimited() {
        let mut session = ready(StubEngine);
        assert!(
            matches!(&session.handle(Request::Begin {extra: map(&[("tx_timeout", PackValue::Int(1))])})[0],
            Response::Failure {code,..} if code == "Neo.ClientError.Statement.NotSupported")
        );
        let mut session = ready(StubEngine);
        assert!(matches!(
            &session.handle(Request::Begin {
                extra: map(&[("tx_timeout", PackValue::Int(0))])
            })[0],
            Response::Success(_)
        ));
    }

    #[test]
    fn transaction_mode_is_validated_and_legacy_read_support_fails_closed() {
        for extra in [
            map(&[("mode", PackValue::Null)]),
            map(&[("mode", PackValue::String("READ".into()))]),
            map(&[
                ("mode", PackValue::String("r".into())),
                ("mode", PackValue::String("w".into())),
            ]),
        ] {
            let mut session = ready(StubEngine);
            assert!(matches!(
                session.handle(Request::Begin { extra })[0],
                Response::Failure { .. }
            ));
        }
        let mut session = ready(ThreeRows);
        assert!(
            matches!(&session.handle(Request::Begin { extra:map(&[("mode", PackValue::String("r".into()))]) })[0], Response::Failure { code, .. } if code == "Neo.ClientError.Security.Forbidden")
        );
        let mut session = ready(StubEngine);
        assert!(matches!(
            session.handle(Request::Begin {
                extra: map(&[("mode", PackValue::String("r".into()))])
            })[0],
            Response::Success(_)
        ));
    }

    impl QueryEngine for ThreeRows {
        fn begin(&mut self, _: Option<&str>) -> Result<(), EngineError> {
            Ok(())
        }
        fn commit(&mut self) -> Result<Option<String>, EngineError> {
            Ok(None)
        }
        fn abort(&mut self) -> Result<(), EngineError> {
            Ok(())
        }
        fn run(
            &mut self,
            _: Option<&str>,
            _: &str,
            _: &PackValue,
        ) -> Result<QueryResult, EngineError> {
            Ok(QueryResult {
                memory: None,
                summary: vec![],
                fields: vec!["i".into()],
                rows: (0..3).map(|i| vec![PackValue::Int(i)]).collect(),
            })
        }
    }

    #[test]
    fn auto_commit_run_and_pull() {
        let mut s = ready(StubEngine);
        let r = s.handle(run("RETURN 1 AS x"));
        assert!(
            matches!(&r[0], Response::Success(meta) if meta.iter().any(|(k, v)| k == "fields" && *v == PackValue::List(vec![PackValue::String("x".into())])))
        );
        let r = s.handle(pull(1000));
        assert_eq!(r[0], Response::Record(vec![PackValue::Int(1)]));
        assert!(matches!(&r[1], Response::Success(_)));
        assert_eq!(s.state(), State::Ready);
    }

    fn pull_of(qid: i64, n: i64) -> Request {
        Request::Pull {
            extra: PackValue::Map(vec![
                ("n".into(), PackValue::Int(n)),
                ("qid".into(), PackValue::Int(qid)),
            ]),
        }
    }

    fn records(batch: ResponseBatch) -> (usize, Option<bool>) {
        let mut count = 0;
        let mut more = None;
        for response in batch {
            match response {
                Response::Record(_) => count += 1,
                Response::Success(meta) => {
                    more = Some(meta.iter().any(|(name, _)| name == "has_more"))
                }
                _ => {}
            }
        }
        (count, more)
    }

    #[test]
    fn a_transaction_reads_several_results_by_qid() {
        let occupied = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut s = ready(DeferredMemory {
            remaining: 0,
            page_size: 3,
            occupied: occupied.clone(),
            memory: None,
        });
        s.handle(Request::Begin { extra: map(&[]) });
        for qid in 0..3 {
            let r = s.handle(run("four rows"));
            assert!(matches!(&r[0], Response::Success(meta)
                if meta.contains(&("qid".into(), PackValue::Int(qid)))));
            // One row of the second is read before the third runs.
            if qid == 1 {
                assert_eq!(records(s.handle(pull(1))), (1, Some(true)));
            }
        }
        assert!(occupied.load(std::sync::atomic::Ordering::SeqCst) > 0);
        assert_eq!(records(s.handle(pull_of(0, 1))), (1, Some(true)));
        assert_eq!(records(s.handle(pull_of(1, -1))), (3, Some(false)));
        assert_eq!(s.state(), State::TxStreaming);
        // -1 is the last RUN, whatever was read since.
        assert_eq!(records(s.handle(pull_of(-1, 3))), (3, Some(true)));
        assert_eq!(records(s.handle(pull_of(0, 2))), (2, Some(true)));
        assert_eq!(records(s.handle(pull(-1))), (1, Some(false)));
        assert!(matches!(
            s.handle(Request::Discard {
                extra: PackValue::Map(vec![("qid".into(), PackValue::Int(0))])
            })[0],
            Response::Success(_)
        ));
        assert_eq!(s.state(), State::TxReady);
        assert_eq!(occupied.load(std::sync::atomic::Ordering::SeqCst), 0);
        s.handle(Request::Commit);
        assert_eq!(s.state(), State::Ready);
        // The next transaction counts from zero again, and a qid that is not open fails.
        s.handle(Request::Begin { extra: map(&[]) });
        let r = s.handle(run("four rows"));
        assert!(matches!(&r[0], Response::Success(meta)
            if meta.contains(&("qid".into(), PackValue::Int(0)))));
        assert!(
            matches!(&s.handle(pull_of(1, -1))[0], Response::Failure { code, .. }
            if code == "Neo.ClientError.Request.Invalid")
        );
        assert_eq!(s.state(), State::Failed);
    }

    #[test]
    fn open_results_are_bounded_and_a_failure_drops_them() {
        let mut s = ready(ThreeRows);
        s.handle(Request::Begin { extra: map(&[]) });
        for _ in 0..MAX_OPEN_RESULTS {
            assert!(matches!(s.handle(run("x"))[0], Response::Success(_)));
        }
        assert!(
            matches!(&s.handle(run("x"))[0], Response::Failure { code, .. }
            if code == "Neo.ClientError.Request.Invalid")
        );
        assert!(s.others.is_empty() && s.open.rows.is_empty());
        s.handle(Request::Reset);
        assert_eq!(s.state(), State::Ready);
    }

    #[test]
    fn only_a_bookmark_this_server_may_have_given_is_taken() {
        let list = |items: &[&str]| {
            let items = items.iter().map(|b| PackValue::String((*b).into()));
            PackValue::List(items.collect())
        };
        for (bookmarks, taken) in [
            (list(&[]), true),
            (list(&["brainwire:default:12", "brainwire:a:b:0"]), true),
            (list(&["brainwire:default:12", "garbage"]), false),
            (list(&["FB:kcwQAAAAAAAAAACQ"]), false),
            (list(&["brainwire::1"]), false),
            (list(&["brainwire:default:-1"]), false),
            (PackValue::String("brainwire:default:12".into()), false),
        ] {
            let extra = || PackValue::Map(vec![("bookmarks".into(), bookmarks.clone())]);
            for request in [
                Request::Begin { extra: extra() },
                Request::Run {
                    query: "RETURN 1".into(),
                    params: map(&[]),
                    extra: extra(),
                },
                Request::Route {
                    routing: map(&[]),
                    bookmarks: bookmarks.clone(),
                    extra: map(&[]),
                },
            ] {
                let answer = ready(StubEngine).handle(request);
                let refused = matches!(&answer[0], Response::Failure { code, .. }
                    if code == "Neo.ClientError.Transaction.InvalidBookmark");
                assert_eq!(refused, !taken, "{bookmarks:?}: {answer:?}");
            }
        }
    }

    #[test]
    fn stub_transaction_does_not_fabricate_a_bookmark() {
        let mut s = ready(StubEngine);
        s.handle(Request::Begin { extra: map(&[]) });
        assert_eq!(s.state(), State::TxReady);
        s.handle(run("RETURN 2"));
        assert_eq!(s.state(), State::TxStreaming);
        s.handle(pull(-1));
        assert_eq!(s.state(), State::TxReady);
        let r = s.handle(Request::Commit);
        assert!(
            matches!(&r[0], Response::Success(meta) if !meta.iter().any(|(k, _)| k == "bookmark"))
        );
        assert_eq!(s.state(), State::Ready);
    }

    #[test]
    fn failure_then_ignored_until_reset() {
        let mut s = ready(StubEngine);
        let r = s.handle(run("MATCH (n) RETURN n"));
        assert!(
            matches!(&r[0], Response::Failure { code, .. } if code == "Neo.ClientError.Statement.SyntaxError")
        );
        assert_eq!(s.handle(pull(10)), vec![Response::Ignored]);
        assert!(matches!(s.handle(Request::Reset)[0], Response::Success(_)));
        assert_eq!(s.state(), State::Ready);
    }

    #[test]
    fn pull_in_batches_reports_has_more() {
        let mut s = ready(ThreeRows);
        s.handle(run("anything"));
        let r = s.handle(pull(2));
        assert_eq!(r.len(), 3);
        assert!(
            matches!(&r[2], Response::Success(meta) if meta.iter().any(|(k, v)| k == "has_more" && *v == PackValue::Bool(true)))
        );
        let r = s.handle(pull(2));
        assert_eq!(r.len(), 2);
        assert_eq!(s.state(), State::Ready);
    }

    #[test]
    fn goodbye_answers_nothing() {
        let mut s = ready(StubEngine);
        assert!(s.handle(Request::Goodbye).is_empty());
        assert_eq!(s.state(), State::Defunct);
    }

    // The five tests above come from the brief. The table in the brief (research/bolt.md
    // section 3) has more rows than those tests exercise; the ones below close the gaps:
    // DISCARD, a failing RUN inside a transaction, a PULL that leaves rows behind inside a
    // transaction, ROLLBACK, TELEMETRY, ROUTE, and a request that is simply out of place.

    #[test]
    fn discard_drops_remaining_rows_and_returns_to_ready() {
        let mut s = ready(ThreeRows);
        s.handle(run("anything"));
        assert_eq!(s.state(), State::Streaming);
        let r = s.handle(Request::Discard { extra: map(&[]) });
        assert_eq!(r.len(), 1);
        assert!(
            matches!(&r[0], Response::Success(meta) if meta.iter().any(|(k, v)| k == "type" && *v == PackValue::String("r".into())))
        );
        assert_eq!(s.state(), State::Ready);
    }

    #[test]
    fn run_failure_inside_a_transaction_goes_to_failed() {
        let mut s = ready(StubEngine);
        s.handle(Request::Begin { extra: map(&[]) });
        let r = s.handle(run("MATCH (n) RETURN n"));
        assert!(
            matches!(&r[0], Response::Failure { code, .. } if code == "Neo.ClientError.Statement.SyntaxError")
        );
        assert_eq!(s.state(), State::Failed);
    }

    #[test]
    fn tx_pull_in_batches_reports_has_more_and_stays_in_the_transaction() {
        let mut s = ready(ThreeRows);
        s.handle(Request::Begin { extra: map(&[]) });
        s.handle(run("anything"));
        assert_eq!(s.state(), State::TxStreaming);
        let r = s.handle(pull(2));
        assert_eq!(r.len(), 3);
        assert!(
            matches!(&r[2], Response::Success(meta) if meta.iter().any(|(k, v)| k == "has_more" && *v == PackValue::Bool(true)))
        );
        assert_eq!(s.state(), State::TxStreaming);
        let r = s.handle(pull(2));
        assert_eq!(r.len(), 2);
        assert_eq!(s.state(), State::TxReady);
    }

    #[test]
    fn rollback_returns_to_ready_without_a_bookmark() {
        let mut s = ready(StubEngine);
        s.handle(Request::Begin { extra: map(&[]) });
        let r = s.handle(Request::Rollback);
        assert!(matches!(&r[0], Response::Success(meta) if meta.is_empty()));
        assert_eq!(s.state(), State::Ready);
    }

    #[test]
    fn telemetry_is_acknowledged_in_ready_and_tx_ready_without_changing_state() {
        let mut s = ready(StubEngine);
        assert!(matches!(
            s.handle(Request::Telemetry)[0],
            Response::Success(_)
        ));
        assert_eq!(s.state(), State::Ready);
        s.handle(Request::Begin { extra: map(&[]) });
        assert!(matches!(
            s.handle(Request::Telemetry)[0],
            Response::Success(_)
        ));
        assert_eq!(s.state(), State::TxReady);
    }

    fn route(address: Option<&str>, db: Option<&str>) -> Request {
        let text = |key: &str, value: Option<&str>| {
            PackValue::Map(
                value
                    .map(|value| (key.into(), PackValue::String(value.into())))
                    .into_iter()
                    .collect(),
            )
        };
        Request::Route {
            routing: text("address", address),
            bookmarks: PackValue::List(vec![]),
            extra: text("db", db),
        }
    }

    #[test]
    fn route_names_this_server_for_every_role() {
        let mut s = ready(StubEngine);
        s.listens_on(Some("10.0.0.1:7687".parse().unwrap()));
        for (asked, answered) in [
            (Some("db.example:7687"), "db.example:7687"),
            (Some("[::1]:7687"), "[::1]:7687"),
            (None, "10.0.0.1:7687"),
            (Some("no port"), "10.0.0.1:7687"),
            (Some("evil:1\r\nhost"), "10.0.0.1:7687"),
        ] {
            let r = s.handle(route(asked, Some("sales")));
            let Response::Success(fields) = &r[0] else {
                panic!("{:?}", r[0]);
            };
            let (name, table) = &fields[0];
            assert_eq!(name, "rt");
            assert_eq!(table.get("ttl"), Some(&PackValue::Int(300)));
            assert_eq!(table.get("db"), Some(&PackValue::String("sales".into())));
            let Some(PackValue::List(servers)) = table.get("servers") else {
                panic!("{table:?}");
            };
            let roles: Vec<_> = servers.iter().map(|server| server.get("role")).collect();
            for role in ["WRITE", "READ", "ROUTE"] {
                assert!(roles.contains(&Some(&PackValue::String(role.into()))));
            }
            for server in servers {
                let address = PackValue::String(answered.into());
                assert_eq!(
                    server.get("addresses"),
                    Some(&PackValue::List(vec![address]))
                );
            }
            assert_eq!(s.state(), State::Ready);
        }
        // Not a request of an open transaction.
        s.handle(Request::Begin { extra: map(&[]) });
        assert!(
            matches!(&s.handle(route(None, None))[0], Response::Failure { code, .. }
            if code == "Neo.ClientError.Request.Invalid")
        );
    }

    #[test]
    fn route_names_the_leader_of_a_group_and_every_member() {
        struct Member;
        impl QueryEngine for Member {
            fn route(&mut self, _: Option<&str>) -> Result<Route, EngineError> {
                let routers = vec!["a:1".into(), "b:1".into()];
                Ok(Route {
                    db: "sales".into(),
                    group: Some(("b:1".into(), routers)),
                })
            }
            fn begin(&mut self, _: Option<&str>) -> Result<(), EngineError> {
                unreachable!()
            }
            fn commit(&mut self) -> Result<Option<String>, EngineError> {
                unreachable!()
            }
            fn abort(&mut self) -> Result<(), EngineError> {
                Ok(())
            }
            fn run(
                &mut self,
                _: Option<&str>,
                _: &str,
                _: &PackValue,
            ) -> Result<QueryResult, EngineError> {
                unreachable!()
            }
        }
        let answer = format!("{:?}", ready(Member).handle(route(Some("a:1"), None))[0]);
        let shown = |role: &str, addresses: &[&str]| {
            let addresses = addresses.iter().map(|a| PackValue::String((*a).into()));
            let entry = PackValue::Map(vec![
                ("addresses".into(), PackValue::List(addresses.collect())),
                ("role".into(), PackValue::String(role.into())),
            ]);
            format!("{entry:?}")
        };
        for entry in [
            shown("WRITE", &["b:1"]),
            shown("READ", &["b:1"]),
            shown("ROUTE", &["a:1", "b:1"]),
        ] {
            assert!(answer.contains(&entry), "{answer}");
        }
    }

    #[test]
    fn hello_says_the_address_and_route_repeats_it() {
        let mut s = Session::new(StubEngine, AuthMode::AllowAll);
        s.listens_on(Some("10.0.0.1:7687".parse().unwrap()));
        let routing = PackValue::Map(vec![(
            "address".into(),
            PackValue::String("proxy:9000".into()),
        )]);
        s.handle(Request::Hello {
            extra: PackValue::Map(vec![("routing".into(), routing)]),
        });
        s.handle(Request::Logon { auth: map(&[]) });
        let r = s.handle(route(None, None));
        assert!(format!("{:?}", r[0]).contains("proxy:9000"));
    }

    #[test]
    fn out_of_place_request_fails_invalid_and_enters_failed() {
        let mut s = ready(StubEngine);
        // No RUN preceded this: PULL is out of place in the Ready state.
        let r = s.handle(pull(10));
        assert!(
            matches!(&r[0], Response::Failure { code, .. } if code == "Neo.ClientError.Request.Invalid")
        );
        assert_eq!(s.state(), State::Failed);
    }

    // I1 (review finding, 2026-09-25): a session that never sent HELLO/LOGON
    // must never reach READY or FAILED. Before the fix, RESET and the
    // catch-all both matched `(_, _)`-style arms ahead of the Connected/
    // Authentication-specific ones, so RESET short-circuited straight to
    // READY (an authentication bypass) and a bad message in Connected or
    // Authentication landed in FAILED, which RESET then also turns back
    // into READY. research/bolt.md 3.1 ("a message that is unexpected for
    // the state ... the server goes to DEFUNCT"), 3.5 (RESET: "FAILURE only
    // if the connection has not reached READY yet, and then the server
    // closes it") and 6.6 ("FAILURE on HELLO or LOGON: the server closes")
    // all agree the outcome pre-login is FAILURE + DEFUNCT, never READY or
    // FAILED.

    #[test]
    fn reset_right_after_the_handshake_is_refused_and_the_session_becomes_defunct() {
        let mut s = Session::new(StubEngine, AuthMode::AllowAll);
        assert_eq!(s.state(), State::Connected);
        let r = s.handle(Request::Reset);
        assert!(
            matches!(&r[0], Response::Failure { code, .. } if code == "Neo.ClientError.Request.Invalid"),
            "expected FAILURE, got {r:?}"
        );
        assert_eq!(s.state(), State::Defunct);
    }

    #[test]
    fn reset_after_hello_but_before_logon_is_refused_and_the_session_becomes_defunct() {
        let mut s = Session::new(StubEngine, AuthMode::AllowAll);
        s.handle(Request::Hello { extra: map(&[]) });
        assert_eq!(s.state(), State::Authentication);
        let r = s.handle(Request::Reset);
        assert!(
            matches!(&r[0], Response::Failure { code, .. } if code == "Neo.ClientError.Request.Invalid"),
            "expected FAILURE, got {r:?}"
        );
        assert_eq!(s.state(), State::Defunct);
    }

    #[test]
    fn run_after_hello_but_before_logon_is_refused_and_the_session_becomes_defunct_not_failed() {
        let mut s = Session::new(StubEngine, AuthMode::AllowAll);
        s.handle(Request::Hello { extra: map(&[]) });
        let r = s.handle(run("RETURN 7 AS z"));
        assert!(
            matches!(&r[0], Response::Failure { code, .. } if code == "Neo.ClientError.Request.Invalid"),
            "expected FAILURE, got {r:?}"
        );
        // The important distinction: DEFUNCT (closed), not FAILED (recoverable
        // with RESET) -- a session that never logged on must not linger.
        assert_eq!(s.state(), State::Defunct);
    }

    #[test]
    fn a_second_hello_from_ready_is_refused_and_the_session_becomes_defunct() {
        let mut s = ready(StubEngine);
        let r = s.handle(Request::Hello { extra: map(&[]) });
        assert!(
            matches!(&r[0], Response::Failure { code, .. } if code == "Neo.ClientError.Request.Invalid"),
            "expected FAILURE, got {r:?}"
        );
        assert_eq!(s.state(), State::Defunct);
    }
    #[test]
    fn default_access_hook_rejects_any_protected_context() {
        let mut engine = ThreeRows;
        assert!(engine.set_access(AccessContext::Unrestricted).is_ok());
        assert!(engine.set_access(AccessContext::Unauthenticated).is_err());
        assert!(engine
            .set_access(AccessContext::Authenticated(crate::auth::Principal {
                id: "reader".into(),
                graphs: Default::default(),
                instance_admin: false,
                node_visibility: None,
                visibility_delegate: false,
            }))
            .is_err());
    }
}

#[cfg(test)]
mod protected_tests {
    use super::*;
    use crate::auth::{AccessContext, AuthPolicy, GraphAccess};
    use std::sync::{Arc, Mutex};

    const TOKEN: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    fn empty() -> PackValue {
        PackValue::Map(vec![])
    }
    fn credentials() -> PackValue {
        PackValue::Map(vec![
            ("scheme".into(), PackValue::String("basic".into())),
            ("principal".into(), PackValue::String("reader".into())),
            ("credentials".into(), PackValue::String(TOKEN.into())),
        ])
    }
    fn required() -> AuthMode {
        AuthMode::Required(Arc::new(AuthPolicy::from_json(br#"{"principals":[{"id":"reader","token_sha256":"a8ae6e6ee929abea3afcfc5258c8ccd6f85273e0d4626d26c7279f3250f77c8e","graphs":{"tickets":"read"},"instance_admin":false}]}"#).unwrap()))
    }
    #[derive(Default)]
    struct Trace {
        access: Vec<AccessContext>,
        events: Vec<&'static str>,
        fail_abort: bool,
    }
    struct Engine(Arc<Mutex<Trace>>);
    impl QueryEngine for Engine {
        fn set_access(&mut self, access: AccessContext) -> Result<(), EngineError> {
            let mut trace = self.0.lock().unwrap();
            trace.events.push("access");
            trace.access.push(access);
            Ok(())
        }
        fn begin(&mut self, _: Option<&str>) -> Result<(), EngineError> {
            self.0.lock().unwrap().events.push("begin");
            Ok(())
        }
        fn run(
            &mut self,
            _: Option<&str>,
            _: &str,
            _: &PackValue,
        ) -> Result<QueryResult, EngineError> {
            self.0.lock().unwrap().events.push("run");
            Ok(QueryResult {
                memory: None,
                summary: vec![],
                fields: vec!["x".into()],
                rows: vec![vec![PackValue::Int(1)]; 3],
            })
        }
        fn commit(&mut self) -> Result<Option<String>, EngineError> {
            self.0.lock().unwrap().events.push("commit");
            Ok(None)
        }
        fn abort(&mut self) -> Result<(), EngineError> {
            let mut trace = self.0.lock().unwrap();
            trace.events.push("abort");
            if trace.fail_abort {
                Err(EngineError {
                    code: "test.abort".into(),
                    message: "cleanup failed".into(),
                })
            } else {
                Ok(())
            }
        }
    }
    fn session(mode: AuthMode) -> (Session<Engine>, Arc<Mutex<Trace>>) {
        let trace = Arc::new(Mutex::new(Trace::default()));
        let mut session = Session::new(Engine(trace.clone()), mode);
        session.handle(Request::Hello { extra: empty() });
        (session, trace)
    }
    fn login(s: &mut Session<Engine>) {
        assert!(matches!(
            s.handle(Request::Logon {
                auth: credentials()
            })[0],
            Response::Success(_)
        ));
    }
    fn run() -> Request {
        Request::Run {
            query: "RETURN 1".into(),
            params: empty(),
            extra: empty(),
        }
    }

    #[test]
    fn a_replaced_policy_ends_the_sessions_whose_login_changed_and_no_other() {
        const DIGEST: &str = "a8ae6e6ee929abea3afcfc5258c8ccd6f85273e0d4626d26c7279f3250f77c8e";
        let parse = |entries: &str| {
            AuthPolicy::from_json(format!(r#"{{"principals":[{entries}]}}"#).as_bytes()).unwrap()
        };
        let reader = |digest: &str, access: &str| {
            format!(
                r#"{{"id":"reader","token_sha256":"{digest}","graphs":{{"tickets":"{access}"}},"instance_admin":false}}"#
            )
        };
        let other = format!(
            r#"{{"id":"other","token_sha256":"{}","graphs":{{"*":"read"}},"instance_admin":false}}"#,
            "0".repeat(64)
        );
        let same = reader(DIGEST, "read");
        let policy = Arc::new(parse(&same));
        let (mut session, trace) = session(AuthMode::Required(policy.clone()));
        login(&mut session);
        session.handle(Request::Begin { extra: empty() });
        // Someone else's login arrives: the open transaction goes on.
        policy.replace(parse(&format!("{same},{other}")));
        assert!(matches!(session.handle(run())[0], Response::Success(_)));
        for changed in [
            reader(DIGEST, "write"),
            reader(&"1".repeat(64), "read"),
            other.clone(),
        ] {
            policy.replace(parse(&same));
            let (mut session, trace) = self::session(AuthMode::Required(policy.clone()));
            login(&mut session);
            session.handle(Request::Begin { extra: empty() });
            session.handle(run());
            policy.replace(parse(&changed));
            // Not even the rows already made are given out, and nothing is committed.
            let answer = session.handle(Request::Pull { extra: empty() });
            assert!(
                matches!(&answer[..], [Response::Failure { code, .. }]
                    if code == "Neo.ClientError.Security.AuthorizationExpired"),
                "{changed}"
            );
            assert_eq!(session.state(), State::Defunct);
            assert!(session.handle(Request::Commit).is_empty());
            let trace = trace.lock().unwrap();
            assert_eq!(trace.access.last(), Some(&AccessContext::Unauthenticated));
            assert!(trace.events.contains(&"abort") && !trace.events.contains(&"commit"));
        }
        assert!(!trace.lock().unwrap().events.contains(&"abort"));
        // A logged-off session has no login to lose; its next LOGON meets the policy in force.
        policy.replace(parse(&same));
        let (mut session, _) = self::session(AuthMode::Required(policy.clone()));
        login(&mut session);
        session.handle(Request::Logoff);
        policy.replace(parse(&other));
        assert!(matches!(
            session.handle(Request::Reset)[0],
            Response::Success(_)
        ));
        assert!(
            matches!(&session.handle(Request::Logon { auth: credentials() })[0],
            Response::Failure { code, .. } if code == "Neo.ClientError.Security.Unauthorized")
        );
    }

    fn token_policy(keys: crate::jwt::Keys) -> Arc<AuthPolicy> {
        let policy = AuthPolicy::from_json(br#"{"principals":[{"id":"alice","jwt_subject":"u-1","graphs":{"tickets":"read"},"instance_admin":false}]}"#);
        Arc::new(
            policy
                .unwrap()
                .accept_tokens(crate::jwt::tests::rules(), keys),
        )
    }
    fn logon_with(token: &str) -> Request {
        let text = |name: &str, value: &str| (name.into(), PackValue::String(value.into()));
        Request::Logon {
            auth: PackValue::Map(vec![text("scheme", "bearer"), text("credentials", token)]),
        }
    }

    #[test]
    fn a_session_ends_with_its_token_or_the_key_that_signed_it() {
        use crate::jwt::tests::{claims, Provider};
        let provider = Provider::new();
        // Year 2255: this test only moves the expiry of the session.
        let token = provider.token("ES256", &claims("u-1", 9_000_000_000));
        for (key_removed, code) in [
            (true, "Neo.ClientError.Security.AuthorizationExpired"),
            (false, "Neo.ClientError.Security.TokenExpired"),
        ] {
            let policy = token_policy(provider.keys(&["ES256", "EdDSA"]));
            let (mut session, trace) = session(AuthMode::Required(policy.clone()));
            let answer = session.handle(logon_with(&token));
            assert!(matches!(answer[0], Response::Success(_)));
            session.handle(Request::Begin { extra: empty() });
            // The other key goes and comes: this session has nothing to do with it.
            policy.replace_keys(provider.keys(&["ES256"]));
            assert!(matches!(session.handle(run())[0], Response::Success(_)));
            if key_removed {
                // Another key under the same name is another key.
                policy.replace_keys(Provider::new().keys(&["ES256", "EdDSA"]));
            } else {
                session.login.as_mut().unwrap().expire();
            }
            let answer = session.handle(Request::Pull { extra: empty() });
            assert!(matches!(&answer[..], [Response::Failure { code: told, .. }] if told == code));
            assert_eq!(session.state(), State::Defunct);
            assert!(session.handle(Request::Commit).is_empty());
            let trace = trace.lock().unwrap();
            assert_eq!(trace.access.last(), Some(&AccessContext::Unauthenticated));
            assert!(trace.events.contains(&"abort") && !trace.events.contains(&"commit"));
        }
    }

    #[test]
    fn an_expired_session_may_log_off_and_log_on_with_a_new_token() {
        use crate::jwt::tests::{claims, Provider};
        let provider = Provider::new();
        let token = provider.token("EdDSA", &claims("u-1", 9_000_000_000));
        let policy = token_policy(provider.keys(&["EdDSA"]));
        let (mut session, trace) = session(AuthMode::Required(policy));
        session.handle(logon_with(&token));
        session.login.as_mut().unwrap().expire();
        assert!(matches!(
            session.handle(Request::Logoff)[0],
            Response::Success(_)
        ));
        assert!(matches!(session.handle(run())[0], Response::Failure { .. }));
        assert!(!trace.lock().unwrap().events.contains(&"run"));
        session.handle(logon_with(&token));
        assert!(matches!(session.handle(run())[0], Response::Success(_)));
        // An expired token gets no new session, and the client is not told why.
        session.handle(Request::Reset);
        session.handle(Request::Logoff);
        let old = provider.token("EdDSA", &claims("u-1", 1));
        let answer = session.handle(logon_with(&old));
        assert!(matches!(&answer[0], Response::Failure { code, message }
                if code == "Neo.ClientError.Security.Unauthorized" && message == "authentication failed"));
        assert_eq!(session.state(), State::Defunct);
    }

    #[test]
    fn malformed_visibility_never_reaches_the_engine_and_reset_recovers() {
        for explicit in [false, true] {
            let (mut session, trace) = session(required());
            login(&mut session);
            let extra = PackValue::Map(vec![(
                "tx_metadata".into(),
                PackValue::Map(vec![(
                    "brainwire_visibility".into(),
                    PackValue::Map(vec![
                        ("allow_all".into(), PackValue::Bool(false)),
                        ("allow_all".into(), PackValue::Bool(true)),
                    ]),
                )]),
            )]);
            let request = if explicit {
                Request::Begin { extra }
            } else {
                Request::Run {
                    query: "RETURN 1".into(),
                    params: empty(),
                    extra,
                }
            };
            assert!(matches!(
                session.handle(request)[0],
                Response::Failure { .. }
            ));
            assert_eq!(session.state(), State::Failed);
            assert!(!trace
                .lock()
                .unwrap()
                .events
                .iter()
                .any(|event| matches!(*event, "begin" | "run")));
            assert!(matches!(
                session.handle(Request::Reset)[0],
                Response::Success(_)
            ));
            assert_eq!(session.state(), State::Ready);
            assert!(matches!(session.handle(run())[0], Response::Success(_)));
        }
    }

    #[test]
    fn protected_logon_passes_principal_and_reset_preserves_identity() {
        let (mut s, t) = session(required());
        login(&mut s);
        let trace = t.lock().unwrap();
        assert!(
            matches!(&trace.access[0],AccessContext::Authenticated(p) if p.id=="reader" && p.graphs.get("tickets")==Some(&GraphAccess::Read))
        );
        drop(trace);
        s.handle(run());
        s.handle(Request::Reset);
        assert_eq!(s.state(), State::Ready);
        assert_eq!(t.lock().unwrap().access.len(), 1);
    }
    #[test]
    fn failed_auth_is_generic_fatal_and_cannot_be_reset() {
        for auth in [
            empty(),
            PackValue::Map(vec![(
                "credentials".into(),
                PackValue::String(TOKEN.into()),
            )]),
        ] {
            let (mut s, t) = session(required());
            let result = s.handle(Request::Logon { auth });
            assert!(
                matches!(&result[0],Response::Failure{code,message} if code=="Neo.ClientError.Security.Unauthorized" && message=="authentication failed")
            );
            assert_eq!(s.state(), State::Defunct);
            assert!(s.handle(Request::Reset).is_empty());
            assert!(s.handle(run()).is_empty());
            assert!(!t.lock().unwrap().events.contains(&"begin"));
        }
    }
    #[test]
    fn logoff_discards_stream_and_transaction_before_revoking_identity() {
        for explicit in [false, true] {
            let (mut s, t) = session(required());
            login(&mut s);
            if explicit {
                s.handle(Request::Begin { extra: empty() });
            }
            s.handle(run());
            if explicit {
                assert!(matches!(
                    s.handle(Request::Logoff)[0],
                    Response::Failure { .. }
                ));
                assert_eq!(s.state(), State::Failed);
                assert_eq!(t.lock().unwrap().events.last(), Some(&"abort"));
                s.handle(Request::Reset);
            }
            assert!(matches!(s.handle(Request::Logoff)[0], Response::Success(_)));
            assert_eq!(s.state(), State::Authentication);
            let trace = t.lock().unwrap();
            assert_eq!(&trace.events[trace.events.len() - 2..], ["abort", "access"]);
            assert_eq!(trace.access.last(), Some(&AccessContext::Unauthenticated));
            assert!(!trace.events.contains(&"commit"));
            drop(trace);
            login(&mut s);
            assert!(s.open.rows.is_empty());
        }
    }
    #[test]
    fn logoff_works_in_failed_state_and_allow_all_requires_fresh_login() {
        for mode in [required(), AuthMode::AllowAll] {
            let (mut s, t) = session(mode);
            login(&mut s);
            s.handle(Request::Commit);
            assert_eq!(s.state(), State::Failed);
            assert!(matches!(s.handle(Request::Logoff)[0], Response::Success(_)));
            assert_eq!(s.state(), State::Authentication);
            assert_eq!(
                t.lock().unwrap().access.last(),
                Some(&AccessContext::Unauthenticated)
            );
            // RESET is accepted and gives nothing back; a query fails before the engine sees it.
            for request in [Request::Reset, run(), Request::Reset] {
                let reset = request == Request::Reset;
                let answer = s.handle(request);
                assert_eq!(matches!(answer[0], Response::Success(_)), reset);
                assert_eq!(s.state(), State::Authentication);
            }
            assert!(!t.lock().unwrap().events.contains(&"begin"));
            login(&mut s);
            assert_eq!(s.state(), State::Ready);
        }
    }
    #[test]
    fn repeated_logon_closes_and_revokes_previous_identity() {
        for failed in [false, true] {
            let (mut s, t) = session(required());
            login(&mut s);
            s.handle(run());
            if failed {
                s.handle(Request::Commit);
            }
            assert!(matches!(
                s.handle(Request::Logon {
                    auth: credentials()
                })[0],
                Response::Failure { .. }
            ));
            assert_eq!(s.state(), State::Defunct);
            assert_eq!(
                t.lock().unwrap().access.last(),
                Some(&AccessContext::Unauthenticated)
            );
            assert!(!t.lock().unwrap().events.contains(&"commit"));
        }
    }
    #[test]
    fn logoff_cleanup_failure_still_revokes_and_closes() {
        let (mut s, t) = session(required());
        login(&mut s);
        s.handle(run());
        t.lock().unwrap().fail_abort = true;
        assert!(matches!(
            s.handle(Request::Logoff)[0],
            Response::Failure { .. }
        ));
        assert_eq!(s.state(), State::Defunct);
        assert_eq!(
            t.lock().unwrap().access.last(),
            Some(&AccessContext::Unauthenticated)
        );
    }
    #[test]
    fn hello_credentials_do_not_authenticate_and_unsupported_engines_fail_closed() {
        let mut s = Session::new(StubEngine, required());
        let hello = s.handle(Request::Hello {
            extra: credentials(),
        });
        // Nor does it tell a stranger the exact release.
        assert!(!format!("{hello:?}").contains(env!("CARGO_PKG_VERSION")));
        assert_eq!(s.state(), State::Authentication);
        assert!(matches!(s.handle(run())[0], Response::Failure { .. }));
        let mut s = Session::new(StubEngine, required());
        s.handle(Request::Hello { extra: empty() });
        assert!(
            matches!(&s.handle(Request::Logon{auth:credentials()})[0],Response::Failure{code,..} if code=="Neo.ClientError.Security.Forbidden")
        );
        assert_eq!(s.state(), State::Defunct);
    }
    #[test]
    fn impersonation_is_rejected_before_begin_or_run() {
        for explicit in [false, true] {
            let (mut s, t) = session(required());
            login(&mut s);
            let extra =
                PackValue::Map(vec![("imp_user".into(), PackValue::String("admin".into()))]);
            let request = if explicit {
                Request::Begin { extra }
            } else {
                Request::Run {
                    query: "RETURN 1".into(),
                    params: empty(),
                    extra,
                }
            };
            assert!(matches!(s.handle(request)[0], Response::Failure { .. }));
            assert!(!t.lock().unwrap().events.contains(&"begin"));
        }
    }
    #[test]
    fn logoff_revokes_when_ready_and_is_refused_in_a_transaction() {
        for explicit in [false, true] {
            let (mut s, t) = session(required());
            login(&mut s);
            if explicit {
                s.handle(Request::Begin { extra: empty() });
            }
            let refused = matches!(s.handle(Request::Logoff)[0], Response::Failure { .. });
            assert_eq!(refused, explicit);
            let trace = t.lock().unwrap();
            assert!(!trace.events.contains(&"commit"));
            if explicit {
                assert_eq!(trace.events.last(), Some(&"abort"));
                assert_eq!(s.state(), State::Failed);
            } else {
                assert_eq!(s.state(), State::Authentication);
                assert_eq!(trace.access.last(), Some(&AccessContext::Unauthenticated));
            }
        }
    }

    #[test]
    fn explicit_run_impersonation_aborts_bound_transaction() {
        let (mut s, t) = session(required());
        login(&mut s);
        s.handle(Request::Begin { extra: empty() });
        assert!(matches!(
            s.handle(Request::Run {
                query: "RETURN 1".into(),
                params: empty(),
                extra: PackValue::Map(vec![("imp_user".into(), PackValue::Null)])
            })[0],
            Response::Failure { .. }
        ));
        assert_eq!(s.state(), State::Failed);
        let trace = t.lock().unwrap();
        assert!(trace.events.contains(&"abort"));
        assert!(!trace.events.contains(&"run"));
    }
}

#[cfg(test)]
mod delegated_visibility_tests {
    use super::*;

    fn extra(value: PackValue) -> PackValue {
        PackValue::Map(vec![(
            "tx_metadata".into(),
            PackValue::Map(vec![("brainwire_visibility".into(), value)]),
        )])
    }

    #[test]
    fn duplicate_visibility_fields_are_rejected_before_json_conversion() {
        for field in ["allow_all", "deny_all", "entry_strict"] {
            for (first, second) in [(false, true), (true, false)] {
                let value = PackValue::Map(vec![
                    (field.into(), PackValue::Bool(first)),
                    (field.into(), PackValue::Bool(second)),
                ]);
                assert!(delegated_visibility(&extra(value)).is_err(), "{field}");
            }
        }
        for field in [
            "principals",
            "allowed_connectors",
            "open_connectors",
            "knowledge_grants",
        ] {
            let value = PackValue::Map(vec![
                (field.into(), PackValue::List(vec![])),
                (field.into(), PackValue::List(vec![])),
            ]);
            assert!(delegated_visibility(&extra(value)).is_err(), "{field}");
        }
    }

    #[test]
    fn wire_visibility_preserves_defaults_options_and_byte_bounds() {
        let empty = delegated_visibility(&extra(PackValue::Map(vec![])))
            .unwrap()
            .unwrap();
        assert_eq!(empty, ReadVisibility::default());
        for field in ["allowed_connectors", "knowledge_grants"] {
            assert_eq!(
                delegated_visibility(&extra(PackValue::Map(vec![(
                    field.into(),
                    PackValue::Null
                )])))
                .unwrap()
                .unwrap(),
                empty
            );
        }
        for count in [128, 129] {
            let value = PackValue::Map(vec![(
                "principals".into(),
                PackValue::List(vec![PackValue::String("é".repeat(count))]),
            )]);
            assert_eq!(delegated_visibility(&extra(value)).is_ok(), count == 128);
        }
        for count in [5000, 5001] {
            let value = PackValue::Map(vec![(
                "principals".into(),
                PackValue::List(vec![PackValue::String("p".into()); count]),
            )]);
            assert_eq!(delegated_visibility(&extra(value)).is_ok(), count == 5000);
        }
        for invalid in [
            PackValue::Map(vec![("allow_all".into(), PackValue::Int(1))]),
            PackValue::Map(vec![("principals".into(), PackValue::Null)]),
            PackValue::Map(vec![(
                "principals".into(),
                PackValue::List(vec![PackValue::Map(vec![])]),
            )]),
            PackValue::Map(vec![("unknown".into(), PackValue::List(vec![]))]),
        ] {
            assert!(delegated_visibility(&extra(invalid)).is_err());
        }
    }

    #[test]
    fn a_delegated_table_scope_is_parsed_and_validated() {
        let names = |n: Vec<PackValue>| {
            PackValue::Map(vec![
                (
                    "principals".into(),
                    PackValue::List(vec![PackValue::String("u".into())]),
                ),
                (
                    "table_scope".into(),
                    PackValue::Map(vec![
                        ("names".into(), PackValue::List(n)),
                        ("allow".into(), PackValue::Bool(false)),
                    ]),
                ),
            ])
        };
        let v = delegated_visibility(&extra(names(vec![PackValue::String("fabric.s.t".into())])))
            .unwrap()
            .unwrap();
        let scope = v.table_scope.unwrap();
        assert_eq!(
            (scope.names, scope.allow),
            (vec!["fabric.s.t".to_string()], false)
        );
        for bad in [
            names(vec![PackValue::String(String::new())]),
            names(vec![PackValue::Int(1)]),
            PackValue::Map(vec![(
                "table_scope".into(),
                PackValue::Map(vec![("other".into(), PackValue::Bool(true))]),
            )]),
        ] {
            assert!(delegated_visibility(&extra(bad)).is_err());
        }
    }

    #[test]
    fn a_delegated_property_scope_is_parsed_and_validated() {
        let text = |s: &str| PackValue::String(s.into());
        let tables =
            |t: PackValue| PackValue::Map(vec![("tables".into(), PackValue::List(vec![t]))]);
        let scoped = |rules| {
            extra(PackValue::Map(vec![
                ("allow_all".into(), PackValue::Bool(true)),
                ("deny_all".into(), PackValue::Bool(false)),
                ("principals".into(), PackValue::List(vec![])),
                ("open_connectors".into(), PackValue::List(vec![])),
                ("entry_strict".into(), PackValue::Bool(false)),
                ("allowed_connectors".into(), PackValue::Null),
                ("knowledge_grants".into(), PackValue::Null),
                ("table_scope".into(), PackValue::Null),
                (
                    "denied_tables".into(),
                    PackValue::List(vec![text("crm.clients")]),
                ),
                ("property_scope".into(), rules),
            ]))
        };
        let written = PackValue::Map(vec![("writer".into(), text("title_from"))]);
        let policy = delegated_visibility(&scoped(PackValue::Map(vec![
            ("city".into(), tables(text("crm.clients"))),
            ("title".into(), written.clone()),
        ])))
        .unwrap()
        .unwrap();
        assert_eq!(policy.denied_tables, ["crm.clients"]);
        let rules = policy.property_rules().unwrap();
        assert!(rules.rule("city").is_some() && rules.rule("title").is_some());
        assert!(delegated_visibility(&scoped(PackValue::Null)).is_ok());
        for bad in [
            PackValue::List(vec![]),
            PackValue::Map(vec![("city".into(), PackValue::Null)]),
            PackValue::Map(vec![("city".into(), PackValue::Map(vec![]))]),
            PackValue::Map(vec![("city".into(), tables(PackValue::Int(1)))]),
            PackValue::Map(vec![("city".into(), tables(text("")))]),
            PackValue::Map(vec![("entity_id".into(), written.clone())]),
            PackValue::Map(vec![
                ("city".into(), tables(text("crm.clients"))),
                ("city".into(), written.clone()),
            ]),
            PackValue::Map(vec![(
                "city".into(),
                PackValue::Map(vec![
                    ("writer".into(), text("a")),
                    ("writer".into(), text("b")),
                ]),
            )]),
        ] {
            assert!(delegated_visibility(&scoped(bad)).is_err());
        }
    }

    #[test]
    fn a_requested_snapshot_is_a_version_or_text_sent_once() {
        let extra = |fields: Vec<(&str, PackValue)>| {
            let fields = fields.into_iter().map(|(k, v)| (k.into(), v)).collect();
            PackValue::Map(vec![("tx_metadata".into(), PackValue::Map(fields))])
        };
        let one = extra(vec![(SNAPSHOT_KEY, PackValue::Int(4))]);
        assert_eq!(requested_snapshot(&one).unwrap(), Some(&PackValue::Int(4)));
        assert!(requested_snapshot(&PackValue::Map(vec![]))
            .unwrap()
            .is_none());
        for bad in [
            vec![(SNAPSHOT_KEY, PackValue::Null)],
            vec![(SNAPSHOT_KEY, PackValue::Bool(true))],
            vec![
                (SNAPSHOT_KEY, PackValue::Int(4)),
                (SNAPSHOT_KEY, PackValue::Int(5)),
            ],
        ] {
            assert!(requested_snapshot(&extra(bad)).is_err());
        }
    }

    #[test]
    fn a_delegated_visibility_is_parsed_and_validated() {
        assert!(delegated_visibility(&PackValue::Map(vec![]))
            .unwrap()
            .is_none());
        let visibility = delegated_visibility(&extra(PackValue::Map(vec![
            (
                "principals".into(),
                PackValue::List(vec![PackValue::String("user:a".into())]),
            ),
            ("allowed_connectors".into(), PackValue::List(vec![])),
            ("entry_strict".into(), PackValue::Bool(true)),
        ])))
        .unwrap()
        .unwrap();
        assert_eq!(visibility.principals, vec!["user:a".to_string()]);
        assert_eq!(visibility.allowed_connectors, Some(vec![]));
        assert!(visibility.entry_strict);
        for bad in [
            PackValue::String("all".into()),
            PackValue::Map(vec![("unknown".into(), PackValue::Bool(true))]),
            PackValue::Map(vec![(
                "principals".into(),
                PackValue::List(vec![PackValue::String(String::new())]),
            )]),
        ] {
            assert!(delegated_visibility(&extra(bad)).is_err());
        }
    }
}

#[cfg(test)]
mod request_identity_tests {
    use super::*;
    fn extra(value: PackValue) -> PackValue {
        PackValue::Map(vec![(
            "tx_metadata".into(),
            PackValue::Map(vec![("brainwire_request_id".into(), value)]),
        )])
    }
    #[test]
    fn durable_identity_validates_nested_metadata_and_never_silently_falls_back() {
        assert_eq!(
            durable_request_id(&extra(PackValue::String("batch-42".into()))).unwrap(),
            Some("batch-42")
        );
        for id in ["", "with space", "é", &"x".repeat(129)] {
            assert!(durable_request_id(&extra(PackValue::String(id.into()))).is_err());
        }
        assert!(durable_request_id(&extra(PackValue::Int(42))).is_err());
        assert!(durable_request_id(&PackValue::Map(vec![(
            "tx_metadata".into(),
            PackValue::Null
        )]))
        .is_err());
        let duplicate = PackValue::Map(vec![(
            "tx_metadata".into(),
            PackValue::Map(vec![
                (
                    "brainwire_request_id".into(),
                    PackValue::String("one".into()),
                ),
                (
                    "brainwire_request_id".into(),
                    PackValue::String("two".into()),
                ),
            ]),
        )]);
        assert!(durable_request_id(&duplicate).is_err());
        let mut engine = StubEngine;
        assert!(engine
            .begin_with_request_id(None, false, Some("batch-42"))
            .is_err());
        assert!(engine.begin_with_request_id(None, true, None).is_ok());
    }
}
