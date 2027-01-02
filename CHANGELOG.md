# Changelog

## Unreleased

## 0.46.0

- **A heavy statement with a long text no longer waits behind an endless flow of lighter long ones.** The
  two kinds wait in separate lines, and the turns that empty the memory for the oldest counted only
  inside its own line. On a server kept full it could wait until it was refused.
- **Benchmark kit fixes.** E2 no longer sends a constant `AND true` in the unrestricted queries, which
  kept Brainwire from reading a stored total or the index in order, and the W1 delete phase counts only
  the operations that delete. The published delete ratio is unaffected.
- **Faster reads of a neighbourhood, and more short queries per second.** What a pattern goes on to
  from a node that many rows reach is worked out once; the relationships of a hop are read together
  when their properties are asked; and with `ORDER BY ... LIMIT`, what sorts after a full page is left
  out before the rest of its row is read. A small query no longer starts a thread of its own,
  and one read by key is answered by the thread that ran it.
- **A large scan after a `WITH` that makes one row is shared out among threads**, as one that comes first is:
  a query that counts everything and then groups it takes about half the time. Averages, and sums of
  floats, are still added by one thread, and for a reader with node permissions they always are.
  That holds as well where a name is given to another node on the way, and where the sum goes to disk.
- **A chain of relationships followed from many nodes is faster** (`(m)-[:REPLY_OF*0..]->(post)` for every message of
  each person): its hops are read together, also when a condition leaves many of the nodes out, and
  threads that finish their part of a scan take over some of what is left.
- **An answer that is cut short is an error.** If the thread that runs a read dies midway, the client gets
  an error instead of the rows found so far as if they were all.
- **A small query is no longer turned away because a few large ones share out their work.** The line for query memory
  counted every thread of a query, so sixteen of them could fill it; it counts queries now. When every
  query waits, a light one is not the one refused, and small scans are split among threads only while
  there are CPUs free.
- **`x IN list` is as fast on a long list as on a short one** when the list is a parameter, or came from
  `collect()` or a `WITH`: it is looked up, not read from the start for every row, and rows share the
  list instead of copying it.
- **The order you write the patterns of a `MATCH` in matters much less for speed**: the engine starts from what is found
  by key or index and joins the rest to it, and picks the end of a pattern with less to read. Rows
  without `ORDER BY` may come in another order. See
  [How queries are planned](docs/local-cypher.md#how-queries-are-planned).
- **Label alternatives in a pattern comprehension**: `[(a)--(b:Person|Company) | b.name]`.
- **Graph algorithms need far less memory.** `algo.*` keep 4 to 12 bytes per relationship instead of 150 or more, and
  `graph.*` 8, with the same results, so graphs of tens of millions of relationships fit in a small
  server. `graph.*` accept up to 10 million nodes and 1 billion relationships when asked. New and
  experimental: `graph.distances` (weighted shortest distances) and `directed: true` in
  `algo.triangleCount`. See [Memory](docs/graph-algorithms.md#memory).
- **`CYPHER strict=true` before a query, experimental,** refuses what openCypher refuses and Brainwire otherwise
  answers, such as a mistyped variable in a pattern condition. Off by default. See
  [Strict openCypher](docs/local-cypher.md#strict-opencypher).
- **Named metrics over a graph, experimental** (`brainwire.metrics`, and two MCP tools with `--metrics`). A catalog says
  what "revenue" is; a request splits it by what a path reaches, each record counted once in a group and
  once in the total. Replaces the `semantic_metrics` example and its catalog format. See
  [Named metrics](docs/semantic-metrics.md).
- **`brainwire vgraph draft` proposes a mapping, experimental** for a DuckDB file, a DuckLake or files: keys and
  relationships from what the source declares, otherwise from names checked against the data, each
  with a reason and a confidence. It creates nothing. See
  [Draft it from the source](docs/virtual-graphs.md#draft-it-from-the-source).
- **`CALL db.changes(from, to)` lists what changed, experimental** on a virtual graph over DuckLake between two
  versions or dates: nodes and relationships added, changed and removed, with the names of the
  changed properties, as the reader may see them. See
  [What changed](docs/virtual-graphs.md#15-what-changed).
- **A virtual graph over DuckLake answers as it was, experimental,** at a snapshot or a date, for one transaction
  (`brainwire_snapshot` in its metadata) or fixed in its definition. A restricted reader needs access
  both then and now, also on a graph already fixed at a version. See
  [Read the past](docs/virtual-graphs.md#14-read-the-past).
- **Import a Neo4j or FalkorDB graph with one command, experimental** (`python -m brainwire.graph_import`). It reads the
  schema, copies nodes and relationships through a bulk session in bounded memory, recreates the indexes
  Brainwire supports, lists what does not carry over, and `--verify` compares counts and a digest of every
  property. See [Import a graph](docs/import-graph.md).
- **`brainwire acl verify` tests a restricted login on your own graph.** It asks your queries as that
  login and again on a copy without what the login may not see, and says which answers differ and
  which would have noticed a missing check. For an application that sends the visibility of each
  caller, `--visibility` tests one of them. See [Test it on your own graph](docs/node-acl.md#test-it-on-your-own-graph).
- **Connected evidence for a question in one call, experimental** (`db.context.query`). It searches the full-text
  and vector indexes, spreads from the hits over their relationships and returns the best records
  with the path to each. See [Connected evidence](docs/context-query.md).
- **Take a Cypher result to DuckDB, DuckLake, Arrow and Parquet from Python** (`brainwire.lake`, extra
  `lake`). A query streams in batches; `to_table` replaces, appends or merges in one transaction and
  writes nothing when a merge finds no change; `cypher_table` lets SQL join it with lake tables. See
  [Export to the lake](docs/lake-export.md).
- **Memory a query frees goes back at once.** Buffers of 1 MiB or more used to stay with the process
  for some seconds after they were freed. A container of 512 MB could be killed for them while many
  clients built long texts. Loads peak lower too, and queries take the same time.
- **A variable-length pattern whose end has an indexed property** (`-[:KNOWS*1..3]-(f:Person
  {firstName: $n})`) asks the index which nodes can match once it has reached a few hundred,
  instead of reading each one. Closing a circle on the way no longer builds the path of each.
- **Nodes at the end of a hop are read in groups.** When a query uses a property of the nodes a hop
  leads to, up to 32 of them are read in one call, except those already in memory. Same order.
- **Reading a node no longer reads the clock.** RocksDB timed each read for a statistic nobody saw.
- **`shortestPath` and `allShortestPaths` search from both ends**, the smaller side first, and stop
  where they meet, instead of reading everything around the first node. Between several shortest
  paths, `shortestPath` may return another one than before.
- **"Who is within three hops" visits each node once.** `MATCH (a)-[:KNOWS*1..3]-(b)` followed by
  `DISTINCT b`, or by `min(length(path))` for each `b`, walked every way to every node. It now
  searches breadth first when nothing else reads the relationships, with the same answers. Without
  `ORDER BY` the rows may come in another order.
- **Release builds are optimized across the whole program** (thin LTO, one codegen unit): a smaller
  binary, and speed that no longer depends on how the compiler splits the code. They take longer.
- **Multi-hop queries use more than one core.** A `MATCH` that runs once for each of many rows, as
  after `WITH DISTINCT friend`, is split between threads when it feeds an aggregate, a sorted page
  or the result; before, only the scan of a large label was. The order of the rows is the same.
- **`ORDER BY ... LIMIT` reads the other columns only of rows that can reach the page.** The sort
  keys are read first, and a row already past the page is dropped there.
- **A key is looked up in every label when the pattern does not name one.**
  `MATCH (n:Post|Comment {entity_id: $id})` and `MATCH (n {entity_id: $id})`, with `=` or `IN`,
  read the whole graph and now read only the nodes with that key. Same answers, in the same order.
- **`toUpper`, `toLower` and `round` answer the same on a virtual graph as on a stored one.** `toUpper('ß')`
  is `SS` and `round(0.15, 1)` is `0.2` on both: they are now the same code, not the source's own function.
- **Conversions and aggregates that differed from Neo4j.** Found by running 110,000 random
  statements on both, 8,000 of them writes compared by the whole graph they left. `stdev` and
  `stdevp` of no value are `null`, not 0, and of equal values exactly 0. `trim`, `ltrim`, `rtrim`
  and `btrim` keep no-break spaces, on virtual graphs too, and `toFloat` reads `NaN` and `Infinity` only in that spelling.
  `<` and `>` of two durations are always `null`, and a duration to or from a `time` with another
  offset no longer loses a day. What still differs is in [local Cypher](docs/local-cypher.md) and
  [regular expressions](docs/cypher-regex.md).
- **Backups can go to Google Cloud Storage and Azure Blob Storage, not only S3.** The same helper,
  commands and bucket layout, chosen by the URL: `s3://`, `gs://` or `az://`. Each store has
  create-only writes, a compare-and-swap lock and checksums, and existing S3 backups still
  restore. A new `--lock-timeout` takes over the lock of a run that died sooner than an hour, for
  copies every few minutes. Tested against MinIO, and against the fake-gcs-server and Azurite
  emulators; not against the cloud services themselves. See
  [object storage backup](docs/object-storage-backup.md).
- **Choose how available the database is with variables.** `BRAINWIRE_AVAILABILITY_MODE` is `off`
  (the default, and nothing changes), `standby` or `quorum`, and every setting of the two
  experimental modes is a variable or a line of `brainwire.toml`; `config show` tells where each
  came from. `--standby-config` and `--cluster-config` still work, and a file that disagrees with a
  variable stops the start. The heartbeat, the election timeout and the hand-over of three voters
  can be changed within safe bounds. `brainwire status` says for every mode what this server is,
  whether it is healthy, who leads, who is behind and what to do next. New: a Compose file for a
  standby, and a Kubernetes manifest for three voters that was not run on a cluster. A voter can
  now be provisioned on a new ext4 volume, whose `lost+found` made it refuse. See
  [how available the database is](docs/availability.md).
- **Less work for each batch of rows.** The strings of query parameters are used as they came
  instead of being copied, twice for `db.bulk.*`. Sending relationships in large batches
  takes less CPU on the server.
- **Experimental quorum replication goes on by itself in more cases.** The log is cut and no longer
  stops writes at `max_log_bytes`; a voter that fell behind it copies the leader. With the new
  optional `bolt_address` of each peer, every voter routes `neo4j://` drivers to the leader, and
  managed transactions survive a leader change as a pause. A leader hands over on SIGTERM. A write
  whose leader was lost is settled by the next one instead of staying unknown, except when the
  process that took it died. `cluster replace` rebuilds a voter that lost its disk, and
  `cluster provision --from` starts the three voters from a loaded standalone server. A request ID
  is now remembered for 1,000,000 log entries, not for ever. Upgrade the three voters together; an
  earlier version does not open a log that was cut. `cluster ontology` changes the ontology of a
  graph on all voters at once, and `deploy/compose.quorum.yaml` starts three voters in containers.
  See [what is not covered](docs/quorum-replication.md#what-is-not-covered).
- **Large writes that arrive together wait for each other.** When the memory for queries was full,
  a write was refused and its client had to send it again. The first statement of a transaction now
  gives its memory back, waits for room and runs again before it is answered, as reads already do.
  See [waiting for memory](docs/query-allocation-guards.md#waiting-for-memory).
- `db.bulk.status()` lists the sessions of its own database, as documented, not of every one.
- **A very long statement keeps to its limits.** Planning now stops at the statement's timeout, and a
  long chain of `UNWIND` is planned in time that grows with its length, not with its square. The
  rows a pattern of many hops holds while it runs count in `memory.query`, so one that does not fit
  is refused instead of taking the server's memory.
- **A server goes on when nobody reads its log.** After the process that read its log had died, a
  statement could fail with `query worker stopped` and a shutdown ended with an error.
- **A server of the examples grows with its container.** `deploy/compose.yaml`, the Swarm file and
  the Kubernetes manifests pinned the cache and the query memory, so a larger container did not
  make them larger. They now follow its memory, and `BRAINWIRE_CONTAINER_MEMORY` sets it for
  Compose. With the 2 GiB of the examples the cache goes from 256 to 512 MiB. See
  [give it more memory](docs/orchestrators.md#give-it-more-memory-cpu-or-disk).
- The audit log keeps no text of a statement with a comment that never closes: the words of the
  comment were written as if they were names.
- **Experimental: a standby server.** `serve --standby-config` keeps a copy of every stored graph on
  a second server, over mutual TLS and a shared token, a moment behind the primary. The standby
  compares the content of both sides all the time, and `brainwire standby status` and the metrics
  tell how old each copy is. `brainwire standby promote` makes it the primary by hand, after it has
  said what each copy holds; there is no automatic failover. It is asynchronous: the last commits
  before a loss can be missing. Off by default. See [standby](docs/standby.md).
- **A client that vanished is noticed.** A computer that lost its power or its network left its
  connection, its transaction and its locks until `server.io_timeout_ms`, and a running query until
  its end. The server now turns on TCP keep-alive: after a silent minute the system asks, and after
  another without an answer the connection ends. It costs a packet a minute for each idle
  connection. The warning about sessions without a login comes once and not for every session.
- **The real client behind a proxy, and a limit for each address.** Both are off by default, and
  nothing changes without them. `server.proxy_protocol_from` lists the proxies that send a PROXY
  protocol v2 header; from these it is required, and the audit log then shows the client and not
  the proxy. `server.max_connections_per_peer` limits the connections of one address. See
  [connection limits](docs/connection-limits.md#the-real-client-behind-a-proxy).
- **The server says why connections end, and when its certificate expires.** New metrics:
  `brainwire_connections_closed_total{reason}` and
  `brainwire_tls_certificate_expiry_timestamp_seconds`, with alert rules and dashboard panels in
  `deploy/monitoring`. Before, a client that failed at TLS, at the handshake or by a timeout left
  no trace. The log now has a line for it with the address, at most one a minute for each reason,
  and warns from three weeks before the certificate expires. The line for a failed `accept()` has
  the same limit. See [metrics](docs/metrics.md#why-connections-end).
- **A thread that the system does not start fails one request, not the connection.** At the limit
  of threads of a container or user, a new connection was closed without a word, and a query could
  end as an unknown error. Now the client gets
  `Neo.TransientError.Request.NoThreadsAvailable`, which drivers try again, and
  `brainwire_threads_refused_total` counts it. A connection takes its query thread with its first
  query, so one that only logs on needs none.
- **A query that runs or waits for minutes keeps its connection.** Load balancers and firewalls
  close a connection that is silent for a while, often one minute. The client then saw a broken
  connection, and the query went on. Now the server sends an empty chunk every 10 seconds while a
  request runs or waits; Bolt has it for this (`NOOP`), and drivers skip it. 10 seconds leaves room
  for the shortest usual limits. Idle connections get none and are the driver's to check.
- **A shutdown ends what is still open instead of dropping it.** After `server.shutdown_grace_ms`
  a running query went on for seconds, its client saw only a closed connection, and the process
  could exit with code 1 without closing the graphs. Now queries are cancelled, open
  transactions roll back, each client gets a transient error that drivers try again, a `COMMIT`
  that began is finished and answered, and the exit code is 0. It is 1 only when a session did not
  end within 5 more seconds. What takes effect at once, such as `CREATE DATABASE`, a bulk load or
  the batches of `CALL { } IN TRANSACTIONS`, is answered with its result, or with
  `CommitOutcomeUnknown` when it was stopped, and never as rolled back. The default grace stays 8 seconds, because `docker stop` kills
  after 10. The Compose, Swarm and Kubernetes files, which allow 60 seconds, now set 40, and the
  Kubernetes ones wait 5 seconds in `preStop` for the endpoint to leave the Service. See
  [termination](docs/termination-recovery.md).
- **A full server stays healthy.** With every connection in use the health probe was turned away
  too, so an orchestrator restarted a server that worked. Eight places are now kept for the probe
  of the same computer or container. They cannot be used for anything else and are not counted in
  `server.max_connections`. The liveness probe of the Kubernetes manifests is now `handshake`,
  which needs no login: with `live`, a changed health credential restarted the server. See
  [connection limits](docs/connection-limits.md#health-probes-of-a-full-server).
- **A function charges a large value before it builds it.** Texts, lists and JSON made by
  functions, operators, regular expressions and aggregations now take their place in `memory.query`
  first, so statements that ask for too much are refused with nothing allocated. No statement needs
  a larger limit than before, except that `min` and `max` now count the value they hold, and
  several (`string.join`, `toJSON`, `||`, the regular expression functions) need less. A
  long `collect()` or DISTINCT set that spills goes to disk in pieces and not through a copy in memory.
  See [large values](docs/query-allocation-guards.md#large-values).
- **A long query text is charged like the rest of its statement.** Its tokens and its tree take their
  place in `memory.query` before they are built, and a text may have `server.max_query_text` bytes
  (16 MiB by default; parameters do not count). Many clients with very long texts now wait their turn
  holding nothing, short queries go on, and the server stays up. Memory that a finished query freed
  goes to the next one at once, not after some ten seconds. **Upgrade note:** a text of
  literal values may now meet the limit of one statement. With the defaults of a 512 MiB server
  (`memory.query` of 128 MiB) the longest that run are `UNWIND [{id: …, name: …, city: …}, …]` of
  1.8 MiB (39,000 rows), `IN [ids]` of 3.4 MiB (164,000 ids) and a list of one-digit numbers of
  0.5 MiB (290,000); they grow with `memory.query`. Send longer lists as parameters. See
  [long query texts](docs/query-allocation-guards.md#long-query-texts).
- **Waiting messages no longer wait for each other.** When large messages held all of
  `memory.ingress`, the youngest gave way only if no other message came after it. It now does at once.
- **A bulk load fits its server.** Without `budgetBytes` a session takes a third of `memory.limit`, at
  most 1 GiB (as before from 4 GiB of memory up), and when the server gets short of memory it writes
  its rows to disk early instead of stalling. A load of 450 MB finishes in a container of 512 MiB with
  the defaults, and stores the same content. See
  [bulk load](docs/online-bulk-load.md#any-size-in-bounded-memory).
- **Many long scans at once take little memory.** What they read ahead (2 MiB each) is now bounded for
  all of them together, by an eighth of `memory.cache`; the scans beyond that read ahead less. See
  [what a long scan reads ahead](docs/memory-defaults.md#what-a-long-scan-reads-ahead).
- **Metrics tell who holds the memory.** `GET /metrics` has memory by holder and what nobody accounts
  for, blocks found in the cache by kind, refusals by reason, bytes written to disk by sorts, bulk
  loads, the allocator, the container and files that wait for compaction, with three alerts and six
  panels. See [metrics](docs/metrics.md).
- **An empty graph costs less memory.** The counters of RocksDB, 1.3 MB for each graph, are now one set
  for the server. `blockCacheDataHits` and `blockCacheDataMisses` of `db.memory()` count all graphs.
- **Indexes of a label build together, and long texts take little room in them.** Indexes created
  one after the other share one read of the label: 8 of them over 500,000 nodes took 4.5 s instead
  of 12. A text over 256 bytes is kept as its beginning and a digest: an index over 100,000 texts of
  4 KB went from 292 MB to 7 MB, with the same answers. An index made by an earlier version keeps
  its form until it is dropped and created again. See [indexes](docs/indexes.md).
  **Upgrade:** an earlier version cannot keep such an index right, so from the first index created
  by this version on, it refuses to open the graph (it names `scalar_index_v3`), also after that
  index is dropped. Take a checkpoint first if you may go back. Graphs with only older indexes
  open in both versions; there the earlier one drops the synonyms and the property descriptions of
  the schema when it next changes it.
- **`ORDER BY` an indexed property with a `LIMIT` reads only the page.** The index is read in order,
  either way, and the read stops at the last row: the 10 best of a range of 5,000 nodes, in a label
  of 1,000,000, took 0.04 ms instead of 10. See
  [the first rows in the order of an index](docs/indexes.md#the-first-rows-in-the-order-of-an-index).
- **Checkpoints may live on the volume of the graphs**, in `.checkpoints` inside `server.data_dir`:
  hard links, so one takes a moment and almost no disk. See [checkpoints](docs/checkpoints.md).
- **A ready Grafana dashboard and Prometheus alert rules.** `deploy/monitoring/` has a dashboard
  (health, traffic and time, memory, connections, audit log), rules for the alerts in the metrics page
  with tests, and a small Compose file that runs Prometheus and Grafana on this computer. See
  [metrics](docs/metrics.md#dashboard-and-alerts).
- **Permission changes wait for their turn like other writes.** `db.setNodeAcl` and `db.setNodeAcls`,
  sent on their own, could fail with `Transaction.Outdated` when the index job or another writer of
  the node committed first. See [transactions](docs/transactions.md#writers-of-the-same-nodes).
- **The official Neo4j drivers are tested in CI.** JavaScript, Java and Go (versions 5 and 6) run a
  set of checks against a server with authentication and TLS on, and [a new page](docs/drivers.md)
  lists what differs from Neo4j: Bolt 5.4, no Point type, one-server routing, other limit codes.
- **What a restricted reader cannot see no longer shows in ids and limits.** `id()`, `elementId()`
  and the ids of returned nodes and relationships are scrambled for a reader with permissions
  (stable, unique, below 2^53, and they work in `WHERE id(n) = $id`), so they do not tell how many
  nodes exist. The memory limit of its full-text searches and `graph.*` calls, and the row limit
  of a live warehouse table, count only what it sees. Unrestricted callers see no change, and
  stores of earlier versions open as they are. An id saved by a restricted reader under an earlier
  version no longer matches: use `entity_id`. See
  [the property and where it ends](docs/node-acl.md#the-property-and-where-it-ends).
- **A restricted reader's `EXPLAIN` depends on the query, the schema and its permissions, and on no
  data.** Where the way to read is picked by what the graph holds, the plan says that it is chosen
  at run time. Over an attached source, the `snapshot` and `cache` columns are null for that reader
  and the SQL names no version. Readers who see everything get the plan they got before. See
  [the property and where it ends](docs/node-acl.md#the-property-and-where-it-ends).
- **A permission check costs the same for a reader with 1 principal and with 5,000.** It grew
  with the number of principals: counting 400,000 nodes took 0.09 s with 1, 0.4 with 500 and 4.6 with
  5,000, and takes about 0.1 with any of them. One hop over 2,000 relationships with 500 principals
  went from 5 ms to 1.
- **Whether an expression fails no longer depends on nodes the reader cannot see.** What an index
  answers is tested before the other conditions of a node or relationship, so the same query raises
  its error, or does not, from an index, from a scan and from several threads. A `sum` of integers
  fails when the whole of it does not fit, not when a part of it does not. See
  [the property and where it ends](docs/node-acl.md#the-property-and-where-it-ends).
- **`ORDER BY n.entity_id` with a `LIMIT` puts the nodes created without one last**, as any order
  does with null. They came before the ids that do not begin with an ASCII character.
- **`ORDER BY c.entity_id` with a `LIMIT` sorts by the column `c`** where `WITH ... AS c` gave the
  name of a node to another value. It sorted by the node.
- **Virtual graphs: `sources` of a relationship also count when it lives in its node's own table.**
  A relationship or link kept in a column of the node's table now follows its own `sources` for a
  reader with a `table_scope`, as one in a table of its own did. See
  [the table axis](docs/guides/virtual-acl.md#the-table-axis).
- **Virtual graphs: a restricted reader keeps the rows of an `OPTIONAL MATCH` that found nothing.** An
  expression that can fail (a division, a function), asked of the absent node after a `WITH`, was null
  for that reader, so `coalesce(1 / n.x, 0)` was null and `1 / n.x > 5 OR n.x IS NULL` lost the row.
- **Virtual graphs: `stDev` of a property that is also the group key, beside `sum` or `count`, answers on
  Redshift and Databricks.** It failed with a binder error.
- **Hybrid graphs: a link with `constants` no longer shows its key columns as properties** when a query
  crosses the same type twice (`MATCH (a)-[r:T]->() MATCH (a)-[s:T]->() RETURN r`).
- **Bulk load: a repeated node row without `acl` keeps the node's permission.** The last row decided
  it before, so a row that only changed properties left the node without one. See
  [bulk load](docs/online-bulk-load.md#keys-that-come-more-than-once).
- **Logins and the TLS certificate change without a restart.** The server reads the policy and
  certificate files again every 5 seconds. A login that was removed, or lost a grant, ends its open
  connections and their transactions; the others notice nothing. A broken file changes nothing. See
  [change logins while the server runs](docs/bolt-auth.md#change-logins-while-the-server-runs).
- **Log in with a token of your identity provider.** With `jwt.jwks_file`, `jwt.issuer` and
  `jwt.audience` a client may log in with a signed token (JWT, `bearer` in the Neo4j drivers), checked
  against the provider's public keys in a local file. The token only names the login: a principal must
  accept it with a `jwt_subject` in the policy, and its grants stay there. The session ends when the
  token expires, or when its key leaves the file. Off by default, and policy files of earlier versions
  need no change. A policy that uses `jwt_subject` is refused by earlier versions, so take it out before
  you go back to one. See [token login](docs/token-login.md).
- **Metrics for Prometheus.** `server.metrics_listen` answers `GET /metrics` with connections, statement
  times, failures, memory and disk. Off by default. See [metrics](docs/metrics.md).
- **Audit and slow-statement log.** `audit.file` turns on a file of JSON lines, readable by its owner
  only: logins, refused statements, writes and changes of schema, databases and permissions, and with
  `audit.slow_ms` the slow statements. Values and parameters are left out, and it rotates by itself.
  Off by default. See [audit log](docs/audit-log.md).
- **`serve --refuse-empty`** stops a server whose data disk is missing or empty, instead of starting
  with an empty database.
- **`auth init --graph '*'`** (or `prefix*`) makes an administrator of every graph, also of those
  created later.
- **A reader limited to some tables no longer sees the others in `SHOW INDEXES` and `db.indexes()`**,
  which named the labels and properties that `db.labels()` already left out. For such a reader
  `db.labels()`, `db.relationshipTypes()`, `db.propertyKeys()` and `db.schema()` stop at the first
  readable example of each type, where they read the whole graph.
- **Backups include virtual graphs**, as the definition that `CALL dbms.vgraph.show(name)` returns,
  and `s3_backup.py retire` ends the alert for a graph that was dropped on purpose.
- **The schema explains itself in business words.** An ontology may give each type `synonyms` and
  each property a description, and `db.schema()` and the agent tools return them. See
  [descriptions](docs/ontology-descriptions.md).
- **Incremental backups to object storage.** `examples/python/s3_backup.py` checkpoints every graph of a
  running server and uploads only the files the bucket lacks, so a daily backup sends what changed and
  a graph of any size fits (no second local copy; files above 5 GB go in parts). It also has `status`
  for an alert, `restore` and `prune`. See [object storage backup](docs/object-storage-backup.md).
  Copies made with `s3_checkpoint.py` still restore.
- **A bulk load of any size runs in the memory of its budget.** A `db.bulk.*` session and
  `vgraph materialize` kept every node key, and every end node found in the database, in memory,
  and refused a load whose keys or sorted runs did not fit. They now look keys up on disk through a
  cache of fixed size and merge their runs, so size costs disk and time only. `db.bulk.begin`
  returns `boundedMemory: true` for a client to know, and `db.bulk.status` shows `scratchBytes`.
  See [any size in bounded memory](docs/online-bulk-load.md#any-size-in-bounded-memory).
- **A bulk load never stores two relationships for one merge key.** Up to 0.45 a key sent twice
  without `repeated: true`, or written by a `MERGE` during the session, did, and every later
  `MERGE` of it failed. Both now refuse the load. See
  [which rows need the flag](docs/online-bulk-load.md#keys-that-come-more-than-once) and
  [how to find and repair such a key](docs/online-bulk-load.md#two-relationships-with-one-merge-key).
- **Dropping a database ends its bulk session.** A database created with the same name takes none
  of its rows.
- **Several connections feed one bulk session side by side:** only adding a batch takes turns.
  Publish keeps the database in service while it merges, so 2 million relationships without a
  merge key take it out of service for some 20 ms, not 1.5 s. The node and relationship counts
  stay exact after a publish, so nothing is recounted.
- **Create and drop graphs while the server runs:** `CREATE DATABASE`, `DROP DATABASE` and
  `SHOW DATABASES`. A grant such as `"customer_*": "write"` covers graphs made later, and a policy
  holds up to 1,024 principals, not 64. `brainwire db create` opens only what it needs, so the
  300th graph takes as long as the first. A start opens up to 16 graphs at once. See
  [multiple graphs](docs/multi-graph-backoffice.md#create-and-drop-graphs-while-the-server-runs).
- **More clients at once:** `server.max_connections` sets the limit, 256 by default and up to
  10,000. It was fixed at 64.
- **Many clients writing the same nodes wait for each other on the server.** A statement that
  meets another writer of the same node waits its turn and runs on what that one committed. It used
  to fail at COMMIT with `Transaction.Outdated`, and the driver slept a second or more. It covers a
  query on its own and a transaction whose first statement writes. See
  [writers of the same nodes](docs/transactions.md#writers-of-the-same-nodes).
- **Short queries stay fast beside long ones.** A read over a whole label uses every CPU, so a few
  of them made each point read wait. A read that has run for 50 ms now leaves short statements the
  CPUs they need, up to half of them. With no short statement around it runs at full speed. The
  time it steps aside does not count in `server.query_timeout_ms`. See
  [short and long queries](docs/limits.md#short-and-long-queries).
- **An agent can explore a graph it does not know.** The [MCP server](docs/agent-mcp.md) gains
  `brainwire_schema`, `brainwire_search` and, with `--allow-cypher`, `brainwire_cypher`: read-only,
  bounded, under the reader's permissions, with the server's message when the query is wrong.
- **A read-mode transaction no longer creates or drops graphs.** `CREATE DATABASE` and
  `DROP DATABASE` ran in one when the user was an administrator; they are now refused like any write.
- **The image is based on Debian 13**, and CI and releases refuse an image with a high or critical
  vulnerability that has a fix. It also carries the S3 backup helper, in `/opt/brainwire/backup`.
- **Search by words and by meaning in one call**: `ContextClient.search` takes a `vector_index` and
  a `vector`. `docs/vectors.md` has the plain Cypher query behind it.
- **`SHOW INDEXES` alone lists every index**, as in Neo4j. It hid full-text and vector indexes, and
  its columns are now those of `SHOW ALL INDEXES`; `CALL db.indexes()` keeps the old ones.
  `SHOW CONSTRAINTS` is accepted and answers no rows.
- **`db apply-ontology --dry-run`** checks an ontology and lists what it would change, without
  writing anything.
- **Housekeeping scans cost less on huge and on idle graphs.** The periodic scan read every graph in
  full every six hours. It now skips a graph nobody wrote to, spaces the scans of a huge one by the
  time they take, and no longer delays freeing a full disk.
- **Many graphs on a host with the usual limit of 1,024 open files.** The server stopped at the 58th
  graph there, though the system allowed more. It now raises its own limit to the most the system
  allows, and warns at the start when that is low. A `CREATE DATABASE` that failed half way no longer
  keeps the name taken.
- **`brainwire db check` audits a large graph in minutes, not hours.** It looked each record up in
  the other families; it now reads every family in order, side by side, and compares sums. Only a
  difference makes it look the records up, to name the wrong one. It also no longer keeps every
  node id in memory.
- **A heavy query that made way for others no longer fails when they finish at that moment.** It
  answered `shared query memory pool exhausted` instead of starting again.
- **A power cut can no longer damage the state of `vgraph materialize`.** Its files are synced
  before the next run may trust them.
- **A graph whose logs were deleted is refused instead of opening without its latest writes.** The
  error says how to go on. A graph without its file `CURRENT` is reported as damaged; it was
  reported as not found.
- **Schema statements sent one after the other no longer fail with `Transaction.Outdated`.** After
  `CREATE INDEX`, the job that builds the index changes the catalog too, and the next statement
  could lose to it. They now wait for each other.
- **Large changes in batches:** `CALL { ... } IN TRANSACTIONS OF n ROWS` commits every *n* rows, so
  deleting or updating millions of nodes takes the memory of one batch. `ON ERROR CONTINUE | BREAK
  | FAIL` and `REPORT STATUS` work as in Neo4j. See
  [large changes](docs/local-cypher.md#supported-cypher).
  An index created or dropped meanwhile does not stop it.
- **Writes inside `CALL { }`, and `FOREACH`.** Both were refused. A subquery can also call the
  procedures that only read, such as a vector search for each row.
- **Search anywhere in a query.** `db.index.fulltext.queryNodes` takes its words from the row and
  can follow a `MATCH`; it had to come first. What a text or vector search, or a graph algorithm,
  returns can be written in the same query, such as linking each node to its nearest ones.
- **A relationship between two known nodes is looked up, not searched for.** When a pattern names
  both ends (`(a {entity_id: $a})-[r:T]->(b {entity_id: $b})`, or two nodes matched before), the
  hop goes to that pair in storage order instead of reading every relationship of the first node.
  On a node with 80,000 relationships, 2,000 such lookups went from 29 s to 0.03 s. `MERGE` of a
  relationship already worked this way; reads, `DELETE r` and `WHERE (a)-[:T]->(b)` now do too.
- **`collect` followed by `UNWIND` costs the length of the list.** The list was copied into every
  row it made: 20,000 items took 6 to 18 s, and now take well under a second. A collected list
  also takes half the memory in its row.
- An index on a label or relationship type that does not exist says so. The message was only
  its name.
- A relationship index can be created again right after it is dropped. The statement used to be
  refused, as a mistake of the caller, until the background cleanup of the old one ended.
- **Release images are signed and list their components.** `cosign verify` proves that this
  repository's release workflow built the image, and each architecture carries a signed SPDX
  list of its packages and Rust crates. See [how to check](docs/container.md#check-the-image-before-you-run-it).
- The build fails on a dependency with a known vulnerability, and its actions are pinned to
  exact commits. The unmaintained `rustls-pemfile` is gone.
- **A damaged database no longer takes the others down.** The server starts, names it in the
  log, and answers `Neo.DatabaseError.Database.UnableToStartDatabase` for it alone. Damage to
  the default database, a lock or a full disk still refuse the start. See
  [starting after a crash](docs/durability.md#starting-after-a-crash).
- **A checkpoint to another disk no longer stops the graph.** It held the commit lock while it
  copied every file: 26 s without a read or a write for 3 GB. It now holds it only to capture the
  data with hard links. See [checkpoints](docs/checkpoints.md).
- `checkpoint_backup prune --keep N` deletes old backup copies and never the newest N that verify.
- With the disk almost full, deleting still works: it may use half the space kept in reserve.
  Housekeeping then gives the space of the write-ahead log and of the deleted rows back even while
  writers keep trying, so writes resume without a restart.
- A checkpoint interrupted by a crash is removed at the next start. Its `.tmp` directory used to
  stay and keep the space of deleted data.
- The background check for orphaned entries reads each node once instead of once per entry.
- An environment name that looks like a setting and is not one, such as `BRAINWIRE_DATA_DIR`,
  now gets a warning with the name probably meant. It was ignored in silence, and the data went
  to the default directory.
- With authentication on, the server no longer tells its exact version before the login.
  `CALL dbms.components()` still does after it.
- **A property can be hidden by the table that wrote it.** On a node merged from a readable and
  a blocked table, `property_scope` in the read policy makes the blocked table's properties read
  as null everywhere: filters, sorts, aggregates, maps, returned elements, and index, full-text
  and vector searches. `denied_tables` hides every node and relationship a table wrote, whatever
  else grants it. `dbms.components()` has a second row naming the policy fields the server
  applies. A virtual graph applies both when every element names its one source table, and
  [refuses such a reader](docs/guides/virtual-acl.md#property-rules-and-denied-tables) otherwise.
  Policies without the fields behave as before. See [node access](docs/node-acl.md#hiding-a-property-by-the-table-that-wrote-it).
- **Reads over several hops cost about 2 to 16 times less CPU.** A quarter of `memory.cache` now
  keeps hot node rows, relationship lists and access lists ready to use, and a query that only
  counts its last hop no longer builds a row per match. On 200,000 nodes and 3 million
  relationships in cache: three hops with a sum 474 to 117 ms, three hops with a count 58 to
  4 ms. When the graph is much larger than the cache there is little or no gain. Access is still
  judged on every read. See [measurements](docs/stored-read-performance.md#hops-in-memory) and
  [hot nodes](docs/memory-defaults.md#hot-nodes-and-relationship-lists).
- **A statement too large for `memory.query` is a client error.** It answers
  `Neo.ClientError.Statement.MemoryLimitExceeded` (it was the transient `MemoryPressure`),
  so a driver reports it at once; writing one 128 MiB text took 50 seconds of useless
  retries. The hint with `reason=statement_limit` and the sizes is the same.
- **A request may decode to 256 MiB** (it was 64 MiB), the size it may already have on the
  wire, so a text over 64 MiB needs no server setting other than memory. The shared
  `memory.ingress` pool bounds all requests together, as before.
- **`SHOW INDEXES` as in Neo4j:** `SHOW ALL | RANGE | FULLTEXT | VECTOR INDEXES`, `YIELD *`,
  `WHERE` without `YIELD`, and `YIELD` without `RETURN`. On its own it keeps its columns.
- `rand()` comes from a random generator. It came from the clock, so two calls in the same
  tick gave the same number.
- **An index on a list property finds its elements:** `'deploy' IN n.tags` reads the index
  instead of the label. An index made before v0.46 holds no lists: drop it and create it
  again to serve them.
- **Long pattern queries over many rows are faster.** What the first hops of a pattern reach is
  shared out among threads, not only the nodes of a large label. Rows that share the start of a
  pattern walk it once, a node that keeps being asked whether it is joined to others is
  answered from memory, the next hop of a batch of nodes is read in one call, and a row that
  fails its `WHERE` is not copied. Answers, permissions and row order do not change.
- **An index no longer slows a query down when a value is common:** an equality, range or list
  lookup that names more than one node in 16 of a large label is read by the parallel scan.
- **`db apply-ontology` no longer refuses a new index with more than 100,000 entries.** The
  background job of `CREATE INDEX` builds it, and queries scan until it is online. An index
  that an ontology no longer declares gives its disk space back, and an index can be created
  again right after it is dropped.
- **Phrases, prefixes and typing errors in full-text search:** `"falha no deploy"` finds the
  words side by side, `depl*` every word that starts so, and `deplyo~` (or `deplyo~1`) every
  word at most two edits (or one) away, alone or after `+` and `-`. Existing indexes answer
  them as they are.
- **Emoji can be searched:** the full-text analyzer `standard-emoji` keeps each emoji as a
  term. The default analyzer still drops them, so existing indexes do not change.
- **Document grants no longer slow every read.** A reader whose policy carries document
  grants, even an empty list, had each node read and decoded in full to learn whether it is
  a document. Its ACL row now settles most nodes, and only that one property is read for the
  others.
- **Full-text search is fast for restricted readers.** Every search judged every document of
  the index, so a rare term over a million messages passed the 30 s limit. It now judges only
  the documents that hold a term of the query. Behaviour change: the scores of a restricted
  reader are measured on those documents, not on every document it can see, so their scale
  changes; a hidden document still moves nothing.
- **A number range uses the property's index:** `m.created >= $a` and `m.created < $b`, alone or
  together, read every node of the label. An index made by an older version serves only a range
  with two bounds, because it leaves out the infinities: drop it and create it again to serve
  the others.
- **Dates, times and durations in properties.** `SET c.ends_at = date('2027-01-31')` works, on
  nodes and relationships, inside lists and maps, from drivers, `db.bulk.*` and the Python
  client, and every value comes back exactly, with its zone. An index on the property serves
  `=`, `IN` and ranges (durations: `=` and `IN`). It was an error asking for ISO text.
  **Upgrade:** nothing changes for a graph until the first of these values is committed. From
  then on an older server refuses to open the graph (it names `temporal_values_v1`), so take a
  backup first if you may go back. With replication, upgrade every replica before you store one:
  an older replica refuses the write. ISO text already stored stays text and does not equal a
  date; see [stored dates](docs/local-cypher.md) to convert it.
- **Vector search.** `CREATE VECTOR INDEX` and `db.index.vector.queryNodes` as in Neo4j, or
  `db.idx.vector.queryNodes` as in FalkorDB, plus `vector.similarity.cosine` and
  `.euclidean`. Scores are exact, own writes are found inside their transaction, and the node
  ACL is judged before the `k` are cut, so a reader always gets the `k` nearest nodes they may
  see. See [vector search](docs/vectors.md). **Upgrade note:** the first vector index changes
  the store's format, and an older version then refuses to open it; other stores are unchanged.
- **Drivers get a full query summary:** the query type, the graph, what a write changed
  (`summary.counters`), times, a bookmark, and for `EXPLAIN` a plan tree beside the rows. A
  bookmark names a commit of the graph; one that is not Brainwire's is refused. See
  [transactions](docs/transactions.md#query-summary-and-bookmarks).
- **More parameter types over Bolt:** bytes, NaN and infinity. Bytes can be returned and
  compared; storing them in a property is refused. Lists and maps may be nested 400 levels
  deep instead of 64, and a deeper one fails its query instead of closing the connection.
- **A property nested deeper than 64 levels is refused.** It was written, and the node could
  not be read again.
- **A client over the connection limit is told so.** It gets the retryable failure
  `Neo.TransientError.Request.NoThreadsAvailable`; before, the socket just closed.
- **LOGOFF inside an explicit transaction is refused** and the transaction rolls back, as in
  Neo4j. It ended the transaction in silence. After LOGOFF a session accepts RESET.
- **Several open results in one Bolt transaction.** RUN no longer needs the result before it
  read to its end; PULL and DISCARD choose one with `qid`. What an open result still has to
  read is read before the next statement runs, so a write in between does not change it. Up
  to 64 results may be open, and their rows count against the query memory.
- **`neo4j://` works.** A driver that asks for a routing table gets this server for writing,
  reading and routing, at the address the driver connected to. In quorum mode only the
  leader gives out a table; a follower refuses and the driver tries its next address.
- **A Bolt message that is too large says so and the session goes on.** A message over
  `server.max_decoded_message` was answered with "malformed message" and a closed connection.
  It now fails like a query, naming the limit and the size. This refusal, and that of a
  message larger than the whole of `memory.ingress`, has the code
  `Neo.ClientError.Statement.MemoryLimitExceeded`: the same message is refused every time, so
  drivers no longer repeat it for 30 seconds.
- **RESET stops a Bolt session at once.** It ends a running query, a wait for memory and the
  sending of records; the requests queued before it are answered with IGNORED, as in Neo4j.
  GOODBYE and a closed socket do the same and free the memory, the transaction and the
  connection. A COMMIT the server has reached is always carried out. Behaviour change: a client
  that sends a query and leaves without reading its answer no longer gets it executed for sure,
  and one that closes only its sending side is taken as gone too.
- **Mistakes that had no answer are named before any row is read.** `size((a)-->())`, `size()`
  of a path and `WHERE n` failed only when a row reached them, and answered nothing on an empty
  match; the error now says what to write (`COUNT { }`, `n IS NOT NULL`). The same goes for a
  node, a relationship or a path under `AND`, `OR`, `XOR` and `NOT`, and for `size`, `head`,
  `last` and `tail` of anything but a list or a text.
- **Reading what the same query deleted is an error.** After `DELETE r`, `r.since` was null, and
  after `DELETE n`, `labels(n)` still answered. Both are now `EntityNotFound`, as a property of a
  deleted node was. Read it in a `WITH` before the `DELETE`. `type(r)` and `count(r)` still work.
- **`UNWIND range(...)` takes no memory.** The numbers were made as one list first, so ten
  million of them were refused under the default query memory.
- **`REMOVE n:Label` on a node that does not have that label changes nothing.** It was refused.
  Removing the label a node has is still refused.
- **`algo.BFS` with depth 0 has no limit**, as in FalkorDB. It returned no nodes.
- **`time()` and named time zones in Cypher.** `time` is a time of day with an offset
  (constructors, `time.truncate`, the now forms, components, arithmetic, comparison,
  `duration.between`; Bolt type `Time`). A datetime takes a named zone, `timezone:
  'America/Sao_Paulo'` or `datetime('...[America/Sao_Paulo]')`, as do the now forms of every
  type; it keeps the zone through arithmetic, resolves clock changes as Neo4j does and
  travels as a Bolt `DateTimeZoneId`. A zone that does not exist is a client error. The
  IANA data is built into the binary (about 0.5 MB). Virtual graphs refuse `time` as they
  refuse `datetime`.
- **Memory budgets as percentages.** `memory.cache`, `query`, `ingress`, `memtables`,
  `virtual`, `limit` and `total` also take a percentage (`BRAINWIRE_MEMORY_CACHE=40%`) of
  `memory.total`, else of the memory detected, so one setting fits a container of any size.
- **More memory for queries in a container.** Unset, `memory.query` is now 1/4 of the
  container limit, not 1/8: fewer heavy queries are refused in small containers. A host with
  no limit, `memory.total` and explicit budgets keep their values. To keep the old
  split, set `BRAINWIRE_MEMORY_QUERY=12.5%`.
- **A start warms up by itself.** The server reads the table files once in the background, up
  to the size of the block cache, so the first queries do not wait for the disk.
- **More heavy queries at once on a larger server.** Two slots, plus one for each 256 MiB of
  `memory.query` and every two CPUs, up to eight. It was always two.
- **`db.memory()` shows the cache size in force.** Near the memory limit the server gives part
  of the block cache back; the procedure kept showing the configured size. Once the pressure
  is over the cache now grows back an eighth at a time instead of at once.
- **The log says when `memory.limit` is what refuses.** The limit is taken from the container
  at start. After `docker update --memory` the server kept refusing by the old one and the
  log did not say why; it now gives the process's memory, the ceiling and the memory
  detected now, and asks for a restart.
- **Dates have the years -999999999 to 999999999,** as in Neo4j, with a sign before 0000 and
  after 9999: `date('+12026-01-01')`. It was 0001 to 9999. Durations are as long as the time
  between any two dates. `date.truncate('millennium', date('0026-06-30'))` is now `0000-01-01`;
  it was `0001-01-01`.
- **`CALL` without parentheses takes its arguments from the parameters** of the same names, for
  `db.createLabel` and the vector and `db.idx.fulltext` searches. An argument of the wrong type
  for these searches is now a `SyntaxError` naming the argument, before any row is read.
- **Behaviour change: two mistakes are refused,** as in openCypher and Neo4j: `rand()` inside
  an aggregate, and `CREATE (n {})-[:T]->(...)` when `n` is bound.
- **The openCypher TCK runs on every change,** and a scenario that stops passing fails the
  build. What does not pass is listed by name; see [conformance](docs/opencypher.md).
- **Behaviour change: `IS NULL`, `IN`, `STARTS WITH`, `ENDS WITH`, `CONTAINS` and `=~`
  are read before a comparison,** as in openCypher. `a = b IS NULL` means `a = (b IS NULL)`
  and `a = b IN c` means `a = (b IN c)`; both used to group the comparison first and could
  answer the opposite. Write the parentheses to keep the old reading.
- **Behaviour change: NaN against a number is `false`** for `<`, `<=`, `>` and `>=`, stored
  and virtual. It was `null`, so `NOT x.score > 1` now keeps a row whose score is NaN.
- **`ORDER BY` reads the projected names beside an aggregate:**
  `RETURN p.age AS age, count(*) AS n ORDER BY age + count(*)` was refused.
- **Queries that can never mean anything are refused before they read a row:** a node or path
  variable bound twice (`MATCH (a) CREATE (a)`, `MATCH p = (p)-->()`), one relationship
  variable used twice in one `MATCH`, `DELETE` of a computed value, a literal where a node or
  relationship is matched, and `type()` of a node.
- **Behaviour change: a mistake has the error code Neo4j gives it.** `SyntaxError` when the
  text is wrong whatever the data, `TypeError`, `ArgumentError`, `ArithmeticError` and
  `EntityNotFound` while reading rows. All of them were `SemanticError`, which stays for the
  rest ([the table](docs/local-cypher.md)). Drivers raise the same `ClientError` for each. The
  text of these errors no longer starts with `semantic error:`.
- **Behaviour change: `MERGE` without an `entity_id` finds the nodes that already have the
  properties,** however they were created, before it creates one. It only found those an
  earlier `MERGE` of the same properties had created, so it could duplicate a node, and it
  could write old values over a node that had changed since. Without an index on a property
  it scans the label: give an `entity_id` in a load. `MERGE (n:Label)` works without
  properties. A property that is null is refused.
- **More of the language:** hexadecimal and octal integers (`0x1F`, `0o17`), `.5`,
  `SET (n).name = 1`, `r:TYPE` as a test on a relationship, `YIELD *`, `rand()` in `SKIP` and
  `LIMIT`, `(a)-[rs*]->(b)` where `rs` is already a list of relationships, and
  `WITH a.name AS name, count(*) AS n ORDER BY a.name + 'x'`. A range that ends before it
  starts (`*2..1`) finds nothing. NaN and infinity can be returned over Bolt. A procedure that
  does not exist is `ProcedureNotFound`, not `Forbidden`.

## 0.45.0

- **Behaviour change: comparisons chain.** `a < b < c` means `a < b AND b < c`, as in
  openCypher; it used to compare the truth value of `a < b` with `c`. `0 = (0) = 0` was
  `false` and is `true`. Write the parentheses to keep the old reading. Each operand is
  computed once, so the middle can be `rand()` or a `COUNT { }` (on a virtual graph a
  computed middle is refused).
- **Behaviour change: `WITH ... LIMIT ... WHERE` filters after the limit.** It used to
  filter first, so the limit counted only the survivors, as it does not in openCypher.
- **`SKIP` and `LIMIT` are computed once** from constants and parameters. A variable, an
  aggregate, `rand()`, a pattern, a subquery or any graph read there is now an error.
- **A bad constant regular expression fails at planning,** not on the first row that
  reaches it.
- **Degrees and algorithms refuse a hybrid graph they would miss on.** `inDegree` and
  `outDegree` need every type written as text and stored; `algo.*` is refused. Both used
  to count the stored relationships only, without saying so.
- **Pattern predicates agree with `EXISTS { }`.** A bound relationship, a null end and the
  label and properties of a bound end are honoured.
- **Correction: a bound relationship counts as used.** With `r` from an earlier clause,
  `MATCH (q)-[r]-(a)-[z]-(w)` could return `z` equal to `r`, and `[r {w: 1}]` did not check
  `w`. Both now hold in `MATCH`, `EXISTS { }` and `COUNT { }`, so such a query can return
  fewer rows.
- **Subqueries.** `EXISTS { }`, `COUNT { }` and `COLLECT { }`, `CALL { }` and
  `CALL (a) { }`, and pattern comprehensions. They read only what the reader can see.
  Writes and procedures inside are refused, as is a virtual label on a hybrid graph.
- **`shortestPath()` and `allShortestPaths()`** in an expression and in `MATCH p = ...`.
- **Dates and durations.** `date`, `localtime`, `localdatetime`, `datetime` and `duration`
  with components, arithmetic, `truncate` and comparison. Drivers get native values over
  Bolt and the CLI prints ISO text.
- **Ten `algo.*` procedures with FalkorDB's names:** `pageRank`, `BFS`, `SPpaths`,
  `SSpaths`, `WCC`, `labelPropagation`, `betweenness`, `HarmonicCentrality`, `MSF` and
  `maxFlow`. They run over what the reader can see, within the memory and time of the query.
- **Catalog procedures:** `db.constraints`, `db.meta.stats`, `dbms.procedures`,
  `dbms.functions` and `db.idx.fulltext.queryNodes`.
- **About 40 more functions and `||`.** Text, list, math, JSON, point, vector and
  `hasLabels`, plus `pi()`, `e()` and `rand()` as known names.
- **Label alternatives:** `MATCH (n:Person|Company)`.
- **Limits.** A node has one label. A temporal value cannot be stored in a property
  (store `toString(value)`). Time zones are offsets such as `-03:00`, not names. Writes
  and procedures inside a subquery, `CALL { } IN TRANSACTIONS`, `FOREACH` and `LOAD CSV`
  are not supported.

## 0.44.0

- **Storage and spill errors of a query no longer leak paths.** A client gets a fixed
  message and an error id; the detail goes to the server log. Instance administrators
  still see the raw text from `db.bulk.*` and `dbms.housekeeping.*`.
- **Governed paths are covered by tests.** Variable-length patterns, `graph.reachable` and
  `graph.shortestPath` judge every node and relationship for a restricted reader; the
  `shortestPath()` pattern form stays refused instead of running unjudged.
- **A row with an empty key no longer closes a virtual graph.** It is left out and counted
  (`rows_without_key`; `dbms.vgraph.create` and `setCredentials` also return `detail`). Export
  and materialize leave out a row with a NULL in any column of its key. Only a login or a
  connection failure is blamed on the credentials now.
- **Heavy governed queries are 2 to 11 times faster.** Counting relationships by type,
  grouping, aggregating or sorting over them, and walking a whole relationship type share the
  permission verdicts of the nodes they repeat and scan the relationships in order. Answers
  are the same for every reader.
- **The cache follows the container.** With a memory limit, the cache takes a quarter of it
  without the 2 GiB cap; a host without a limit keeps the cap.
- **A server that died always starts again.** It keeps a 64 MiB reserve in the data directory
  (`.disk-reserve`, on volumes with 1 GiB free) and gives it back when a full volume would stop
  the start. A bulk publish interrupted by a crash no longer leaves relationships between nodes
  that were already stored, and undoing it uses bounded memory.
- **A damaged log is refused, not skipped.** A store whose write-ahead log is damaged before
  acknowledged commits, or that lost an older log, names the file and the way out instead of
  opening without them. A log torn at its end by a crash opens as before.
- **Hardened against hostile clients.** A very deeply nested query on a virtual graph fails as
  one query instead of stopping the server. Connections that have not logged on give way when
  every place is taken, and their messages are limited to 64 KiB. Upgrade if untrusted
  clients can reach the server.
- **Online administration needs a write grant.** The `dbms.vgraph.*`, `db.hybrid.*` and
  `db.bulk.*` procedures that change something also need a write transaction; list and status
  do not.
- **Size limits for virtual-graph queries.** One part of a query (between `UNION`s) is refused
  above 1000 clauses, 128 patterns or 64 relationships.
- **Dependencies with published advisories updated:** serde_json, rustls, rustls-webpki,
  libz-sys, tokio and rustix, each to its patch release.
- **Containers run with fewer rights.** The Compose and Swarm profiles use a read-only root
  filesystem, drop all capabilities and set `no-new-privileges`. A data volume the server
  cannot write to is refused with the user it needs (UID 10001).
- **Kubernetes is tested on every change.** CI writes to the StatefulSet on a real cluster,
  deletes the Pod and reads the data back from its volume.
- **Docs checked against the code.** The bulk-load example declares its types first, the
  README starts with what Brainwire is for, and the memory tables match the defaults.

## 0.42.0

- **Online bulk load sessions.** `db.bulk.begin`, `nodes`, `edges`, `publish`, `abort` and
  `status` (instance admins) stream a first load into a running server and ingest it with
  the SST bulk loader instead of transactional writes. Edges may point at nodes already in
  the database; skipped edges are reported with their positions. Publish takes only that
  database out of service for a moment (queries get a retryable error), waits up to
  `housekeeping.bulk_publish_drain_timeout_secs` (default 60) and, if work is still running,
  gives the database back untouched and keeps the session. Idle sessions are dropped after
  `housekeeping.bulk_session_idle_secs` (default 900). The labels and types must be empty
  and have no full-text index, and any relationship written to the database during a session
  makes publish refuse. Relationship types without a merge key load too, one relationship
  per pair of end nodes with properties merged as the online `MERGE ... SET r += $props`
  does. `db.bulk.publish` now returns its `nodes, edges, millis` row to the client; before,
  the Bolt transaction it ended made the caller's request fail with `TransactionNotFound`
  even though the load was published. A keyless pair sent twice without `repeated: true`
  makes the load refuse instead of shadowing a row. See `docs/online-bulk-load.md`.

## 0.41.3

- **Large writes no longer evict the block cache.** A write clause over 1,000 rows or
  more (a big `UNWIND ... MERGE` batch) reads the nodes and primary keys it merges
  without inserting them into the cache, so a long load stops pushing out what
  queries keep hot. Smaller writes and all query reads cache as before.
- **`CALL db.memory()` reports the block cache.** New columns `blockCacheDataHits`,
  `blockCacheDataMisses`, `blockCacheUsageBytes` and `blockCacheCapacityBytes`.

## 0.41.2

- **The orphan scan no longer holds the whole store in one transaction.** It reads at
  most 1,000,000 keys per transaction and checks between chunks whether the server is
  stopping, so its memory stays bounded on a store of any size and a shutdown no longer
  waits for it. Before, a scan of a store with hundreds of millions of nodes grew until
  the container ran out of memory, and a restart started it again.
- **No full scan at startup.** The first scan runs one `housekeeping.scan_interval_secs`
  after the server starts, so a restart loop no longer rescans a large store every time.
  The on-demand procedure still runs one at once, in chunks.
- **The orphan scan leaves the block cache to queries.** Its check that each node still
  exists reads past the cache, so a scan of a large store no longer evicts the blocks
  queries keep hot. Long scans already did this; these point checks did not.

## 0.41.1

- **Queries queue instead of being refused.** Work without memory now waits up to
  `server.admission_wait_ms`, whose default goes from 5,000 to 900,000. A client
  sees a slow answer, not an error; set a lower value to be refused earlier. Time
  in line no longer counts as execution time.
  - Messages wait too. The first 16 KiB of a message are always read, so a small
    query, COMMIT, ROLLBACK or RESET is no longer refused with `reason=ingress`.
  - Reads that hold more than 1/8 of `memory.query`, or write to disk,
    run two at a time, so light queries keep flowing beside many heavy ones.
    One that finds no slot, or is the youngest when every query waits, gives its
    memory back and starts again by itself, unless a row went out already. This
    covers autocommit, `execute_read`, `execute_query` and READ transactions.
  - A heavy read that waits for more than 2.5 seconds gives way to the queries
    behind it, so slow clients that still read results no longer stop the rest.
  - A later RUN of an open transaction no longer waits behind new queries.
  - A client's own timeout that ends in line always answers
    `Neo.ClientError.Statement.ExecutionTimedOut`, never a retryable memory error.
  - RESET ends the wait of the query before it.
  - The log and `db.memory()` (`queryLongestWaitMillis`, `queriesWaiting`) show
    how many waited, the longest wait and why.
- **Grouped `collect()` lists larger than memory together are answered**, as long as
  each list fits. The merge of parallel workers counted their memory twice and
  never moved it to disk, and the last merge kept one list of every disk run in
  memory. One `collect()` of everything is still one value, and must fit in
  `memory.query`; it is refused at once with `reason=statement_limit`.
- **Paging a label by node id reads only the page.** `MATCH (n:L) WHERE id(n) > $last
  … ORDER BY id(n) LIMIT k` starts after `$last` and stops after `k` rows, in
  storage order; it read and sorted the whole label. Pages by `entity_id` keep
  working, but step over the ids of other labels, so prefer `id(n)` for an export.
  On 1M nodes in a 2 GB container a page of 50,000 took 0.4 to 0.5 s, the same
  page with one optional hop 0.2 s, and the whole label 8.7 s.
- **Small servers see their real memory.** With a `memory.limit` up to 4 GiB the
  server runs without transparent huge pages. The kernel kept charging the
  container for parts of them that were already free (160 of 512 MB in our test),
  and queries waited for bytes nobody held.
- **A warning at startup below 512 MiB of memory**, the smallest size that we
  measured with many clients (docs/memory-defaults.md).
- **Every memory refusal has a reason.** Refused logins lacked one, and a full
  spill disk now says `reason=spill`.

## 0.41.0

- **Queries wait for memory before they are refused.** When the query pool or the
  process is short of memory, a query waits in order for up to
  `server.admission_wait_ms` (default 5,000; 0 restores the immediate refusal),
  never past its timeout and not after its client left. `db.memory()` adds
  `queryWaits`, `queryWaitMillis` and `queryWaitsRefused`; `poolRejections` counts
  only final refusals.
  **Known limits:** a query is still refused, with a retryable error, when memory
  is short after the wait. `reason=ingress` comes while the message is read,
  before the line, so it does not wait. Full sorts, large groupings and big
  `collect()` lists from many clients can exhaust a small server: on 512 MB, with
  1 million nodes and a heavy mix, 1, 8 and 32 clients got 8 of 11, 55 of 88 and
  98 of 352 queries answered ([table](docs/query-allocation-guards.md#waiting-for-memory)).
- **`ORDER BY` without `LIMIT` sorts on disk** when it outgrows `memory.query`, and
  such results, also of large group-bys and `DISTINCT`, are streamed to the client.
- **A `collect()` list that cannot fit in memory** is refused with an error that
  names the limit. One list must fit in `memory.query` even when the query
  slices it (`collect(x)[0..N]`).
- **One image.** `ghcr.io/<owner>/brainwire:<tag>` now includes virtual graphs,
  DuckDB and its extensions. `<tag>-virtual` stays as another name of the same
  image. The download grows from about 42 to 190 MiB.
- **Wrong answers from a Delta table, fixed** (`fabric`, `unity` and Delta
  `files` sources; since 0.39). When reading a table's Delta log failed once
  (storage, an expired token) at the first scan of a version, that query
  failed, and every later scan of the version silently returned only the files
  listed before the failure: often no rows at all. Links of a cached
  attachment showed it as 0 relationships. A version is now listed whole before
  any query reads it; a failure is reported and the next transaction starts
  over. Detaching and attaching the graph clears it on older versions.
- **Links by property.** A link's stored property must be a string or an
  integer: `attach` refuses a declared float or boolean, and a query that
  reaches such a value fails instead of finding no relationships.
- **Memory wedge on page cache, fixed.** A container near its memory limit
  refused every RUN, `RETURN 1` included, while much of the usage was page cache
  the kernel lists as active. Clean page cache no longer counts. When a cgroup
  refuses, the server also shrinks the block cache until usage is at 90% of the
  limit, so an idle server reopens by itself. Anonymous, shared and dirty
  memory still close the gate at 95%.
- **Redshift results in larger round trips.** A result too large for one answer
  came 1,000 rows per round trip (0.40.0). It now comes in pages of about
  4 MiB, at most 64,000 rows, with the same limits and cancellation.
- **Full disk.** A commit is refused and rolled back
  (`Neo.TransientError.General.DiskSpaceExhausted`) when the volume has less free
  space than the WAL cap (twice `memory.memtables`, at least 64 MiB) plus its
  batch. Before, the failed WAL write stopped every later write until restart.
- **Small containers.** One memtable is at most a quarter of `memory.memtables`,
  and a detected container gives each virtual graph's DuckDB at most a quarter
  of its memory. Nothing changes from 256 MiB memtables and 4 GiB containers up.
- **`db check` streams.** It loaded every node, then every relationship, into
  memory; it now reads them in order and keeps only the node ids.

## 0.40.0

- A matching principal deny takes precedence over all grants. Restricted
  BM25 scores use visible corpus totals. Stored graph discovery filters
  relationship types and properties using visible records.
- Online credentials are tied to the source definition. Configure
  `BRAINWIRE_CREDENTIAL_ENDPOINTS` before binding non-local credentials.
- Relationship property indexes create their storage on first declaration.
  The bulk loader writes the index pairs and can undo an interrupted load.
- Warehouse reductions can stage pages in DuckDB. Redshift aggregate
  pushdown is limited to verified allow-only JSON lists.

- **Large group-by, DISTINCT and top-k spill to disk.** On a stored graph, a
  group-by, an aggregate with DISTINCT or a `DISTINCT` projection that outgrows
  `memory.query` writes its partial groups to hash partitions under
  `data_dir/.spill/query` and merges them one partition at a time, instead of
  being refused. Rows and their order are the same as in memory; the deadline
  still applies; files go away on success, error and restart.
  `server.query_spill_mib` caps the disk (default 16384; 0 refuses as before).
  A single group's DISTINCT set or `collect()` list, and the result itself,
  must still fit.
- **Restricted label scans.** A restricted reader's
  label scan reads ACL rows with a second iterator beside the node rows, in id
  order, instead of a point read per node, and judges each distinct ACL row
  once per policy.
- **Security (audit L2, L4, L5, M6).** A restricted reader of a hybrid graph
  gets source errors as a fixed message with an error id. `db.labels()` leaves
  out labels the reader's table scope hides, and `EXPLAIN` hides the snapshot
  sequence from restricted readers. Unity table names are percent-encoded in
  the API path. Development mode (no `server.auth_file`) warns on every Bolt
  session, not only at startup.
- **EXPLAIN on stored graphs.** `EXPLAIN <query>` returns the plan without
  running it (before: hybrid graphs only). An anchor shows how it finds its
  nodes, with the property of an index it uses (`IndexEq(status)`), and a
  projection shows distinct, order, skip, limit and where.
- **Read visibility, multi-table rule is ANY.** A node or relationship whose
  `sources` / `acl_sources` name several tables is readable when the reader can
  read any one of them (owner decision; beta.6 required all). `*` is still
  untracked and never readable; an empty or missing list behaves as before.
- **Memory wedge fixed.** After a large query was rolled back, RSS stayed above
  the admission threshold and new Bolt connections were refused. The block
  cache is now an LRU cache that gives memory back at once: above the warning
  level the server shrinks it (and purges the allocator) every second until
  RSS clears, then restores it. Long scans (past 4,096 keys) read with
  readahead and do not fill the cache.
- **Exact counts.** Per-label and per-type counts are kept on commit.
  `CALL db.counts()` lists them; `MATCH (n:L) RETURN count(n)` and
  `MATCH ()-[r:T]->() RETURN count(r)` answer without a scan for an
  unrestricted reader. `db.storage()` adds `estimatedNodeKeys` and
  `estimatedEdgeKeys`. A bulk publish or an older store is recounted in the
  background.
- **Restricted readers skip blocked labels.** A label none of whose source
  tables a table-scoped reader can read is pruned from metadata instead of
  checked node by node. This lifts the beta.6 limitation on large hidden labels.
- **Light memory defaults.** Detected defaults cap the cache at 2 GiB and the
  memtables at 256 MiB (hosts without detection: the same, instead of 10 GiB /
  1 GiB). Explicit values are kept.
- A node created or merged without an `entity_id` reads it as null; its
  synthetic `~` key is internal.
- **Docs.** Updated the installation, deployment and security guides and
  documented the compatibility limits of relationship indexes.

## 0.40.0-beta.6 — experimental candidate

The `v0.40.0-beta.5` tag has no release: its verification failed on three
warehouse tests. The same-row read of a link (a relationship stored on its
node's own row, read from that row) also applied to warehouse tables, where it
replaced the grouped self-join with a scan of every row aggregated locally.
Warehouse tables keep the join. A tag is never moved: beta.6 is beta.5 with
that fix. Everything listed below for beta.5 is in beta.6.

Known limitations of this release:

- A bulk load that is killed leaves its DuckDB spill files in
  `.vgraphs/.spill`, and nothing cleans them. Remove the directory by hand
  after a killed `vgraph materialize`.
- A restricted reader scanning a large hidden label checks visibility node by
  node, so the scan costs the size of the label, not of what the reader sees.
- `vgraph materialize` declares the edge keyed by `edge_key`, so an online
  writer that adds to a materialized edge must send the key.
- Planner statistics are not implemented, and exact ACL push-down of aggregates
  is Databricks-only (both as in beta.4).

- Read visibility (restricted readers):
  - The table axis now judges relationships. A relationship carries its tables
    in the reserved write-only property `acl_sources`; virtual edge tables and
    hybrid links take an optional `sources` list; one that declares no tables
    follows its endpoints. This replaces the beta.4 limitation that a
    relationship from a blocked table stayed visible (H2).
  - A node merged from several tables is readable only when every table is
    (H3), table names compare in one canonical spelling (M1), and the axis
    binds `allow_all` and document grants (M2).
  - `knowledge.rank` and `graph.project` count limits on visible records only
    (M4), and a restricted reader's full-text IDF counts only the documents it
    can see, so scores no longer move when hidden documents change (M3).
  - A delegated read transaction is read-only: writes, instance admin, online
    admin and housekeeping procedures are refused, and `db.checkpoint` joins
    the mutation guard (M5).
  - A policy that delegates visibility requires every read-only, non-admin
    principal to declare `node_visibility` or `legacy_unrestricted: true`
    (M7).
- Virtual graphs: a user filter runs only on visible rows, wrapped so the plan
  cannot reorder it onto a hidden one (H1); a restricted reader gets a fixed
  message and an error id for source and engine errors, with the detail in the
  server log (H1, M6); stored endpoints of a hybrid link are no longer guarded
  by virtual ACL columns they do not have; a relationship stored on its node's
  own row is read from that row.
- The bulk loader's key maps hold a 128-bit digest of each source key instead
  of the key: about 40 bytes per node instead of 84 with 36-byte keys, so a
  first `vgraph materialize` of 200 million nodes fits a 12 GiB
  `--bulk-memory`.

## 0.40.0-beta.4 — experimental candidate

The `v0.40.0-beta.3` tag has no release: its verification failed on two
warehouse tests that still expected the old behavior (below), and a tag is
never moved. beta.4 is the same code with those tests updated.

Known limitations of this release:

- Planner statistics are not implemented. Expansion order and the join side
  still follow the pattern as written, and the first batch of a `LIMIT` over a
  virtual inner join is still `n` rows, grown 32x up to 10,000. Planned: a
  per-label and per-relationship-type count (kept by the store; read from the
  source and cached with the virtual graph cache) used to pick the expansion
  start, the join side and the first batch size.
- The table axis (`table_scope` in `brainwire_visibility`) judges nodes only,
  by their ACL `sources`. A relationship is hidden only through its endpoints
  (a virtual edge table or a hybrid link is visible when both ends are); a
  relationship read from a blocked table whose endpoints come from readable
  tables stays visible, and `hidden_props` by table is not supported. Planned:
  an optional `sources` on edge mappings and hybrid links, judged by the same
  rule. Until then the caller must refuse reads that depend on a blocked
  relationship table.
- Exact ACL push-down of aggregates is Databricks-only (array `allow` column);
  Redshift aggregates of restricted readers still run locally.

- Virtual graphs: vended storage credentials (Unity Catalog temporary table
  credentials, the Fabric/OneLake Entra token) and the Databricks OAuth token
  no longer outlive their expiry. Expiry was measured on the monotonic clock,
  which stops while the host sleeps (a laptop lid, a paused Docker VM), so a
  credential that had expired looked fresh and every read failed with
  `ExpiredToken` or `401` until restart. Expiry is now wall-clock, and a read
  the storage or the warehouse refuses for its credentials vends (or fetches)
  once more and retries once.
- Virtual graphs: an aggregate (`count`, `sum`, `avg`, `min`, `max`, with or
  without grouping) over one Databricks-backed label or relationship type now
  runs as one SQL aggregate at the warehouse for a restricted reader too, when
  the reader's ACL can be pushed exactly: the `allow` column is a string array
  and the reader has no table scope, no deny-all/allow-all and at most 64
  principals and document grants (rendered as `array_contains`, with the
  document-grant branch as `exists(...)`). Before, the warehouse returned
  every candidate row and the aggregate ran locally. 1M rows (half visible to
  the reader), Databricks stand-in, release build, median of 3:
  `count(n)` 418 → 125 ms, grouped `count/sum/avg/min/max` by 100 keys
  415 → 129 ms; the rows on the wire go from 500,000 to 1 and 50. An
  unrestricted reader is unchanged (about 115 ms). DuckDB and file sources
  already aggregated at the source under every ACL (1M rows, debug build:
  restricted `count` 40 ms, grouped six aggregates 34 ms, edge `count`
  104 ms). Redshift keeps the local aggregate (its JSON text ACL column has no
  exact pushed form).
- Server: `memory.total` (`BRAINWIRE_MEMORY_TOTAL`), one ceiling for the whole
  process. Every memory budget left unset becomes a share of it: block cache
  1/4 (memtables 1/16, inside it), query pool 1/8, Bolt ingress 1/8 (at most
  512 MiB), the shared DuckDB total of virtual graphs 1/4 (each graph at most a
  quarter of that) and the RSS guard at 9/10. Explicit budgets must fit in it.
  Past the budgets queries are refused (`MemoryPoolExhausted`, `virtual graph
  memory exhausted`, `MemoryPressure`) instead of the process growing until the
  kernel kills it. See docs/durability.md.

- Virtual graph cache: a cache generation is keyed by what the mapping copies
  (tables, columns, order) as well as the source snapshot. A graph reopened on
  a new mapping over an unchanged snapshot (an ontology that adds lake tables)
  now builds its own cache instead of attaching the old one, which lacked the
  new tables ("table does not exist").
- Virtual and hybrid graphs: an edge sample over warehouse tables
  (`MATCH (a)-[r:T]->(b) RETURN ... LIMIT n`) no longer stages every row of the
  join. The first table of the join fetches a batch of `n` rows and the others
  only its partners; a batch that joins to fewer than `n` rows is fetched again
  with a larger batch (up to 10,000 rows), then whole, so the answer is
  unchanged. An edge count or sample that names only a virtual type
  (`MATCH ()-[r:T]->() RETURN count(r)`) now runs whole on the attached graph,
  so the count is computed at the source.
- Docs: the documentation site renders Mermaid diagrams (the builder emits
  `<pre class="mermaid">` and loads Mermaid only on pages that have one). The
  README, landing page and guide index now cover virtual graphs over Unity
  Catalog and Fabric, hybrid graphs, virtual ACL, housekeeping, durability,
  `db.storage()` and the five-pane terminal workspace; stale statements (BM25
  "not available", the TUI's four panes, "restart after `vgraph create`",
  Unity credential vending "not supported") are corrected.
- Hybrid graphs: a stored node reached from two or more virtual sources, with
  an aggregate that reads only that node (`count(DISTINCT c)`, `count(*)`,
  `min`/`max`, grouping by its properties, `RETURN DISTINCT`), runs as a
  semi join: each source reads its link keys once, grouped at the warehouse
  with its ACL prefilter, the keys are intersected locally and the stored
  nodes probed with the reader's visibility (`SemiJoin` in `EXPLAIN`). Other
  shapes keep the bind joins.
- Docs: `docs/guides/status-panel.md` explains the status panel field by field
  (query pool, process memory, disk, column families, levels, virtual graphs,
  indexes) with a worked example and healthy ranges.
- Docs: `docs/durability.md` explains the WAL (group commit, cap, truncation,
  replay), memory budgets and guard, and the on-disk layout, with a SIGKILL
  crash-recovery and memory/disk stress harness
  (`crates/server/tests/durability_stress.py`) and one measured run: no
  acknowledged write lost, no partial batch, `db check` ok.
- Built-in housekeeping (docs/guides/housekeeping.md): a background thread,
  configured in `[housekeeping]`, flushes the memtables of idle databases (the
  WAL a restart replays stays short), compacts families with many level-0
  files or tombstones, trims RocksDB info logs (now 10 kept, rotated at 16 MiB;
  RocksDB kept 1,000), repairs index, primary-key, ACL and adjacency entries
  that point to deleted nodes, reports empty labels, relationship types and
  indexes, and removes unused virtual-graph cache snapshots, spill directories
  and the credentials of dropped virtual graphs. SST files written with many
  deletions are marked for compaction at once.
- Labels and relationship types can be dropped online when they have no data:
  `CALL dbms.housekeeping.dropLabel(name)`, `dropRelationshipType(name)`, and
  `pruneSchema()` for every empty declaration (with their indexes). A node or
  edge committed during the drop makes it conflict. With
  `housekeeping.schema_prune = true` empty declarations go after a grace period.
- `dbms.housekeeping.status()`, `run()`, `schemaReport()`, `verify()` and
  `repair()` report and trigger the routines; each run logs one line.
- Virtual graphs can share one memory total: `[memory] virtual`
  (`BRAINWIRE_MEMORY_VIRTUAL`; opt-in, the default `0` keeps per-graph limits). Each DuckDB instance (an open graph, a cache build)
  reserves its `server.virtual_duckdb_memory_mib` from it, or what is left (at
  least 64 MiB), and returns it on close; past that, opening fails with
  `virtual graph memory exhausted`. It counts in the `config show` budget
  diagnostic. Without it, N graphs use N times the per-graph limit on top of
  `[memory]`, as before.
- `unity` sources without a `region` read buckets outside `us-east-1`: the
  bucket's region is asked once from S3 (`x-amz-bucket-region`) and remembered.
- Virtual graphs run `stDev`, `stDevP`, `nullIf`, `toBoolean` and `isEmpty`
  with the stored engine's semantics. Every refusal now says what to do
  instead (`unsupported on a virtual graph: <construct>; <hint>`), and the
  result-size and memory errors suggest SQL on the source for large
  aggregates.
- `db.schema()` lists the node types and relationships of attached virtual
  graphs on a hybrid graph, marked `virtual: true`, `sourceKind` and `graph`
  (and every entry of a virtual graph). Stored entries are unchanged. The
  connected Ontology view shows them with `◇` and `virtual · <kind>`, and tags
  internal (`_`-prefixed) and empty stored types, dimmed.
- `CALL db.storage()` (instance administrators, read-only): a graph's
  directory size, SST files and bytes, WAL bytes, newest SST time, the
  `.vgraphs` size, free volume space, and per column family memtable bytes,
  immutable memtables, pending compaction bytes, live data and SST files and
  bytes per level, plus `processRssBytes` and `processLimitBytes`. Its YIELD
  columns are documented and append-only. The connected workspace has a fifth pane, Disk, that shows
  it with one plain line per number (English and Portuguese).
- The connected Memory view shows the process RSS against its container or
  host limit above the query-pool counters.
- Virtual graphs, row ACL on Redshift and Databricks: a restricted reader's
  scan now sends its principals (and the connectors it holds open) as a
  prefilter, `POSITION('"p"' IN allow) > 0` on JSON text or
  `array_contains(allow, p)` on a string array, so it fetches only candidate
  rows and a table larger than `server.virtual_warehouse_max_rows` answers a
  reader whose rows fit. The local filter and the Rust recheck still decide;
  the prefilter is skipped for document grants, more than 64 principals, a
  constant `allow`, `SUPER`/`json` columns, or a principal a JSON writer may
  escape. `EXPLAIN` shows it with placeholders.
- ACL, table axis: a reader may send `table_scope: {names, allow}` in
  `brainwire_visibility` (only `names`, or every table but `names`). A node is
  readable when ANY of its `sources` tables is; `*` never matches and a node
  without tables is hidden while the scope restricts anything. The same rule
  runs on stored and virtual nodes, so a platform no longer has to refuse every
  read of a reader with one blocked table. Relationship table names and hidden
  properties are not covered.
- Virtual graphs, restricted speed: document grants and the table axis now
  compile to the vectorized SQL filter too, instead of a per-row Rust call, so
  a platform reader (which always sends grants) scans as fast as `allow`-only
  readers. A test holds restricted reads of 300,000 rows within 3x of admin.
- Tests: a stored-against-virtual oracle for per-row `allow`, `deny` and
  `connector_ids` columns under connector-gated, strict and open-connector
  readers (DuckDB, DuckLake, Redshift and Databricks stand-ins), and a
  contract test of the platform's three ACL shapes on every read path.
- Guide: [ACL on virtual and hybrid graphs](docs/guides/virtual-acl.md), with
  the column contract, both ACL modes and a step-by-step test plan.

## 0.39.0-beta.1 — experimental candidate

- DuckDB 2.0.1 (DuckLake catalog 1.1): the bundled DuckDB moves from 1.5.5 to
  2.0.1, so `ducklake` sources open catalogs at version 1.1 (still attached
  read-only, never migrated). The `duckdb` crate pin is `=1.20001.0`;
  `arrow-ipc` follows to 60.2.0.
- Fabric/Azure reads in the image find the CA bundle.
- Delta tables (`files`, `unity`, `fabric`): each table's version is attached
  once with its snapshot pinned and reused by later transactions, instead of a
  `delta_scan` that replayed the whole Delta log at every bind and scan (and
  again for every filtered or joined scan). On Azurite, a label count on a
  2-table `fabric` graph went from 190 storage requests per transaction (150
  log reads) to 42 (one listing per table, no log reads); a one-hop join from
  478 to 122. `BRAINWIRE_VIRTUAL_TRACE=1` logs each transaction's credential,
  listing and pin times to stderr.
- `"cache": true` is accepted on `unity` and `fabric` sources (it was refused
  as for a warehouse): they read Delta files in place, so the cache is keyed by
  each table's pinned Delta version, as for `files`, and the build uses the
  serving instance's vended credentials. Still refused on `redshift` and
  `databricks`.
- Virtual graphs: `round` (one or two arguments), `ceil`, `floor`, `sign` and
  `sqrt` run locally with the stored engine's semantics (float results, `round`
  half up, `sqrt` of a negative NaN), also over aggregates
  (`round(sum(x) * 100) / 100`); they were refused as unsupported.
- `dbms.vgraph.create(name, mapping, {replace: true})` with the mapping already
  served (equal after parsing: whitespace and key order aside) returns
  `unchanged` without reopening the source or running the checks; online
  credentials stay. `dbms.vgraph.list()` yields `mapping_digest`, the SHA-256
  of the stored mapping, so a client can skip the push.

## 0.38.0-beta.3 — experimental candidate

- Same as 0.38.0-beta.1. Its release and 0.38.0-beta.2 stopped in CI before
  publishing: a lint in a test, then a differential case that still expected
  `substring` to be refused on virtual graphs.

## 0.38.0-beta.2 — experimental candidate

- Same as 0.38.0-beta.1, whose release stopped on two lint errors in a test
  before publishing anything.

## 0.38.0-beta.1 — experimental candidate

- Online administration: `dbms.vgraph.create/drop/list/setCredentials` and
  `db.hybrid.attach/detach/status` change virtual graphs and attachments on a
  running server (instance admins only), through the same checks as the CLI.
  Running transactions keep what they began with.
- Warehouse and lake sources take credentials per virtual graph with
  `setCredentials`, in memory only: two Databricks workspaces with two tokens.
  After a restart such a graph reports `credentials_required` until they are
  set again; the environment and `~/.pgpass` still work.
- Source kind `unity`: Databricks tables read in place through Unity Catalog
  credential vending (S3), credentials refreshed before expiry, no SQL
  warehouse.
- Source kind `fabric`: OneLake Delta tables with a service-principal Entra
  token, pinned per transaction. Tested against Azurite, not yet OneLake.
- The `-virtual` image bundles the DuckDB extensions virtual sources load
  (`delta`, `httpfs`, `aws`, `azure`, `ducklake`, `sqlite_scanner`,
  `postgres_scanner`) and points `virtual_duckdb_extension_dir` at them:
  nothing is mounted or fetched at run time.
- Fix: a `files` source with an `az://` or `abfss://` table did not open (its
  credential-chain secret passed options the azure extension refuses).
- `unity` and `databricks` sources may omit `schema` and name every table
  `schema.table`. A relationship table may be keyed by its two end columns
  (tested: identity is the pair, stable across transactions, unique at
  `create`).
- DuckLake: `snapshot` defaults to `latest`; `setCredentials` takes the
  catalog password and the S3 keys.
- Hybrid graphs: link `constants` and typed `properties` (`datetime_utc`, the
  instant as the memory worker's UTC text). Links with constants or a repeated
  type share it with each other and with stored edges (timelines: many
  `HAD_EVENT` links beside stored `HAD_EVENT`); reads see all, writes the
  stored ones (B10).
- Integer division and modulo by zero fail with
  `Neo.ClientError.Statement.ArithmeticError` (`/ by zero`) on stored and
  virtual graphs (stored was a SemanticError, virtual `% 0` was NULL);
  `MIN % -1` is 0, as in Neo4j.
- `toString` of a float is Java's `Double.toString` on both engines
  (`toString(1e20)` is `1.0E20`).
- Virtual graphs: `NaN = NaN` is false and `NaN <> NaN` true, also in `IN`;
  NaN values group together in `DISTINCT` and aggregation keys. `sum` over an
  unsigned column is an integer, with an overflow error instead of a cast one.
- Virtual graphs: `ORDER BY` can use a RETURN alias inside an expression
  (`RETURN o AS x ORDER BY x.amount`).
- Virtual graphs: a non-boolean `WHERE` is a type error, and a `CASE` whose
  branches have different types is refused, instead of a DuckDB cast error.
- Virtual graphs: two stored graphs attaching the same virtual graph share one
  cache directory: one builder at a time under a file lock, readers attach only
  whole published snapshots (they used to wipe each other's files).
- Virtual graphs: `substring`, `left`, `right`, `split`, `lower` and `upper`,
  with the stored engine's results (characters, nulls, negative-bound error).
  A timestamp column is ISO text, so `substring(x, 0, 7)` is its month.
- Virtual graphs: a `DECIMAL(p, s)` with `s > 0` (Redshift, Databricks, files)
  reads as the nearest float instead of being refused; the stored engine has
  no decimal type, so values past 15 significant digits round.

## 0.37.0-beta.1 — experimental candidate

- Hybrid graphs: a property link (`stored_key`) is accepted when the property has
  an online index on the stored label, even if the label never declared it
  (a graph built with `db.createLabel` and written with undeclared
  properties). Attach used to refuse it with "has no property" (BW-1).

## 0.36.0-beta.1 — experimental candidate

- Virtual graphs: table-level ACL. Each `acl` field of a label may be a
  constant, `{"const": [...]}`, mixed with column fields. When every field is a
  constant, the reader's visibility is decided once per label: a hidden label
  reads nothing (no scan, no warehouse statement), and a visible one reads as
  for an unrestricted reader, so its aggregates, `LIMIT` and key lookups push
  down to a warehouse. Holds for virtual and hybrid graphs, streaming, and
  `vgraph materialize`, which copies the constants into stored node ACLs.
- Warehouse sources: a scan over the row cap or the byte limit answers a
  restricted reader with a generic "result too large" (same code), without the
  table or the cap.
- Hybrid graphs: `db.labels()` and `db.relationshipTypes()` list the virtual
  labels, relationship types and links of the attached graphs the reader may
  read.
- Hybrid graphs: a link can match its stored end by an indexed property of the
  stored label instead of `entity_id` (`"stored_key": {"property": "email",
  "normalize": ["lower", "trim"]}`), with the warehouse column normalized
  before the comparison. A value shared by several stored nodes gives an edge
  to each; a NULL gives none. `hgraph attach` refuses an unknown or ambiguous
  property, one without an online index, and a normalizer on a non-text type.
  Both directions use the index and the bind join's batches; the normalized key
  list is pushed to Redshift and Databricks as `LOWER(TRIM(col)) IN (...)`.

## 0.35.0-beta.1 — experimental candidate

- Fixes found by probing the Cypher engine and virtual graphs:
  - Virtual: a STRUCT, MAP or UNION source value panicked; it is now an
    "unsupported source value" error.
  - Virtual: `RETURN 1 AS a, 2 AS a` is refused (duplicate column name), as on
    the stored engine.
  - `toString` of NaN and infinities reads `NaN`, `Infinity`, `-Infinity` on
    both engines (the stored one printed `inf`).
  - Virtual: integer `/` is exact above 2^53 and `x / 0` fails with "/ by
    zero"; `toInteger('7.9')` truncates to 7 and `'0x10'`, `'1_0'` give null.
  - Virtual: `abs`, unary minus, `sum` and `avg` of a known string give a short
    semantic error instead of a DuckDB binder message.
  - Virtual: a warehouse type name can no longer close the `/* ... */` comment
    early in the mapped column type.
  - Thousands of prefix `NOT`, `-` or `+` no longer overflow the parser's
    stack; they hit the nesting cap.
  - `REMOVE c:Label` of the node's own label is refused instead of silently
    doing nothing.
  - String literals join `\uD83D\uDE00` surrogate pairs; ``` `` ``` inside a
    backtick-quoted name is one backtick.
  - Server: a size printed as `123 B` is accepted back by the parser.
- Hybrid graphs: one `MATCH` whose untyped patterns could land on two attached
  graphs in separate parts (`MATCH (a)-[r]->(b), (t:Ticket)`, or two untyped
  hops from one stored node) is refused as "one MATCH reading two attached
  graphs"; it silently left out the rows that combine the two graphs.
- Hybrid graphs: a lazy RUN of `MATCH (n) RETURN n` (one fragment per attached
  label) drops each streamed node's properties again, so it streams within a
  small memory limit instead of failing with the memory-limit error.
- Hybrid graphs: a retry of an attached graph whose opener panics counts as a
  failed attempt and is retried after the backoff; the graph stayed
  "retrying now" until a restart.
- Hybrid graphs: a label test on an unlabeled node (`NOT 'Event' IN labels(n)`,
  `n:Order`, and `NOT`/`AND`/`OR` over them) is decided per attached label
  when the query is planned, since a virtual node has exactly its table's
  label. A label whose test is false is not read at all, and what is left of
  the filter can go to SQL, so `MATCH (n) WHERE NOT 'Event' IN labels(n) AND
  n.__schema_marker IS NULL RETURN n LIMIT 300` (and its `WITH n LIMIT 300`
  form) sends the `LIMIT` to each table's scan instead of scanning whole
  tables, also on a warehouse table above the row cap.
- Hybrid graphs: a `MATCH` may cross two links. Stored, virtual, stored
  (`(a:Customer)<-[:PLACED_BY]-(o)-[:BILLED_TO]->(b)`) runs as one fragment
  whose second stored end is looked up by key per row; virtual, stored,
  virtual runs as one fragment on one attached graph, or is cut at the stored
  node when the links belong to two attached graphs. Untyped two-hop patterns,
  such as the neighbourhood `MATCH (e)-[]-(m)-[r2]-(n)`, answer instead of
  failing with "more than one link in a MATCH". A third link is refused.

## 0.34.0-beta.1 — experimental candidate

- `vgraph materialize` reads Redshift and Databricks sources (it refused them).
  A run reads one snapshot: Redshift one `REPEATABLE READ READ ONLY`
  transaction for the whole run, Databricks every mapped table pinned with
  `VERSION AS OF` at the start. Tables are copied, mapped columns only, into a
  DuckDB file of the run in pages (a Redshift cursor of 1,000 rows per fetch,
  one Databricks result chunk at a time), without the live row cap, and then go
  through the usual pipeline (bulk first load, upserts, deletes, dangling edges,
  state, report). Change detection: `databricks_cdf` reads Delta's change data
  feed (`table_changes`) between the state's version and the pinned one when
  the table has it, and hashes with the reason when it has no feed, the range
  was vacuumed, a commit of the range changed the schema or replaced the table,
  or the state's version is not in the table's history with the same commit
  time; Redshift hashes every row. Tested against the PostgreSQL stand-in and
  the Databricks mock (which gained versions, history and a change data feed);
  the live check kit materializes your table twice (first load, no change).
- Hybrid graphs: a query that reads only attached (virtual) labels, and so runs
  whole on the attached graph as one SQL statement, now pages by PULL as it
  does on a plain virtual graph: RUN answers before the first row, the
  statement's cursor is read as the client pulls, a Bolt RESET or DISCARD
  stops it while it runs or waits for the client, and memory follows the page
  instead of the result (a 10,000,000-row RUN passes within 4 MiB of query
  memory, where the materialized RUN failed with the memory-limit error).
  Snapshots and visibility are unchanged: the RocksDB snapshot is taken at
  BEGIN and the source is pinned at its first use. Queries that mix stored and
  virtual names keep their path.
- Warehouse sources: the bytes a scan buffers (text rows or Arrow batches) and
  copies into its DuckDB temp table are charged to the query's memory budget
  and pool, instead of sitting outside it. A scan the budget refuses fails with
  the engine's memory-limit error, before the row cap if the budget is smaller.
  The charge for a scan's temp table is released when the table is dropped (the
  next statement or bind batch of the transaction, or the end of the
  transaction), so a sequence of bind batches under a budget passes. A query
  near its memory limit that read a large warehouse scan can now fail with a
  memory-limit error where 0.33 passed; results are never wrong. The pages
  `vgraph materialize` copies are not charged to a query budget.
- Warehouse sources: an integer column compared with a float literal of
  magnitude 2^53 or more is no longer pushed to the warehouse, which could drop
  rows DuckDB keeps; the comparison runs locally.
- Hybrid graphs: unlabeled nodes and untyped relationships work. `MATCH (n)`,
  `MATCH (a)-[r]->(b)`, `MATCH (c:Customer)-[r]-(x)` and
  `OPTIONAL MATCH (e)-[r]-(n)` range over the stored labels and types and over
  every attached graph and link, one branch per backing; filters, `ORDER BY`,
  `SKIP`, `LIMIT`, aggregates and visibility run over all branches together,
  so results equal the same data in one stored graph. A pattern that would need
  two links in one `MATCH` (stored, virtual, stored), a node of such a pattern
  used again in a later pattern, and a write in the same statement are refused
  with `NotSupported`. Untyped patterns range only over the attached graphs the
  reader may read; with unknown attached names they fail with
  `DatabaseUnavailable`. `MATCH (n) ... LIMIT n` (no `ORDER BY`) pushes the
  `LIMIT` to each table's scan, one branch per label.
- Hybrid graphs: several virtual graphs can be attached to one stored graph
  (`"attach": ["lake", "desk"]`), each with its own links, grant and pinned
  snapshot. A name declared by two attached graphs, as a label or a type in
  either, or used as a stored name, is refused at `hgraph attach`. One `MATCH` reads one attached graph.
- Hybrid graphs: an attached graph whose source is down at server start stays
  registered; queries reading it fail with `DatabaseUnavailable` naming the
  graph and its source kind, and it is reopened on a background thread started
  by a query (queries never wait for it; after a failed attempt the next waits
  1 s, then doubling up to 60 s), without a restart. `hgraph status` lists
  each attached graph with its state.
- Hybrid graphs: a query run whole on an attached warehouse graph (for example
  `MATCH (p:Payment) RETURN count(p)`) pushes its aggregates to the warehouse,
  as on the virtual graph served by itself, instead of a capped row scan.

## 0.33.0-beta.1 — experimental candidate

- `UNWIND $list AS x MATCH (n:Label {entity_id: x})` (and `x.field` for a list
  of maps) resolves the keys 1,024 at a time, and reads the matched rows 128
  per multi-get, through the same path as `WHERE n.entity_id IN $list`;
  results, order, duplicates, visibility and snapshot behavior are unchanged.
  The batches are an optional cache charged like the `IN` index: when the
  query budget refuses it, the rows are read one by one as before, and its
  charge is released after each batch. The cache may use budget headroom that
  a later charge of the same query needs (on a hybrid graph, the rows of the
  attached side), so a query close to its memory limit can now fail with a
  memory-limit error where 0.32 passed; results are never wrong. Reading one property no longer walks the stored
  row twice. Measured over Bolt on 1,000,000 nodes, the server-side time of
  the 10,000-id read went from 37.0 to 31.6 ms (load average about 21); with
  the rows returned to a Python client the end-to-end time is the same
  (58 ms), because the client dominates. `MERGE` is unchanged.
- Warehouse sources: Redshift connections are pooled per (host, port, database,
  user). A transaction takes an idle connection, begins its snapshot as before
  and returns the connection after its rollback; a connection that errored or
  was cancelled is closed. Settings `server.virtual_warehouse_pool_idle_secs`
  (60) and `server.virtual_warehouse_pool_size` (8 idle connections across all
  clusters together; 0 turns the pool off). A connection closes once it is 30
  minutes old; a pooled `BEGIN` and the closing `ROLLBACK` are bounded at 5 s;
  a cancelled or timed-out statement the server does not answer within 1 s is
  abandoned (its thread and warehouse session last until the server answers
  or the connection breaks); every Redshift connection sets a 30 s TCP user
  timeout (Linux) and TCP keepalive (30 s idle, 10 s interval, 3 probes).
  Databricks pins every table of a statement (`DESCRIBE HISTORY`) in parallel
  before the first scan.
- Warehouse sources (M2, first slice): an aggregate over one Redshift or
  Databricks table (`count`, `count(DISTINCT)` of integers and booleans, `sum`,
  `avg`, `min`, `max`, grouped by integer or boolean columns, with filters the
  warehouse evaluates exactly) is computed by the warehouse when no ACL filter
  applies, and only the grouped rows are fetched: `MATCH (n:Label) RETURN
  count(n)` reads one row instead of the table, and no longer hits the row cap.
  Results are DuckDB's (`sum` sent as `DECIMAL(38,0)`, so an overflow fails as
  before; integer `avg` as sum over count in `DOUBLE`, which on x86-64 may
  differ from DuckDB's own `avg` in the last bit). A restricted reader,
  string keys, string `DISTINCT`/`min`/`max`, float sums and joins keep the
  previous path. `EXPLAIN` shows the pushed aggregate.
  On a 1,000,000-row table of the PostgreSQL stand-in over Bolt (3 interleaved
  rounds against 0.32.0-beta.1 on a loaded machine), a count went from 793.6
  to 51.8 ms, a count grouped into 100 groups from 508.7 to 74.3 ms, and a sum
  from 578.2 to 45.4 ms.
- Warehouse sources: a filter comparing a `REAL` (`FLOAT`) column with an
  integer past 2^24 (`weight = 16777217`, `>=`, `IN`) is no longer pushed.
  DuckDB compares it in single precision, while Redshift (`=`, `>=`) and
  Databricks (`IN`, sent as `DOUBLE`) compared in double, so the scan dropped
  rows the result should have kept; it is now filtered locally. Decimals
  against a `REAL` are still pushed (an `IN` list of them as a superset,
  without a `LIMIT`); a pushed aggregate's filter takes only values a `REAL`
  holds exactly. `DOUBLE PRECISION` (`DOUBLE`) columns push any value.
- Warehouse sources: `WHERE n.entity_id IN $ids` is pushed as an `IN` on the
  key (deduplicated, 10,000 values per statement), as `{entity_id: x}` already
  was; for an integer key, only the values that are an integer's text. Before,
  the scan read the whole table and failed at the row cap on a large one.

## 0.32.0-beta.1 — experimental candidate

- Hybrid graphs (M2, part): aggregates over the virtual side (`count`, `sum`,
  `avg`, `min`, `max`, also `DISTINCT`) grouped by stored values run in the
  SQL fragment as partial results per stored key, combined locally; fragments
  return only the properties a query reads; results of a one-part query
  without aggregation, `ORDER BY`, `DISTINCT`, `SKIP`/`LIMIT`, `UNION` or
  writes page by PULL, so RUN answers before the fragment ends, a client that
  stops pulling pauses it and a Bolt RESET or DISCARD ends it (a query made
  only of the attached graph's labels and types runs whole and is
  materialized; see the guide's Paging bullet); an
  attached virtual graph may be a `files` source (Parquet and Delta, local or
  object storage) or a live warehouse, pinned per transaction. On 1,000,000-row
  tables (3 interleaved rounds against 0.31.0-beta.1, load average about 4),
  counting the virtual neighbours of 10,000 stored keys went from 248.9 to
  51.9 ms (all-virtual count 61.6 ms; with the batched entity-id anchor below),
  and a count over every stored key from 4.4 to 1.5 s.
- Stored reads: an entity-id anchor (`WHERE n.entity_id IN $ids` on a label)
  resolves its ids with batched RocksDB point reads (1,024 keys per batch,
  through the transaction's snapshot and its own uncommitted writes) and reads
  the node rows in batches, with the same rows, order and ACL checks as
  before. An `x IN $param` list of 32 or more items gets a hash index once the
  same list has been probed 16 times in a query; the index is charged to the
  query budget as an optional cache, and when the budget refuses it the list is
  scanned as before. On 1,000,000 stored nodes (3 interleaved rounds against
  0.31.0-beta.1), counting 10,000 ids went from 181.2 to 24.8 ms, 1,000 ids
  from 4.37 to 2.43 ms; 100 ids and one id are unchanged (0.64 / 0.59 ms,
  0.40 / 0.40 ms), and a label scan filtered by a 200-string `IN` list went
  from 196.2 to 58.2 ms.
- Bulk first load: the SST files are built with the column families' table
  options (partitioned index and filters, bloom filters) and Zstd instead of one index
  block per file and LZ4, so a bulk-loaded store reads like one loaded by
  transactions. The runs ingested into the last level are never compacted, so
  before this the largest family kept whole-file index blocks and LZ4 for good.
- `vgraph show` also redacts secrets that are percent-encoded
  (`postgresql://u%3Apw@h/l`, `?%70assword=x`), the forms catalog validation
  refuses.
- Change detection of `vgraph materialize`, re-measured after the review fixes of
  0.31 (3 interleaved rounds against the hashing build, shared machine, load
  average 20 to 100): a run with no change 3.51 -> 0.11 s and 1.38 -> 0.06 GB
  (DuckDB directory), 6.26 -> 0.14 s and 1.07 -> 0.08 GB (DuckLake). The
  140,000-row change cycle ran 13.46 -> 6.47 s (directory) and 9.16 -> 6.56 s
  (DuckLake) but is not separable from the machine's load; the 0.31 figures for it
  stand as the quieter measurement. Same row counts as the hashing build in every
  run.
- Warehouse sources (experimental): a virtual graph can read Amazon Redshift
  (PostgreSQL protocol, simple queries, TLS) and Databricks SQL (Statement
  Execution API, Arrow results) live, one snapshot per transaction (a Redshift
  read-only transaction; a Delta version per table on Databricks), ACL on every
  row. Each table reference is a scan with its columns, own-column filters,
  semi-join key lists and `LIMIT` pushed; DuckDB computes the rest. A scan over
  `server.virtual_warehouse_max_rows` rows (default 1,000,000) or over
  `server.virtual_duckdb_memory_mib` downloaded bytes fails with a client
  error. Credentials only from the environment (`PGPASSWORD` or `~/.pgpass`;
  `DATABRICKS_TOKEN` or OAuth M2M). Hybrid graphs can attach such a graph.
  Tested against PostgreSQL 16 and a mock of the Databricks API
  (`scripts/warehouse_it.sh`), not against real accounts;
  `scripts/warehouse_live_check.sh` checks your own. See
  [warehouse sources](docs/warehouse-sources.md).

## 0.31.0-beta.1 — experimental candidate

- `vgraph materialize` no longer hashes every source row on a run that can tell
  what changed. A DuckLake source reads `ducklake_table_changes` between the
  state's snapshot and the run's; a DuckDB file or directory skips the tables of
  files whose fingerprint (inode, size, both times, header digest, no write-ahead
  log) is as recorded. The report names `change_detection` per table
  (`ducklake_feed`, `file_fingerprint`, `hash`) and the reason when it hashed;
  `--no-feed` forces hashing. On 4 labels and 4 relationship types of 1M rows
  each (3 interleaved rounds, shared machine): a run with no change 3.13 ->
  0.10 s and peak RSS 1.47 -> 0.05 GB (DuckDB directory), 2.73 -> 0.14 s and
  1.14 -> 0.07 GB (DuckLake); the 140,000-row change cycle 7.53 -> 5.99 s on
  DuckLake and unchanged (5.9 s) on DuckDB files, whose changed files are hashed
  whole. A rebuilt or restored DuckLake catalog, an expired snapshot inside the
  range, a table dropped and created again, a DuckDB file with a view that reads
  more than the file, and a Brainwire or DuckDB upgrade all make the run hash.
  The first run after the upgrade hashes once (the state gains `source.json` and
  the edges' dangling rows). Rows that take a new id are written in key order,
  then source order, so a repeated key keeps its last row as in a first load.
- Hybrid graphs (M1, experimental): a stored graph can attach one virtual graph
  (`brainwire hgraph attach|status|detach`) and link a stored label to a virtual
  one by key, so one Cypher statement reads both. See
  [hybrid graphs](docs/hybrid-graphs.md).

## 0.30.0-beta.1 — experimental candidate

- **Behaviour change (virtual graphs):** a DuckLake definition whose Postgres
  catalog string holds a password worked in 0.29 and is now refused. At start
  the server skips that one graph (clients get `DatabaseNotFound` for it) and
  serves the rest; `brainwire vgraph show <name>` explains why. Move the
  password to `PGPASSWORD` or `~/.pgpass` and recreate the graph.
- Stored-graph reads: a label scan decodes properties, filters, grouping,
  aggregates, `ORDER BY` and the ACL check from the row bytes it already holds,
  and a node bound by entity id, an index or an expansion reads its row once per
  binding instead of once per property. Measured against 0.29 on the same store
  (3 interleaved rounds, `benchmarks/stored-reads/`): avg/min/max of a property
  for an ACL-restricted reader 2,806 -> 602 ms at a 64 MiB cache, count grouped
  by property 533 -> 70 ms at 1 GiB, reading 1,000 ids x 22 properties 61.5 ->
  17.1 ms (restricted) and 26.6 -> 14.7 ms (unrestricted). Point lookups, hops
  and label counts are unchanged.
- **Memory behaviour change (stored graphs):** index and filter blocks of every
  column family now live in `memory.cache` (partitioned, L0 pinned, no filters on
  the last level) instead of outside it. This bounds memory on large stores but
  makes them compete with data blocks, including the index blocks of SST files
  written by 0.29, which are not rewritten until RocksDB compacts them. Size
  `memory.cache` for data plus index and filter blocks
  (`docs/stored-read-performance.md` has an 8 GiB recipe). An older binary opens
  a store written with these options but measured about 1.8x slower on
  ACL-heavy reads.
- One virtual graph definition that no longer loads (for example a mapping stored by an older version that today's rules refuse) no longer breaks the others: the server skips it with a log line, `vgraph status` and `list` report it as failed with the reason, `vgraph show` prints it as stored (secrets redacted), and `materialize` of another graph is unaffected.
- Virtual graphs read S3-compatible object storage: a `files` or `ducklake` source
  takes an `s3` block (`endpoint`, `url_style`, `use_ssl`, `region`), so MinIO, R2
  and Ceph work with credentials from the environment. DuckLake works with a
  Postgres catalog and an `s3://` data path (a catalog string with a password is
  refused; use `PGPASSWORD` or `.pgpass`). The Redshift UNLOAD layout, Delta tables
  with checkpoints, schema evolution, deletes, deletion vectors and column mapping,
  and DuckLake snapshots are now tested against MinIO and Postgres containers on
  every CI run (`scripts/lake_it.sh`); the docs say what was and was not verified.
- A source that needs DuckDB extensions and has no directory configured now names
  the config key, the environment variable and the extension files to install.
- Fixed: with `"cache": true`, a table with a timestamp column the mapping does not
  use, or one mapped as both a node and an edge table, failed with a binder error
  when read from the cache.
- Virtual graphs: `toLower`, `toUpper`, `trim`, `ltrim`, `rtrim` and `replace` refuse a non-string argument with a semantic (client) error, as on a stored graph.
- `examples/virtual_graph/`: a runnable virtual graph over a small synthetic DuckDB file, and a short virtual graph section in the Python client guide.
- A virtual graph mapping error is reported as `Neo.ClientError.Statement.ArgumentError` instead of a transient code, so drivers stop retrying it; a source that cannot be reached stays transient.
- Virtual graphs: `trim` removes the same characters as on a stored graph (Unicode whitespace, not only the space character), and `ltrim`, `rtrim` and `replace` are translated with the stored engine's results, including an empty search string.
- `vgraph list` (name, source kind, governed, cache, counts; no source is opened) and `vgraph show <name>` (one JSON document with the stored mapping and the source status; exits 1 when the source failed; `password=` values and URL passwords are shown as `***`).
- `vgraph status` exits with status 1 when any source failed (the report is still printed) and says `no virtual graphs defined` when there are none.
- At start, a virtual graph that fails to open is logged with a pointer to `vgraph status`, and one that opens is logged as loaded.
- `vgraph create` and `vgraph drop` say to restart the server when one is running on the data directory.
- Concurrent write transactions share one synced WAL write (group commit). A
  commit is still checked against every earlier committer, gets its sequence in
  commit order and returns only once its writes are durable; `begin` no longer
  waits for another transaction's fsync. Full-text jobs, full-text statistics
  and identified requests still write alone. At the store level, 4 threads
  committing one key each went from 26.3K to 49.2K commits/s (measured by the
  reviewer, debug build). `SET` on a matched node, updates of an existing
  relationship and `db.setNodeAcl(s)` read less. Together, on a store with
  4,000,000 nodes and relationships, 4 Bolt sessions updating existing nodes
  (read + MERGE/SET + ACL per 1,000-row transaction) went from 38.6K to 46.2K
  rows/s, and `MERGE (a)-[e]->(b) SET e += map` on existing relationships from
  125K to 201K rows/s; commit is 2–5% of such a transaction, so most of that is
  the read reductions. `benchmarks/merge_load.py` replays these shapes.
  If a group's writer fails or panics, every commit in that group reports
  `CommitOutcomeUnknown` and later commits fail until the store is reopened,
  instead of waiting forever. Two error kinds changed: `SET` on a node whose
  label is absent from the catalog (an inconsistent catalog) is now a
  `Neo.DatabaseError.General.UnknownError` instead of a semantic client error,
  and updating a relationship that must exist reports "relationship no longer
  exists" before a missing endpoint's node-not-found error.
- `vgraph materialize` loads a first run through a bulk loader: the rows become
  the same keys and values store transactions would write, sorted in bounded
  memory (`--bulk-memory`, default 1 GiB) into RocksDB SST files, ingested and
  published as one commit. The report says `"mode": "bulk"` or
  `"transactional"`; `--no-bulk` keeps the old path, and an ineligible store or
  input falls back to it with the reason in `bulk_fallback`. The first load of 4M
  nodes and 4M relationships (1,000,000-row tables) took 15.0 s instead of
  113.0 s (median of three interleaved rounds, 2 GiB budget, 3.0 GB peak RSS
  instead of 2.3 GB); with the 1 GiB default, 16.9 s at 2.2 GB. A publish that
  stops part way leaves a `bulk_load_pending_v1` column family, so older
  binaries refuse the store until this version reopens it and undoes the load.

## 0.29.0-beta.1 — experimental candidate

- Virtual graphs can keep a local sorted cache (`"cache": true` in the mapping):
  the mapped columns of every table in a DuckDB file under
  `data_dir/.vgraphs/.cache/`, node tables sorted by key and edge tables twice
  (by source, by target), in 4,096-row groups. A two-hop pattern from one node
  over 1,000,000-row tables went from 102 ms to 17 ms over Bolt (126 ms to
  26 ms for a restricted reader). A transaction reads
  the cache only when it was built from its own snapshot; otherwise it reads the
  source and a rebuild starts in the background (one build at a time across the
  server). A `files` snapshot includes each Parquet file's size and modification
  time, so a file overwritten under the same name is rebuilt; a graph reading
  `https://` files cannot set `"cache": true`. EXPLAIN gains a `cache` column.
- Virtual graphs have a `files` source: Parquet (a file, a glob or a
  Hive-partitioned directory) and Delta tables, local or in S3, GCS or Azure
  storage, read in place through DuckDB. Each Bolt transaction pins a Delta
  version or a Parquet file list, and credentials come from the host's
  credential chain, never the mapping.
- Virtual graphs evaluate a restricted reader's ACL as a SQL predicate
  (`list_has_any` / `list_has_all`) instead of a Rust function per row, so
  DuckDB filters inside the scan. On 1,000,000-row tables, restricted reads got
  2 to 4 times faster (a label count 93 ms to 15 ms, a 500-id page 60 ms to
  15 ms, `count(r)` by type 1.1 s to 0.39 s with the new thread default).
  Readers with document grants keep the Rust function.
- Virtual graphs spill large joins, sorts and aggregates to
  `data_dir/.vgraphs/.spill/` (`serve/` for the server, `cli/` for `vgraph`
  commands) up to `server.virtual_duckdb_spill_mib` (default 4096; 0 turns it
  off) instead of failing at the DuckDB memory limit. A two-hop pattern from one
  node went from 196 ms to 96 ms.
- **Behaviour change:** `server.virtual_duckdb_threads` now defaults to 0, half
  the cores, at most 8 (was 2); set `server.virtual_duckdb_threads = 2` to keep
  the old behaviour. Values above 256 are now refused at startup. With spilling
  turned off (`virtual_duckdb_spill_mib = 0`), more threads share the same
  memory limit, so a query that fit before can fail with the memory error; set
  the threads to `2` if memory errors appear.

## 0.28.0-beta.1 — experimental candidate

- Native full-text search: `CREATE FULLTEXT INDEX`, the ontology
  `fulltext_fields` declaration and `db.index.fulltext.queryNodes` rank nodes
  with BM25 under the reader's ACL, with an online build and incremental
  maintenance. V1 supports terms, `+term` and `-term`. Not available on cluster
  or virtual graphs, and a store with a full-text index must not be opened by an
  older binary. See the [guide](docs/fulltext.md). On 1M documents it builds
  at about 15,000 docs/s with the default threads and 18,000 with 8 (target
  20,000), and meets the disk, query, restricted-reader and open-time targets.
  `server.fulltext_build_threads` sets the build's analysis threads; the
  default is half the cores, at most 4.
- A node write reads its label's full-text declarations once per transaction,
  not once per write. A 500,000-node load without full-text indexes runs at
  main's speed (about 398,000 nodes/s against 395,000; without the memo it
  was 16% slower).
- Dropping a full-text index deletes its keys with one RocksDB range
  tombstone instead of 1,024 keys per commit, which rescanned its own
  tombstones: 4.1M keys took 353 s, now 207M keys (1M documents) take 0.04 s,
  and a pending drop no longer delays other index builds.
- The total write-ahead log is capped at twice the memtable budget. Before, a
  store kept every log file until the rarely flushed `meta` family flushed.
  The cap costs no load speed: 15M nodes without full-text load at 337,000
  nodes/s with it and 331,000 without, and the store is 539 MB instead of
  2.7 GB.
- `SHOW INDEXES YIELD` and `db.showIndexes` list full-text indexes and gain
  the columns `type`, `populationPercent`, `options`, `documents` and
  `truncatedDocuments`. `db.indexes` and a bare `SHOW INDEXES` keep their
  columns and do not list full-text indexes, so an older client keeps working
  and does not see them. The TUI's Indexes pane now reads `db.showIndexes`.

## 0.27.0-beta.3 — experimental candidate

- Report a virtual-graph query that ran out of time as "query execution
  deadline exceeded", as on a stored graph, instead of the transaction's
  deadline; the release verification of 0.27.0-beta.2 failed on this
  intermittently.

## 0.27.0-beta.2 — tagged, not published

The release verification failed (see 0.27.0-beta.3); its changes ship in
0.27.0-beta.3.

- Virtual-graph results stream to the client in pages of 1,000 rows instead of
  being held in memory until consumed, and the time waiting for the client no
  longer counts toward the query timeout. Reading 1,000,000 whole nodes now
  works (19 s, about 218 MB peak server memory). See
  [Measured on real per-element tables](docs/virtual-graphs.md#10-measured-on-real-per-element-tables).
  Distinct nodes and relationships returned by one result count toward the
  per-query memory limit, so an enormous result fails with the memory error
  instead of growing the process.
- Publish a `-virtual` image variant after each release,
  `ghcr.io/<owner>/brainwire:<tag>-virtual`: the release built with virtual
  graphs and `vgraph materialize` (`virtual-duckdb`). It is verified per
  architecture by `crates/server/tests/virtual_container.py` before the manifest
  is created; the plain `<tag>` image is unchanged. See
  [Build with virtual graphs](docs/virtual-graphs.md#1-build-with-virtual-graphs).

## 0.27.0-beta.1 — experimental candidate

- Add `brainwire vgraph materialize <name> --into <graph>` (builds with
  `virtual-duckdb`, offline): copies a virtual graph into a stored graph, then
  on each run writes only the keys whose content hash changed, with the same
  node and relationship identity as the virtual graph. See
  [Materialize into a stored graph](docs/virtual-graphs.md#11-materialize-into-a-stored-graph).
  The state is one Parquet file per table and the diff runs inside DuckDB. On
  8 per-element tables of 1,000,000 rows: first load 102 s, a run without
  changes 4.2 s, an incremental cycle 6.1 s (one local run each). A recreated
  or restored target is reloaded, a first run into a graph it did not write
  needs `--full`, and edges whose node left the source are counted as
  dangling instead of failing the run.

## 0.26.0-beta.4 — experimental candidate

- Fix the test that made the release verification of 0.26.0-beta.2 and
  beta.3 abort at exit on Linux (a detached query worker closed RocksDB while
  the test process exited). No product change from 0.26.0-beta.3.

## 0.26.0-beta.3 — tagged, not published

The release verification failed for the same reason as 0.26.0-beta.2; its
changes ship in 0.26.0-beta.4.

- Read a directory of DuckDB files as one virtual-graph source: each
  `*.duckdb` file is attached read-only under its name and tables are
  `file.schema.table`, so a per-element export is read in place. The
  differential oracle runs the per-type corpus on such a directory.
- Answer `CALL db.memory()` on virtual graphs (instance administrators only,
  as on stored graphs); the terminal's memory view works on them again.
- Name the source memory limit (`server.virtual_duckdb_memory_mib`) when
  DuckDB runs out, instead of reporting a zero-byte allocation.
- `brainwire shell --overview --graph <virtual>` explains that virtual graphs
  are inspected with `--connect`.
- A virtual-graph query that returns whole nodes or relationships with a
  `LIMIT` joins only their keys and fetches properties for the returned rows,
  so a `LIMIT 100` over million-row tables no longer runs out of memory.
- The default `server.virtual_duckdb_memory_mib` is 1024 (was 256).
- Close the shared catalog host at exit; a test process could abort after a
  clean run.
- `docker build --build-arg FEATURES=virtual-duckdb` builds an image with
  virtual graphs; the default image is unchanged.

## 0.26.0-beta.2 — tagged, not published

The release verification failed: a test binary aborted at exit after its
tests passed (fixed in 0.26.0-beta.3). Its changes ship in 0.26.0-beta.3.

- Widen the experimental virtual graph Cypher: `labels(n)` and its common
  forms, label inference from typed relationships, undirected, untyped and
  multi-type relationships and unlabeled nodes (expanded into a `UNION ALL` of
  table combinations, capped at 64 per clause and 150 table references per
  query).
- Answer the schema discovery procedures (`dbms.components()`, `db.labels()`,
  `db.relationshipTypes()`, `db.propertyKeys()`, `db.schema()`, index calls and
  `SHOW INDEXES`) on virtual graphs from the mapping, and extend the
  differential oracle with a per-type table layout. See the
  [guide](docs/virtual-graphs.md).
- Support `keys(n)` / `keys(r)` and `=` / `<>` / `IS NULL` between nodes or
  relationships on virtual graphs, with the stored graph's semantics, and add the
  adapter query shapes to the differential oracle.

## 0.26.0-beta.1 — experimental candidate

- Add experimental read-only virtual graphs over DuckDB and DuckLake tables
  (`brainwire vgraph create|status|drop`, build feature `virtual-duckdb`). A
  limited Cypher subset is translated to DuckDB SQL. Restricted readers go
  through the stored graph's `NodeAcl` rule: a governed graph reads ACL columns
  per row, and rows without ACL metadata (a NULL `allow`, or any row of an
  ungoverned graph) are invisible to them. Not in the default build or
  published images; standalone servers only; performance targets are not
  measured. See the [guide](docs/virtual-graphs.md) for the known limits.

## 0.25.0-beta.2 — experimental candidate

- Support limited `SHOW INDEXES YIELD ... WHERE ... RETURN` queries with
  `labelsOrTypes` and `properties` lists. Plain `SHOW INDEXES` and
  `CALL db.indexes()` keep their existing output.
- Add the read-only MCP `brainwire_search_text` tool. It filters up to 100
  explicit candidate IDs by substring using the reader's existing permissions
  and context limits; it does not provide full-text ranking.
- Stop retaining optional raw node rows during scans so that the cache cannot
  consume memory needed by a later projection. In a local synthetic scan
  comparison this reduced throughput by 7–11%; the tradeoff is documented.
- Extend tests for index metadata, output bounds, ACL changes and query-memory
  refusal. Update the Cypher, MCP and memory guides and the Pages content.
- Document a remaining regex-cache limitation: under a tight query budget,
  retained compiled patterns can cause a later projection to be refused.
  These changes do not establish a process-wide RSS ceiling or production
  qualification.

## 0.25.0-beta.1 — experimental candidate

- Present the database around connected data, with agent context as one use case.
- Add an optional UTF-8 JSON response budget to the agent-memory example.
- Reject missing or malformed reservation markers during object-storage restore.
- Refresh terminal guides and build the Markdown guides as Pages content.
- Keep the project available under Apache-2.0. Release checks and deployment
  qualification remain necessary before publication.

## 0.24.0-beta.4 — experimental candidate

- Make the Homebrew tap and its macOS install command easier to find.

## 0.24.0-beta.3 — experimental candidate

- Publish three reproducible synthetic comparison receipts for the
  v0.24.0-beta.2 image, with the workload and limitations.
- Record a short 2 GiB pressure-admission smoke on the published beta.2 image.
- Update the macOS source formula to v0.24.0-beta.2.

## 0.24.0-beta.2 — experimental candidate

- Avoid redundant relationship existence reads during unkeyed Cypher writes
  while preserving transaction conflict checks and direction semantics.
- Add an experimental helper to upload verified local checkpoints to MinIO
  and restore them with checksums; active data remains on local disk.
- Add a source Homebrew formula, a Portuguese getting-started guide and a
  simpler bilingual documentation entry point.
- Record a reproducible VHS demo using the published v0.24.0-beta.1 image.

## 0.24.0-beta.1 — experimental candidate

- Enforce optional scalar property types on newly created standalone graphs,
  with a format guard against older binaries. Existing and replicated graphs
  cannot be converted in place.
- Show declared scalar types in the local and connected ontology inspector.

- Add a bounded Python example for named graph metrics and a separate typed
  batch validator. These are client-side tools, not database constraints or a
  complete semantic modeling engine.
- Expose a read-only relationship merge-key check for clients that require
  distinct events between the same endpoints.
- Admit existing relationship payloads against the query budget before
  decoding them during writes, and avoid copying endpoint properties that
  relationship existence checks do not use.
- Require verified TLS for remote connections in the agent examples; local
  tunnels and loopback development remain available.

## 0.23.0-beta.2 — experimental candidate

- Clarify the release history for the native TLS candidate.

## 0.23.0-beta.1 — experimental candidate

- Add optional TLS-only Bolt transport with server certificate verification in
  the native client and probe. Authentication and graph grants remain required
  for protected deployments. Certificate rotation requires a restart.
- Add a protected Compose overlay for a TLS-capable image and tests for
  connection security, authenticated access and restart recovery.
- Record a 60-minute mixed-load and restart diagnostic on the published
  v0.22.0-beta.3 image, with its workload and limitations.

## 0.22.0-beta.4 — experimental candidate

- Refuse authenticated native TUI and probe connections to non-loopback
  addresses by default, before opening a socket. This changes remote client
  behavior: use a loopback tunnel, or explicitly opt in only when the entire
  external network path is already encrypted. This does not add native TLS.

## 0.22.0-beta.3 — experimental candidate

- Record a 30-minute synthetic mixed read/write and process-restart diagnostic
  for the local v0.22.0-beta.1 candidate, with its memory and recovery limits.

## 0.22.0-beta.2 — experimental candidate

- Create checkpoint backup directories and files with restrictive POSIX modes
  from the start, including the manifest; check destination filesystem ACLs.

## 0.22.0-beta.1 — experimental candidate

- Add a bounded agent-memory example that records and recalls project decisions
  and their reported sources, with authenticated Bolt and visibility tests.
- Add an initial, bounded Markdown vault import example with local preview,
  wiki links and a single transaction into a dedicated standalone graph.
- Make the README and documentation site easier to explore, with a recorded
  synthetic terminal demo and explicit beta boundaries.
- Clarify the different cgroup failure behavior for RUN admission and active
  query-growth sampling.

## 0.21.0-beta.2 — experimental candidate

- Record a new single-run million-node comparison and a separate 100,000-node
  DuckLake acceptance, with their conditions and limitations.

## 0.21.0-beta.1 — experimental candidate

- Add an incremental local DuckDB snapshot importer with a private resumable
  journal, bounded batches and explicit deletion ownership. It compares
  snapshots rather than consuming CDC and requires a single-writer contract.
- Add bounded `db.assertNodeState` transaction guards for standalone writes.
  DuckLake synchronization verifies each batch's lease, cursor and mapping
  contract in the same transaction. Replicated mode is not supported.
- Let explicitly opted-in search providers receive a bounded candidate scope
  before ranking. Graph visibility and scope are still enforced on returned IDs.
- Fix snapshot import CLI status reporting after a successful import.

## 0.20.0-beta.2 — experimental candidate

- Reduce intermediate allocations for label-qualified `entity_id` lookups,
  preserving transaction snapshots and node visibility checks. Clarify that
  `db.propertyKeys()` describes declared catalog fields, not arbitrary extras.
- Bound accounted query growth by a periodically sampled cgroup margin as well
  as RSS. Stale or unreadable known limits refuse new growth; the change adds
  no cgroup gate to Bolt ingress. This is not a global RSS ceiling.
- Reject unsupported timestamp precision and timezone offsets in the timeline
  example instead of silently truncating event times. Accepted inputs use `Z`
  or `±HH:MM` and at most six fractional digits.
- Add an authenticated Bolt acceptance test for a concurrent ACL revocation:
  a stale stamp in the same transaction conflicts, and the revocation survives
  restart. Document the separate risk of carrying cached ACLs into a new
  transaction; this is not a general serializable-read guarantee.
- Repeat the synthetic one-million-node comparison three times on a local
  candidate image, retaining the raw receipts and a reproducible median chart.
- Keep the ingestion safeguards and synthetic benchmark evidence from beta.1.

## 0.20.0-beta.1 — experimental candidate

- Bind each DuckLake synchronization checkpoint to its source generation,
  mapping, graph, writer principal and endpoint policy. A changed or legacy
  contract is refused before workers start. This is a **breaking change**:
  supply `--source-identity` (or `source_identity=`), declare
  `ImportCheckpoint.contract_fingerprint`, and follow the
  [migration guidance](docs/parallel-ingestion.md#ducklake-full-load-then-incremental).
- Refuse Decimal values that cannot be represented exactly as floats instead of
  silently rounding; explicitly map source text or `DOUBLE` as appropriate.
  A failed import can have committed earlier batches and retains its lease.
- Run a small real DuckLake snapshot, checkpoint race and incremental-sync
  acceptance test in CI using a pinned DuckDB version.
- Add a reproducible million-node, two-million-edge synthetic comparison,
  including raw results, the failed first harness attempt, and process-restart
  checks. Separate runs use v0.19.0-beta.1 and a locally built v0.20 candidate,
  not the published v0.20 image. Settings differ between engines and neither
  run qualifies production performance.
- Record short 512 MiB, 2 GiB and 3 GiB cgroup pressure checks against a local
  candidate image, including refusal, rollback and recovery. These are not a
  hard RSS limit or a sustained-capacity qualification.
- Record a 30-minute synthetic 2 GiB read soak with delegated ACLs; the small
  dataset did not approach the memory limit.
- Simplify the README, add an agent quickstart and reusable prompt, and show the
  benchmark and its limits on the docs site. Clarify Colima bind mounts and
  current online-catalog capabilities.

## 0.19.0-beta.1 — experimental candidate

- Narrow provider-ranked context to an optional bounded set of candidate IDs
  before authorization and reciprocal-rank fusion. The scope is supplied by
  the application and is not a permission boundary or a shared snapshot.
- Add a runnable synthetic company-context example with a declared ontology,
  decisions, source references and a project-scoped lookup.
- Refresh the logo, documentation site and terminal palette. The terminal
  remains a read-only workspace for the capabilities described in its guides.


## 0.18.0-beta.6 — experimental candidate

- Reject clearly oversized strings and collections in node and edge batch
  writes and deletions before serializing a complete JSON copy.
- Keep existing byte accounting and per-batch commit behavior. This does not
  bound source, driver or server memory.
- Expose client-side oversized-item failures as `BatchTooLargeError`, a
  `ValueError` with the item type and configured byte limit that can be passed
  between Python worker processes.
- Exercise recovery of two independent graphs with uncommitted writes at a
  crash, and explain how to create another graph while the server is stopped.
- Record short 512 MiB, 2 GiB and 3 GiB pressure tests plus local mixed-load
  recovery diagnostics. These do not qualify a global RSS ceiling.
- Reduce a benchmark test's sensitivity to slow process startup.
- Document explicit private-CA trust for Python runtimes that ignore
  `SSL_CERT_FILE`; add an opt-in strict TLS test for that configuration.
- Measure generated code-graph JSON in small batches instead of making a
  second complete serialized graph solely to enforce the output limit.

## 0.18.0-beta.5 — experimental candidate

- Reject oversized context IDs and search text before creating a UTF-8 copy.
  This is input validation, not a process-wide memory limit.

## 0.18.0-beta.4 — experimental candidate

- Check nested context values before serialization and refuse values over the
  byte budget or 256 levels deep without materializing a large JSON copy.
  Driver allocations and process RSS remain outside this bound.

## 0.18.0-beta.3 — experimental candidate

- Reject obviously oversized context string properties before making an extra
  JSON copy. Driver allocations and overall process RSS remain unbounded.

## 0.18.0-beta.2 — experimental candidate

- Check context-search and reranking JSON size incrementally, avoiding a full
  extra serialized response allocation while preserving the output limit.

## 0.18.0-beta.1 — experimental candidate

- Explore bounded visible instance paths in outgoing, incoming or mixed
  directions using the Python context helper.
- Quarantine a store after an uncertain native commit result until reopening,
  including stores without an identified-request ledger.
- Account for a conservative write-batch materialization estimate before
  standalone Cypher commits; refuse work exceeding the query budget.
- Harden credential-file loading in Python examples against named pipes and
  group/world-writable files on Unix.

## 0.17.0-beta.3 — experimental candidate

- Explain the RocksDB write path, SST levels and compaction with a diagram in
  the README and practical storage guidance in the architecture guide.
- Retain the query-memory and quorum recovery improvements in beta.2.

## 0.17.0-beta.2 — experimental candidate

- Reduce avoidable intermediate copies in Cypher value inspection and list
  functions; query budgets and other materialization still apply.
- Validate persisted quorum request records and the initialization marker at
  startup, rejecting malformed encodings while preserving the existing format.
- Simplify the documentation, add architecture diagrams, and archive historical
  benchmark artifacts without changing their recorded data.

## 0.17.0-beta.1 — experimental candidate

- Add bounded schema-path discovery, ACL-aware instance path samples, and
  configured-provider context search with rank fusion. Search providers are
  supplied by the application; this does not add native vector or text indexes.
- Improve connected TUI navigation and explain the scope of graph and memory
  views. Refresh the logo, documentation site, installation guide and README.
- Add unit tests and authenticated integration checks for the context APIs,
  including visibility of intermediate nodes in graph paths.

## 0.16.0-beta.3 — experimental candidate

- Reuse a ready relationship property index for eligible keyed `MERGE` calls;
  otherwise retain the pair scan. Full key validation and conflict detection
  remain in place. No new on-disk format is introduced by this optimization.
- Account for peak temporary key decoding rather than summing allocations
  already released during a keyed scan; the matched full record is still
  admitted before an update.
- Add a paginated explicit-event timeline example, a standalone `SHOW INDEXES`
  alias and advisory retained-log capacity in Raft diagnostics.
- Add reproducible synthetic diagnostics for high-degree keyed writes and
  mixed reads and writes followed by an abrupt restart.

## 0.16.0-beta.2 — experimental candidate

- Narrow eligible relationship-type scans to catalog endpoint labels, including
  endpoint access checks. This is not a constant-time count store.
- Add opt-in relationship property indexes for standalone graphs, with online
  population and TUI status. Enabling them changes the disk format; read the
  [upgrade and rollback guide](docs/relationship-property-indexes.md).
- Record a synthetic wide-graph comparison and short 2/3 GiB container
  pressure checks. These do not establish production memory or failover limits.

## 0.16.0-beta.1 — experimental candidate

- Declare immutable merge keys when creating a new relationship type online on
  a standalone server. Existing relationship identities cannot be changed.
- Send a single bounded Python node or edge batch with a caller-supplied request
  ID on supported servers. No automatic replay occurs; reconcile unknown outcomes.
- Inspect one standalone request outcome in the connected TUI. `not_recorded`
  is inconclusive and quorum lookup uses a different contract.
- Record synthetic event, crash and restart checks, including a 10,000-edge
  high-degree pair where lookup cost increased. Historical revisions, a global
  batch dashboard and production qualification are not included.

Earlier release details are available in [GitHub Releases](https://github.com/allandefraga/brainwire/releases).

## 0.15.0-beta.8 — experimental candidate

- Account for temporary row copies and check deadlines during Cypher list
  quantifiers; this does not guarantee a process RSS limit.
- Reject unreadable persisted Raft vote metadata at startup without rewriting it.
- Add an optional Kubernetes disruption budget for the single authenticated
  persistent instance. This blocks voluntary eviction, not machine failure.

## 0.15.0-beta.7 — experimental candidate

- Apply `TCP_NODELAY` to accepted Raft peer sockets, matching outbound sockets
  and avoiding a possible Linux delay between the frame header and body.
  A [local peer diagnostic](docs/benchmarks/2026-11-04-raft-peer.md) records
  the same test before and after the change; it is not a production SLO.
- Fix the release-version check for the refreshed documentation layout. The
  beta.6 tag remains available, but its GitHub verification did not complete.

The keyed-relationship, integration, memory, security and visual improvements
from beta.6 are included below. Distribution remains experimental.

## 0.15.0-beta.6 — experimental candidate

- New relationship types can opt in to immutable string merge keys in their
  ontology, allowing distinct events between the same endpoints. Existing types
  keep their endpoint-pair identity; conversion requires a new graph and source
  reingestion. Keys use a budgeted pair scan rather than an index.
- The Python single-edge update now matches an existing edge without creating
  one. Pair-based DuckLake edge synchronization rejects keyed types before
  acquiring a lease, and the schema reports configured keys.
- Connected schema inspection accepts the new metadata. All writers and
  voters must be upgraded before using keyed graphs; older binaries can ignore
  the policy. Do not downgrade a keyed volume.
- Account and deduplicate `entity_id IN` candidates before primary-key seeks,
  and check deadlines during candidate processing. Native Unix Bolt clients
  reject credential files writable by group or others.
- Refresh the graph logo, documentation colors and TUI selection hierarchy.
  Extend the local quorum acceptance test to cover keyed edges across failover
  and restart; this is not multi-machine qualification.
- Record a short synthetic 100,000-node load and restart in a 2 GiB container;
  this is not sustained-load qualification or a cross-database comparison.

This does not add native temporal history, recover overwritten events, qualify
multi-machine failover, or guarantee a global RSS ceiling.

## 0.15.0-beta.5 — experimental candidate

- Preserve fresh RUN RSS observations for query reservation headroom until a
  later sampler confirms relief, including overlapping equal-valued readings.
- Reject Raft log entries with regressing leader identities, including a lower
  node ID in the same term; reopening an inconsistent log now fails closed.
- Add a bounded-row chronological reader to the explicit timeline example.
  It is application-managed, may scan and sort more rows, and is not a native
  history or pagination feature.

Relationship `MERGE` still keys by endpoints and type; existing integrations
using its properties to distinguish events need a model migration. A hard RSS
ceiling, native historical revisions and multi-machine failover remain open.

## 0.15.0-beta.4 — experimental candidate

- Add a Python example for recording explicit timeline milestones as separate
  event nodes, with deterministic IDs and transactional writes. This is an
  application-managed model, not automatic graph history.
- Reject regressing or incomparable Raft votes before persisting them.
- Relationship `MERGE` still identifies edges by endpoints and type; distinct
  property-keyed milestones on the same pair may overwrite each other. Existing
  integrations using that pattern need a model migration and may need to
  reingest missing events. The example does not change those integrations.

The example and local replication checks do not qualify production recovery,
multi-machine failover or a process-wide memory limit.

## 0.15.0-beta.3 — experimental candidate

- Retry a DuckLake sync transaction with bounded backoff only when the server
  explicitly confirms an `Outdated` conflict rolled back. Never retry an
  unknown commit outcome or a lost connection automatically. Failed workers
  still retain the source lease and do not advance its cursor.
- A synthetic 10,000-node, four-worker DuckLake/Bolt workload exposed
  contention between deletions of nodes sharing an edge in beta.2. The same
  workload passed twice after this fix. This does not qualify all workloads.

## 0.15.0-beta.2 — experimental candidate

- Sample process RSS at RUN admission as well as periodically, using the higher
  available reading. This reduces a sampling gap but does not create a hard
  process-wide memory ceiling; it adds up to two OS RSS reads per RUN.
- Reject regressing or log-inconsistent Raft commit markers before persistence.
- Add `toBooleanList`, `toIntegerList` and `toFloatList` for supported Cypher.
- Fetch and delete missing DuckLake snapshot keys in bounded Python batches.
  The DuckDB anti-join and graph enumeration have separate memory needs.

Native Bolt TLS, graph history, CDC, native ANN/BM25, and multi-machine failover
qualification remain open. Use rebuildable data for controlled beta trials.

## 0.15.0-beta.1 — experimental candidate

- Consider Linux cgroup v2 `memory.high` as well as `memory.max` when admitting
  new queries; diagnostics identify the selected threshold. This is cooperative
  admission, not a hard RSS limit or a guarantee against kernel throttling.
- Reject Raft log entries with a missing origin or regressing terms before
  persistence, so invalid appends cannot create a log that fails to reopen.
  Existing corrupt logs are not automatically repaired.
- Clarify memory accounting and the boundaries of replicated recovery.

Sustained memory qualification, cross-machine failover, snapshots and native
Bolt TLS remain open. Use rebuildable data for controlled beta trials.

## 0.14.0-beta.4 — experimental candidate

### Added

- `toBooleanOrNull` for supported boolean, string and integer conversions.
- Contribution and security reporting guides and structured issue forms.
- Query-pool utilization and unreserved budget in the connected TUI.

### Security

- On Unix, reject unsafe Raft peer-token file permissions and inspect the opened
  file before reading. Group-readable secret mounts remain supported.

### Limits

- Memory and multi-machine failover qualification remain open. A 512 MiB
  pressure smoke passed on the local beta.4 candidate; it does not resolve a
  prior failure or guarantee a process-wide RSS limit. Native Bolt TLS and
  vector indexes are not yet available.


## 0.14.0-beta.3 — experimental candidate

### Added

- Python `graph.schema()` returns the authorized catalog snapshot, including
  relationship signatures and index readiness.
- A synthetic quorum test checks identified-write replay after a synchronized
  leader is stopped and another voter takes over.

### Improved

- Resolve schema relationship endpoints with a budgeted temporary lookup,
  avoiding a repeated scan of node types for each signature.
- Stop reading context evidence as soon as its response byte budget is exceeded.
- Align the cgroup pressure smoke with the server's working-set estimate and
  require a validated cgroup refusal before treating a refusal as that evidence.
- Accept representable float values near signed 64-bit bounds in `toInteger`.

### Limits

- This remains an experimental beta. There is no qualified global RSS ceiling,
  native full-text/vector index or tested multi-machine failover. A previous
  pressure-test failure remains unexplained. Decimal strings near integer
  boundaries retain the existing more restrictive conversion behavior.


## 0.14.0-beta.2 — experimental candidate

### Added

- Bounded context evidence with explicitly mapped, application-declared source
  properties and stable record citation identifiers. Sources are not externally
  authenticated and identifiers do not represent historical revisions.
- Diagnostic logging of sampled process-group memory pressure decisions,
  without changing admission or promising a hard RSS ceiling.

### Fixed

- Install the pinned Bolt driver before Python helper tests in CI.
- Harden the synthetic comparison runner with pinned images, resource limits,
  ownership-checked cleanup and recorded runtime settings.

### Limits

- Native full-text/vector indexes and sustained production memory qualification
  remain open. A previous pressure failure is still under investigation.


## 0.14.0-beta.1 — experimental candidate

This release is intended for controlled trials with rebuildable data.

### Added

- A bounded Python context API and local hybrid reranking over explicit candidate IDs.
  This is not native vector search, ANN or BM25.
- Python source extraction with source evidence, optional inferred cross-file
  candidates, and local explain/path tools. Inferred links do not prove runtime calls.
- Optional ontology descriptions, a simpler Python connection helper and an
  animated synthetic walkthrough.

### Improved

- Reduce unnecessary Cypher projection and slice allocations and yield during
  large Bolt response encoding.
- Reject ambiguous delegated visibility metadata and invalid control message
  shapes; bound replication frame growth and validate peer configuration.
- Add replication recovery tests, limit index backfill batch counts, and reject
  invalid DuckLake batch sizes before acquiring a lease.

### Known limits

- One synthetic 512 MiB pressure run failed; two passed. The failure's cause
  remains unknown. This is not a global RSS cap or a sustained 2/4/8 GiB test.
- Quorum is experimental and local fault tests do not qualify multi-machine
  failover. Native Bolt TLS, native vector/text indexes, historical graph
  versions and CDC remain open. See README current limits.


## 0.13.0-beta.3 — candidate

### Added

- `CALL db.memory()` reports the configured process memory limit and a
  best-effort on-demand resident-memory sample. Missing values are `null`.
  The sample and guard do not guarantee a hard RSS ceiling.


## 0.13.0-beta.2 — candidate

Experimental beta for controlled trials. Image publication must be verified in
the release workflow; the tag alone does not guarantee availability.

### Fixed

- Avoid deep-cloning node and relationship properties while estimating the
  memory needed to return a path. The accounting estimate is unchanged, but
  this estimation no longer makes those transient allocations.
- On opening a replicated store, compare the persisted membership with the
  latest membership entry actually applied in its retained consensus log.
  A missing, stale or inconsistent marker fails startup instead of restoring
  a conflicting quorum configuration. Valid new stores and membership entries
  not yet applied remain supported. No data is rewritten or repaired.

- The log-cap recovery diagnostic recognizes the Python client's typed
  `CommitOutcomeUnknownError` and still reconciles the request through quorum
  before any retry.

### Limits and upgrade notes

- The membership check relies on the current retained-log model: snapshots and
  log purging are unsupported. An inconsistent store requires investigation and
  recovery from verified backups, not deletion of its metadata.
- This is not a production qualification. Query accounting and admission do
  not guarantee a process RSS ceiling, and sustained 2/4/8 GiB load, native
  Bolt TLS and multi-machine failover remain unqualified. See
  [current limits](README.md#current-limits).

## 0.13.0-beta.1 — candidate

Experimental beta for controlled trials. Publication and image availability are
confirmed by the release workflow; a tag alone does not prove either.

### Added

- `brainwire auth init` creates independent random admin and health credentials
  and a graph-scoped policy in a new private directory, without printing tokens.
  Setup is offline; changing the policy requires a restart.
- The release workflow checks credential creation using the image's unprivileged
  user on both native architectures. It does not verify host secret mounts.

### Fixed

- Bolt ingress accounts for assembled buffer capacity, including overlapping
  old and replacement allocations during growth. Small recovery messages remain
  bounded; real allocator over-allocation is checked after allocation.
- Docker and memory guides distinguish the sampled admission threshold from a
  hard RSS limit and describe persistent storage and protected access.

### Limits

- This is not a production qualification: sampled admission and ingress budgets
  cannot guarantee a global RSS ceiling or prevent OOM. Sustained 2/4/8 GiB
  workloads, large initial loads and multi-machine recovery remain open. Native
  Bolt TLS is unavailable. See [current limits](README.md#current-limits).

## 0.12.0-beta.1 — candidate

Experimental beta for controlled trials. Publication and image availability must
be confirmed by the release workflow; this file alone does not announce a
published release. Review the [qualification report](PRODUCTION-v0.12.md) before
using this version with real data.

### Added

- Cooperative process-memory admission through `memory.limit` and
  `BRAINWIRE_MEMORY_LIMIT`, with sampled RSS, memory-pressure logging and
  allocator purge requests. The default threshold is derived from detected
  capacity. This is an admission guard, not a hard process RSS ceiling. See
  [memory defaults](docs/memory-defaults.md) and the
  [process-memory design](docs/design/process-memory-ceiling.md).
- Experimental standalone write-outcome receipts on new dedicated volumes with
  `server.request_ledger = true`. Authenticated explicit transactions can supply
  a request ID, and a fresh autocommit `CALL db.requestStatus($seed)` can inspect
  its outcome. Graph mutations and the receipt share one synchronous storage
  batch. See [standalone request outcomes](docs/standalone-requests.md).
- Python `GraphClient.stream_cypher(...)` reads records incrementally in a
  scoped read-only session, without building one list of all rows. Server-side
  streaming remains limited to eligible query plans.
- Python `GraphClient.request_status(seed)` for that experimental endpoint and
  exported `BrainwireError`, `MemoryPressureError` and
  `CommitOutcomeUnknownError` exceptions. The helper preserves the original
  driver exception as its cause and does not retry these failures automatically.
- Reproducible synthetic diagnostics for allocator behavior, external cgroup
  pressure and sustained container load. Prepared diagnostics are not completed
  qualification results.

### Changed

- Eligible scalar reads and large parallel label scans stream bounded result
  pages over Bolt. RUN can return fields before its first page; an execution
  error may therefore arrive during PULL after RUN succeeds. Other entity plans
  can retain all row handles before property materialization. See
  [result streaming](docs/design/bolt-result-streaming.md).
- Bolt `PULL -1` writes pages incrementally, retaining each page's memory credit
  until it is sent or discarded. Finite `DISCARD n` consumes the requested
  number of rows; full discard cancels a lazy tail. Partial consumption keeps
  the transaction open.
- Memory refusals use `Neo.TransientError.General.MemoryPressure` with a terminal
  machine-readable hint describing the reason, requested/available bytes and
  rollback. This replaces the older memory-limit, query-pool and ingress-pool
  error codes. Failed COMMIT distinguishes rollback from
  `Neo.ClientError.Transaction.CommitOutcomeUnknown`. See the
  [memory and commit error contract](docs/design/memory-error-contract.md).
- **Python error compatibility:** the two recognized server codes now become
  `BrainwireError` subclasses of `RuntimeError`, rather than escaping from the
  helper as the original Neo4j exception type. Applications catching only
  `Neo4jError` must update those handlers. Other driver exceptions keep their
  original types. Parsed memory fields remain unset when the server hint is
  missing or malformed. See [Python errors](docs/python-client.md).
- Linux cgroup admission discounts recoverable inactive file cache when
  estimating the working set, avoiding refusal caused solely by that cache.

### Fixed and verified locally

- Process admission samples RSS at startup before serving requests, avoiding an
  initial zero-usage window. If sampling is unavailable, admission remains
  best-effort and emits a warning. It is not a hard RSS limit.
- Result-page reservations survive queueing, autocommit and response ownership;
  releasing the final response releases its memory credit.
- Request-status queries account for all decoded parameters and retain their
  response reservation through delivery.
- Regression tests cover finite/full discard, ACL and snapshot behavior,
  bounded LIMIT reads, memory refusal, rollback, RESET and synthetic restart
  recovery. Native RSS tests use isolated subprocesses to avoid interference
  from allocations in concurrent tests.

### Limits and upgrade notes

- Process admission is sampled and cooperative. Native allocations, compaction,
  socket buffers and other processes can still exceed the estimated headroom.
  Sustained 2/4/8 GiB qualification, the large initial-load scenario and the
  reported short-load peak-RSS regression remain open in the qualification
  report. No performance improvement or OOM guarantee is claimed here.
- Streaming is partial. Blocking ORDER BY, DISTINCT and aggregation retain
  intermediate state and refuse oversized work; they do not spill to disk.
  A PULL already executing cannot be preempted by a later request on the same
  Bolt connection, and some planning/scans delay the initial fields.
- The standalone request ledger is disabled by default. It cannot be enabled
  for an existing ordinary graph, and its format requires the opt-in to reopen.
  Checkpoint/backup/restore, fork lineage and old-binary downgrade remain
  unqualified or refused for this experimental format. Use a new dedicated
  volume. An absent receipt is not proof of rollback or permission to retry.
- Existing Cypher compatibility, transport and distributed-operation limits
  continue to apply. See [current limits](README.md#current-limits).
- The release workflow prepares and checks amd64 and arm64 images. Availability
  and per-platform digests must be verified after a successful workflow; they
  are not implied by these notes.
