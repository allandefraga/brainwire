# Query memory reservations and cooperative deadlines

`memory.query` / `BRAINWIRE_MEMORY_QUERY` bounds conservative per-RUN accounting
and the server's shared query reservation pool. All connections and named graphs
in one server share that pool. Embedded transactions use a private pool with a
transaction high-water reservation; `QueryTransaction::begin_with_pool` opts
into a caller-supplied shared pool. Private-pool telemetry is not exposed as
server-wide usage.
These counters estimate execution allocations, not process RSS or reserved RAM.

Read-only MATCH/UNWIND pipelines process one row at a time for ordinary RETURN
and ungrouped `count` aggregates. LIMIT stops upstream scans, index iterators,
hops and UNWIND once enough output rows exist. A count still visits every matching
row. Static validation happens before traversal, including when LIMIT is zero.
Writes, grouped aggregates, CALL and plans deeper than 64 stages retain eager
execution. Their final result is held in memory before PULL, unless a sort,
grouping or `DISTINCT` went to disk: that result is read from disk during PULL.

Temporary read-pipeline charges are released on leaving a row scope. Output rows
and eager collections retain accounting for the RUN. Source text, parameters and
an existing transaction write overlay form its baseline. The shared pool holds
each transaction's high-water reservation until commit, rollback, failure or
drop. This includes explicit transactions waiting idle and results waiting for
a client to PULL/DISCARD. Repeated RUNs reuse a reservation instead of adding a
new independent quota. No transaction can reserve above its per-RUN limit, and
the sum of pool reservations cannot exceed `memory.query`.

A memory refusal carries a `[brainwire.memory reason=... requested_bytes=...
available_bytes=... rolled_back=true]` hint
([contract](design/memory-error-contract.md)). The per-RUN guard
(`statement_limit`) answers `Neo.ClientError.Statement.MemoryLimitExceeded`: the
same statement fails every time, so drivers do not repeat it. Pool contention
(`query_pool`), a process near `memory.limit` (`process_limit`) and the others
answer `Neo.TransientError.General.MemoryPressure`, which drivers retry. All discard the complete query transaction,
including writes and indexes from earlier RUNs. Conversion errors at the Bolt
boundary also release reservations and discard prior writes. Use the driver's
managed transaction retry policy where appropriate; an outcome-unknown network
failure still requires separate handling.

## Waiting for memory

In the server, work that finds no memory waits for up to
`server.admission_wait_ms` (default 900,000 ms; 0 refuses at once) instead of
failing. Embedded transactions do not wait. The client sees a slow answer, so a
client with its own timeout should set that above the wait, or lower the wait.

```mermaid
flowchart LR
  M[Message] -->|first 16 KiB always read| R[RUN]
  M -->|large batch| I[Waits for input memory] --> R
  R --> G[Waits for process memory] --> X[Runs]
  X -->|holds over 1/8 of memory.query, or spills| H{A heavy slot free?}
  H -->|yes| X
  H -->|no: gives its memory back| W[Waits for a slot, holding nothing] --> X
```

- **Order.** Running queries go before new ones, older before younger. A later
  RUN of an open transaction goes before every new query. COMMIT, ROLLBACK and
  RESET never wait behind a query.
- **Few heavy reads run at once** (two, and more on a larger server: one for each
  256 MiB of `memory.query` and every two CPUs, up to eight), so light ones keep flowing. A query is heavy
  once it holds more than 1/8 of `memory.query` or writes to disk. The server remembers its text
  and lets it wait for a slot before it starts the next time.
- **A read that must give way starts again by itself**, as long as no row of it
  went out, on the same snapshot. So does the youngest query when every query waits.
  This holds for autocommit, `execute_read`, `execute_query` and every RUN of a
  transaction opened with access mode READ.
- **So does a write that is the first statement of its transaction**: its client has no answer
  yet, so its changes are thrown away and written again on a fresh snapshot, once there is
  room for them. It needs no heavy slot. A later RUN of a transaction opened for writing, and a
  statement with `CALL`, runs once.
- **A heavy read does not hold up the others.** One that waits for 2.5 seconds with
  other queries behind it, for example because slow clients still read their
  results, gives its memory back and starts again too. After that it waits until
  three quarters of `memory.query` are free, so that it does not lose its work twice.
  A transaction that stays open after a large RUN keeps its memory until its next
  read, COMMIT or ROLLBACK; with more than a quarter of `memory.query` it keeps such
  reads waiting. Close transactions soon, and give them a timeout.
- **Leaving.** A query leaves the line at once when its client disconnects or
  sends RESET, and at the client's own transaction timeout, which answers
  `Neo.ClientError.Statement.ExecutionTimedOut` (not retryable). Time in line does not
  count as execution time (`server.query_timeout_ms`).

A query can still be refused:

- **After the wait**, or at once behind 128 waiting queries, with a retryable error and the
  reason. A message that holds input memory waits half as long.
- **When every query waits**, and the youngest runs once (see above): that one is refused with a
  retryable error, so the others go on. A light one is not chosen while another waits with more
  than eight times its memory.
- **At once**, with `reason=statement_limit`, when one value such as a `collect()`
  list does not fit `memory.query`. The code is the same, so a driver may retry
  it, but a retry does not help: give the server more memory or ask for less.

How much memory a server needs for this, measured with 1, 8 and 32 clients, is in
[Memory defaults](memory-defaults.md#how-much-memory).
([design](design/2026-12-17-queries-wait-for-memory.md))

## Observe the running server

```cypher
CALL db.memory()
YIELD poolLimitBytes, poolReservedBytes, poolPeakBytes, poolRejections,
      processLimitBytes, processRssBytes
RETURN poolLimitBytes, poolReservedBytes, poolPeakBytes, poolRejections,
       processLimitBytes, processRssBytes
```

`queryWaits`, `queryWaitMillis`, `queryLongestWaitMillis` and `queryWaitsRefused`
count the requests that waited for memory, the total and the longest wait, and
those refused in the end. `queriesWaiting` is how many wait now.
`poolRejections` counts only final refusals. The server also logs waits of a
second or more and refusals, at most every 10 seconds, with the reasons:
`brainwire memory: queries wait for memory since start: waited=… refused=…
longest_ms=… reason_query_pool=… reason_process_limit=… reason_heavy_slot=…`, and
`messages wait for memory …` with `reason=ingress`. If these lines repeat, give
the container more memory.

`processLimitBytes` is the configured `memory.limit` when the process guard is
installed. `processRssBytes` samples process resident memory when this procedure
runs; it returns `null` if sampling is unavailable. Both fields are `null` without
a process guard. On platforms other than Linux/macOS the sample is the available
allocator estimate, rather than OS-reported RSS. Neither field proves a hard RSS
ceiling; sampling and pool counters are separate observations. The procedure is
subject to normal query admission and can itself be refused under memory pressure.

These are process-wide pool counters, not per-graph figures. Each counter is
atomic, but the row is not one atomic snapshot. Peak and rejection counters last
for the pool's lifetime. The observer query has its own reservation and can be
rejected when the pool is full. An unpooled embedded invocation returns nulls.
The offline TUI explicitly reports that it cannot observe server pool usage.
Admin JSON retains `query_budget_enforced:false` for a hard memory ceiling and
separately exposes allocation-guard/pool enforcement and configured limits.

## Execution deadline

`server.query_timeout_ms` / `BRAINWIRE_SERVER_QUERY_TIMEOUT_MS` sets a cooperative
execution deadline for each RUN: default 30,000 ms, accepted range 1..3,600,000.
It applies to the server and embedded CLI. Library `ExecutionLimits::default()`
has no deadline; set its `timeout` to opt in. Each RUN starts a fresh deadline after parsing and catalog setup.

The executor checks its deadline at allocation/accounting boundaries and before
successful completion. Long low-memory fanouts therefore stop with the
Brainwire extension `Neo.ClientError.Statement.ExecutionTimedOut`, discarding
prior staged writes and freeing pool reservations. It does not time out an idle
transaction. Parsing, Bolt transport, a single storage operation, commit and
long analytics/native calls are not preempted and can exceed the deadline.
This is not hard cancellation or a total network request deadline.

## Large values

Functions, operators and aggregations that build something as large as the data (`string.join`,
`toJSON`, `replace`, the regular expression functions, `+` and `||` on texts and lists, `split`,
slices, `list.*`, `collect`, `min` and `max`) charge the value **before** they allocate it, and give
back what they charged beyond it when they return. A statement that asks for more than its limit is
refused with nothing built, so many of them at once cannot pass the memory of the container.

A group that moves to disk because its list (or DISTINCT set) is long is written and read back in
pieces of about 1 MiB, so there is never a second copy of it in memory. A single row or value is
still written whole.

## Long query texts

A text becomes a tree of up to some 200 times its length, so the parser asks for its memory too, in
the same `memory.query`, before it reads the tokens and before it builds the tree. The tree is held
until the statement ends. A text of a few hundred words asks for nothing.

| Text | Answer |
| --- | --- |
| Longer than `server.max_query_text` (16 MiB by default) | `Neo.ClientError.Statement.SyntaxError`: it never runs, so drivers do not repeat it |
| Its tree does not fit the limit of one statement | `Neo.ClientError.Statement.MemoryLimitExceeded`, not repeated either |
| It fits, but other statements hold the memory now | It waits, then `Neo.TransientError.General.MemoryPressure`, which drivers repeat |

Send values as parameters (`UNWIND $rows AS row`), not as text: a parameter takes a fraction of the
memory, and the plan is the same for every batch. A path written out with thousands of hops takes
the square of its length.

A text of more than 1 KB is weighed first, so one that can never fit is refused at once. **Whoever
waits holds nothing**: a statement waits for the room of its text, and for its turn if it is known to
be heavy, before the text is parsed. One that gives way to others lets go of its tree too, and is
parsed again when its turn comes.

```mermaid
flowchart LR
  A[Text arrives] --> B[Weigh it]
  B --> C{Room for its tree,<br/>and a heavy slot if it needs one?}
  C -- no --> W[Wait, holding nothing]
  W --> C
  C -- yes --> D[Parse and run]
  D -- memory is short and nothing was sent --> E[Give everything back]
  E --> W
  D --> F[Answer]
```

The oldest goes first. While there is no room for it, younger ones that fit pass it: for the first
seconds, and then by turns that double, so a very large text neither stops the others nor waits for
ever. This holds between heavy statements and the rest too, except that a heavy one that lacks only a
slot holds up nobody but the heavy ones behind it. Together the trees take at most half of `memory.query`, so the statements have room to go on.
The transaction timeout and a client that leaves end this wait like any other.

## Remaining boundaries

Transport allocations, allocator overhead, individual storage decoding,
RocksDB commit internals and all final-response serialization are not fully
reserved before allocation. One operation can overshoot before a check. Eager
operators remain conservative rather than refunding every temporary allocation.
Returned library values can outlive their query transaction. A container can
still terminate the process when actual memory exceeds its cgroup limit.

Next: bounded Bolt cursors, live allocation leases, streaming grouped/write
operators and cancellation inside long storage/analytics operations. The current
pool provides admission/backpressure and bounded read intermediates; it does
not establish a production hard-memory guarantee.
