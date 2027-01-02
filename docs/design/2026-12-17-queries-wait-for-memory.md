# Queries wait or use the disk before they are refused

Status: in 0.41.0. 0.41.1 adds waiting messages, slots for heavy reads and reads
that start again: [current behaviour](../query-allocation-guards.md#waiting-for-memory).

A normal query should not fail because other queries hold the memory at that
moment, or because its result is larger than `memory.query`. Today it does, at
once. This change adds a short wait, an external sort and a clear error for the
one thing that cannot go to disk: a single value that does not fit.

## What exists

| Part | Today |
|---|---|
| Queue | None. `Reservation::grow_to` (shared pool) and `PressureGuard::refusal` (RUN gate) refuse at once |
| Group-by, `DISTINCT` | Spill to 32 hash partitions, merged one at a time |
| `ORDER BY ... LIMIT n` | Keeps at most 2n rows |
| `ORDER BY` without `LIMIT` | Every row in memory, then every row again as output |
| `collect()` | Partial lists spill with their group; the final list is in memory |
| Spill files | Deleted on drop; the directory is wiped at start; one cap for the process (`server.query_spill_mib`) |

## Order of actions

```mermaid
flowchart TD
  A[Query needs memory] --> B{Fits the pool<br/>and the process?}
  B -->|yes| R[Go on]
  B -->|no| C{Operator can spill<br/>and holds 1 MiB or more?}
  C -->|yes| D[Spill, give its memory back<br/>to the query] --> R
  C -->|no| E{Place in line?}
  E -->|yes| F[Wait for a release] -->|served| R
  F -->|time is up, or victim| G[One last try] -->|fits| R
  G -->|no| X[Transient error, as today]
  E -->|line full| X
```

A spill comes before a wait: it needs nobody else.

## 1. The line

One line per server, in `QueryMemoryPool`. Both the pool and the RUN gate use
it, so there is one order and one set of counters.

- **Order.** A running query that needs more goes before a new one, because its
  end is what frees memory. Inside each group the older transaction goes first.
  A new RUN joins the end even when its few bytes would fit, so it cannot pass.
- **Bound.** `server.admission_wait_ms`, default 5,000; 0 refuses at once as
  before. It is the total per RUN for pool waits, and separately for the gate.
  The wait always ends at the caller's deadline and counts against it.
- **Length.** 128 waiting queries, however many workers each has. Each one holds a thread and a connection; past that a
  query is refused at once.
- **Never waits:** a request larger than the pool, an optional cache, a Bolt
  message being read (it happens before there is a query to queue).
- **Client gone.** While a RUN or PULL works, the connection task also reads the
  socket, at most 64 KiB ahead. End of stream ends a wait. It does not stop a
  query that is executing.

### Why it cannot deadlock

Every query holds memory until its transaction ends. If all of them wait for
more, nobody frees any. So the pool also counts `parked` bytes: what is held by
waiters, by a coordinator blocked on its workers, and by workers that finished
and wait for the others.

- `reserved > parked`: somebody still works and will release. Waiting is useful.
- `reserved <= parked` for 20 ms: nobody will. The **youngest** waiting query
  tries once more, and if it still does not fit it gets the transient error and
  releases all it holds.

One that runs once is passed over while it holds less than 1/8 of what the largest
waiting query holds: refusing it would free next to nothing.

The oldest query is not chosen while a younger one of its size waits, so it goes
on. A single waiter is never stuck behind itself: alone in the pool its request
fits, or it was larger than the pool and never joined.

When process memory (RSS), not the pool, is short, the block cache may shrink by
itself within about a second. The youngest is then chosen only after half of its
wait, and only if another running query also waits.

A holder that neither works nor waits cannot be detected as blocked: a
transaction idle between two RUNs, or a scan worker whose page the client has not
read yet. The wait limit covers them.

### Limits of this version

- Only the end of the connection ends a wait early; a Bolt RESET does not.
- In a virtual graph that holds for the RUN gate. Its wait for the shared pool
  ends by time only.

### Metrics

`db.memory()` gains `queryWaits` (joined the line), `queryWaitMillis` (total time
in line) and `queryWaitsRefused` (left with an error). `poolRejections` now
counts only requests that ended in an error, not the first try of one that was
then served.

## 2. ORDER BY without LIMIT

`Sorter` replaces the in-memory row list and the `Finisher` of spilled
group-bys. It keeps `(order values, position, row)`. Positions are unique (worker
number, then row number), so the order is total and equals the stable in-memory
sort. When memory is short it sorts what it holds and writes one run. At the end
it merges the runs, at most 32 at a time, with more passes if there are more.

The merged rows are read one by one:

- **To the client**, if the sort is the last blocking step of a read without
  `UNION`: RUN answers with the columns after the sort, and PULL reads the merge.
  Entities are materialized row by row. An error after that point arrives at
  PULL, as for any streamed result.
- **To the next step** of the query otherwise.

The same path serves a large `LIMIT`, `DISTINCT` and group-by results that do not
fit. If nothing spilled, results take today's path and nothing changes.

## 3. collect()

Partial lists already spill while grouping. Two gaps close: they also spill when
the shared pool, not the query limit, is short; and groups give their memory back
one by one as they become rows.

The final list of one group is one value in one row. It cannot be on disk, so it
must fit `memory.query` together with its working copies. If not, the error says
so, with the limit, instead of `query allocation guard exceeded`.

## 4. Invariants

- **Same answers.** The comparison is the in-memory one, plus the position.
- **Access.** Files hold node and relationship handles and the values the query
  already read under its policy. Properties of returned entities are read after
  the merge, under the same transaction and policy. Files are in the data
  directory, in plain form, as for group-by today.
- **Cleanup.** A run is a Rust value that deletes its file when dropped: end,
  error, deadline, cancelled stream. A crash leaves files; the next start wipes
  the directory.
- **Cap.** Sort runs use the same writer as group-by, so the same counter. A
  merge pass needs the space of its 32 inputs a second time while it runs.

## 5. Since 0.41.1

- **Heavy slots.** Two autocommit reads that hold more than 1/8 of the pool run at
  once. The others wait for a slot and hold nothing, so they cannot starve the two.
- **Starting again.** An autocommit read that sent no row may give all its memory
  back and run again. It does so when it needs a slot and none is free, when every
  query waits and it is the youngest of those that can, or when it waited 2.5
  seconds with another query behind it. That last rule is for slow clients: they
  still make progress, so "everybody waits" never becomes true, and a read that
  holds nearly the whole pool would stop every new query until the time is up.
- **Giving back.** A query that spills while others wait returns the memory to the
  pool. Without waiters it keeps it, which saves the next growth.
- **Huge pages** are off for the process up to 4 GiB of `memory.limit`. The kernel
  charges a partly freed huge page in full until it reclaims, so the container
  looked full while nobody held the memory.

## What is still refused

`M` is `Neo.TransientError.General.MemoryPressure`; since 0.46 `statement_limit` answers
`Neo.ClientError.Statement.MemoryLimitExceeded` instead.

| Reason | Query shape | Code |
|---|---|---|
| Request larger than `memory.query` | One `collect()` or percentile list, one `UNWIND` list, one property value or parameter map that does not fit | M, `statement_limit` |
| Same, no disk path yet | `UNION` (also `UNION ALL`) with a result that does not fit; a plain read that returns many nodes or relationships from a small label; `count(DISTINCT x)` for one group with too many values; a write after a large `MATCH`; `graph.*` procedures and full-text results | M, `statement_limit` |
| Same, at COMMIT or between RUNs | One transaction with more changes than a third of `memory.query` | M, `statement_limit` |
| Spilling is off | Any of the above and sort, group-by and `DISTINCT`, with `server.query_spill_mib = 0` | M, `statement_limit` |
| Pool still full after the wait | Any query beside long or idle transactions that hold the pool; the youngest of queries that all wait; more than 128 waiters | M, `query_pool` |
| Process memory still short after the wait | Any query while RSS is near `memory.limit` | M, `process_limit` |
| No RSS sample | Any new RUN while the monitor fails | M, `process_monitor` |
| Container at 95% after the wait | Any new RUN | M, `cgroup` |
| Input pool full, or the process near `memory.limit`, after the wait | A message over 16 KiB (parameters) beside others, or one larger than the pool | M, `ingress` |
| Spill cap or spill disk full | A sort, group-by or `DISTINCT` that needs more than `server.query_spill_mib`, alone or with others | M, `spill` |
| Volume nearly full | COMMIT with changes | `General.DiskSpaceExhausted` |
| Virtual graph memory or spill | A source query larger than DuckDB's limits, a scan over the row or byte cap | virtual graph codes |
| Time | Any query past its deadline | `ExecutionTimedOut` |
| Connections, message size | More connections, or one message larger, than configured | see [connection limits](../connection-limits.md) |

The second row is the next work, in that order.
