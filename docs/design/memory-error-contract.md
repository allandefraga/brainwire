# Memory refusal and commit outcome contract

Status: implemented in the working tree; standalone request lookup is available
only through the experimental opt-in mode described below.

## Two memory refusals

A refusal another try may not meet (the shared query pool, the process ceiling, the
cgroup admission, the shared Bolt input pool, the spill space) uses
`Neo.TransientError.General.MemoryPressure`. A statement that needs more than
`memory.query` by itself uses `Neo.ClientError.Statement.MemoryLimitExceeded` (since
0.46): it fails the same way every time, and drivers repeated the transient code for as
long as 30 seconds before they reported it. Both carry the same hint, and `reason` tells
them apart for a client that reads only that. Guarantee: **nothing of the transaction was
applied** (an explicit transaction is rolled back with the failed statement),
so the caller may retry it, smaller when the statement itself was too large. The message ends with a machine-readable hint:

```
... [brainwire.memory reason=<reason> requested_bytes=<n> available_bytes=<m> rolled_back=true]
```

| reason | what refused | what to do |
|---|---|---|
| `statement_limit` | one statement needs more than `memory.query` | split the statement; `available_bytes` is the per-statement limit |
| `query_pool` | concurrent queries still held the shared pool after the wait | retry later or smaller |
| `process_limit` | process headroom is insufficient or its sample expired during execution | back off; investigate server memory and monitoring |
| `process_monitor` | a new RUN cannot get a recent process RSS sample | retry later; investigate process memory monitoring |
| `cgroup` | container working set at 95% | back off; the whole server is busy |
| `ingress` | a message over 16 KiB did not fit the shared Bolt input pool or the process headroom after the wait | retry later |
| `ingress`, client error | the message is larger than the whole input pool (`memory.ingress`) | send smaller messages |
| `message_limit`, client error | the message is over `server.max_decoded_message` once decoded; `available_bytes` is that limit | send smaller messages |
| `spill` | the spill space cap or the disk is full | raise `server.query_spill_mib`, free the disk, or ask for less |

A message whose size alone is the reason is refused every time. Those two rows use
`Neo.ClientError.Statement.MemoryLimitExceeded`, which drivers do not retry, and the
server answers at once instead of waiting.

The server first waits for memory, up to `server.admission_wait_ms` (default
900,000; 0 turns waiting off) and never past the client's transaction timeout, which
answers `Neo.ClientError.Statement.ExecutionTimedOut`. It
does not wait for a `statement_limit` (the request is larger than the pool) or for
`spill`. See [what waits and in which order](../query-allocation-guards.md#waiting-for-memory) and [waiting and spilling](2026-12-17-queries-wait-for-memory.md).

Bolt drivers can retry transient errors inside managed transactions; that is safe
here because of the rollback guarantee. A client that wants to size its next
batch reads `requested_bytes` and `available_bytes`.

## Blocking query operators

`ORDER BY`, `DISTINCT`, grouped aggregation and `collect()` retain intermediate
state. When it outgrows `memory.query` it goes to disk, within
`server.query_spill_mib`, and a result on disk is streamed to the client. One
value must still fit in memory: a `collect()` list that does not fails with
`MemoryLimitExceeded`, `reason=statement_limit` and a message that names the limit.
Without a spill directory (embedded use, `server.query_spill_mib = 0`) the query
fails with `reason=statement_limit` as soon as the state does not fit. In every
case the whole explicit transaction is rolled back.

Output row containers and the temporary adjacency lists and staged removals used
by `DETACH DELETE` are admitted before construction. Ordinary `DELETE` checks
only whether an edge exists instead of collecting a node's full adjacency list.
These checks reduce specific allocation spikes; they do not account for every
allocation or establish a process-wide RSS ceiling.

The synthetic Bolt regression in `crates/server/tests/blocking_memory.rs`
uses a 64 KiB query budget. It checks read-only refusals, rollback of a pending
property overwrite, ignored COMMIT after failure, recovery with RESET, shared
reservation release and a final `db check`. This verifies the query allocation
contract for those plans; it does not qualify process RSS or large production
workloads.

## Session after a refusal

An input refusal on a logged-on connection no longer closes it, nor does a
message over `server.max_decoded_message`. The reader
skips the rest of the refused message without copying it, the session fails
like any statement (its transaction is rolled back) and answers the pipelined
PULL with IGNORED. One small recovery message (<= 1 KiB, e.g. RESET) is
admitted even if the pool is still full. Unauthenticated connections still close.

## Commit outcome

A failed COMMIT now says which case it is:

- refused before the write (conflict, deadline, validation): the existing code,
  with `[brainwire.commit outcome=rolled_back]`;
- the storage write itself failed: `Neo.ClientError.Transaction.CommitOutcomeUnknown`
  with `[brainwire.commit outcome=unknown]` instead of a generic
  `Neo.DatabaseError`. Do not retry blindly; reconcile by key.

An experimental standalone lookup is available on new dedicated volumes with
`server.request_ledger = true`, authenticated identity and explicit identified
writes. See [standalone request outcomes](../standalone-requests.md) for its
fresh-autocommit-only syntax and remaining format/restore gates. The default
mode has no per-request ledger: reconcile an unknown outcome by reading the
owned application keys. `not_recorded` in the experiment is not proof of rollback
and never authorizes a blind retry. Replicated serving retains its separate
request ledger and contract.
