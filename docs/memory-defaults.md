# Memory defaults in containers

Start with the detected budgets, then measure query reservations, process RSS,
and container memory under your own workload. Those are separate measurements.
The operating system enforces the container memory limit.

`brainwire config show` and every command that loads server configuration use
host/container-aware defaults for unset memory fields. On Linux, Brainwire reads
`/proc/self/cgroup` and `/proc/self/mountinfo`, checks the process's cgroup and
visible ancestors (`memory.max` in v2, `memory.limit_in_bytes` in v1), and uses
the smallest finite limit or physical host memory, whichever is smaller.
Unlimited, missing or malformed limit files do not supply a usable bound; host
physical memory is the fallback. Ancestors hidden by a cgroup namespace cannot
be inspected. On macOS, physical host memory comes from `hw.memsize`.

| Effective memory | Cache | Memtables (inside cache) | Query reservations | Bolt ingress | Accounted total |
| --- | --- | --- | --- | --- | --- |
| 1 GiB | 256 MiB | 64 MiB | 256 MiB | 128 MiB | 640 MiB |
| 2 GiB | 512 MiB | 128 MiB | 512 MiB | 256 MiB | 1.25 GiB |
| 4 GiB | 1 GiB | 256 MiB | 1 GiB | 512 MiB | 2.5 GiB |
| 16 GiB container | 4 GiB | 256 MiB | 4 GiB | 512 MiB | 8.5 GiB |
| 16 GiB host, no container limit | 2 GiB | 256 MiB | 2 GiB | 512 MiB | 4.5 GiB |

Cache uses one quarter of detected memory, query reservations one quarter of a
container limit (one eighth of a host's physical memory), and memtables one
sixteenth, at most 256 MiB. A container limit is memory given to
Brainwire, so the cache follows it. Without one, detection finds the physical
memory of a host other processes share, and the cache stops at 2 GiB: a store
larger than memory is read through the operating system's page cache, which
holds the compressed table files, and the process stays small
(see [sizing a large store](stored-read-performance.md#sizing-a-large-store-light-process-large-disk)). Hosts without detection use the same
2 GiB / 256 MiB. Explicit values are never capped. **Memtables are charged inside the cache**: do not add
them again when summing the budgets. Bolt ingress defaults to one eighth,
capped at 512 MiB. For the 1/2/4 GiB examples, cache + query + ingress budgets
total five eighths of the container limit; the ingress cap lowers that fraction on larger
hosts. The remaining capacity is not measured free memory or proven workload
headroom. TOML overrides defaults per field; environment overrides TOML per
field. `config show` identifies the detected source, file or environment variable.
`config init` leaves memory examples commented so they do not disable detection.

Automatic cache sizing rejects a detected limit below 256 MiB rather than
silently allocating a minimum cache above the derived budget. Explicit memory
fields retain their exact configured values, including existing files with
10 GiB cache values; they are never rescaled or rejected solely for exceeding
the detected limit. Operators must review those choices when moving into a
small container. Partial overrides leave other fields at detected defaults;
for example, reducing cache may also require explicitly reducing memtables to
satisfy the existing memtables-inside-cache validation. Existing validation
for a minimum 64 MiB cache and positive query budgets still applies.
If neither host memory nor cgroup bounds can be detected, legacy fixed defaults
remain; inspect `config show` and configure explicit budgets on unsupported hosts.

**Any memory budget may be a percentage** instead of a size: `cache = "40%"` in the
file, or `BRAINWIRE_MEMORY_CACHE=40%`. It is taken from `memory.total` when that is
set, else from the detected memory, and rounded down to a whole MiB, so the same
setting fits a container of any size. `memory.total` itself is a percentage of the
detected memory. The server refuses to start when a value is not above 0% and up to
100%, when a percentage has no detected memory to be taken of, and when, with any
percentage set, cache + query + ingress + virtual come to more than `memory.limit` or
the detected memory (with `memory.total`: more than it). `config show` prints the
resulting sizes.

```sh
docker run --memory 3g --env BRAINWIRE_MEMORY_CACHE=40% \
  --env BRAINWIRE_MEMORY_QUERY=25% ...   # 1228 MiB and 768 MiB
```

**Why queries got more and the cache did not.** Measured on v0.45.0 with explicit
budgets, no swap, every answer checked. With 1M nodes and up to 32 clients, a quarter
for queries (beside a larger cache) cut refused queries from 65 to 22 at 512 MiB and
from 23 to 0 at 1 GiB. All of them were one query, a `collect()` of 1M values: at
1 GiB it needs the larger share to be answered beside writes, and at 512 MiB it is
still refused after an update. With 6M nodes and more than 2 GiB of tables in a 2 GiB
container, killed four times during writes, three splits kept every acknowledged write
and had no OOM kill; a 40% cache only used more memory (anonymous peak 1,507 MiB,
against 1,407 with 25% for cache and queries and 1,130 with 1/8 for queries; in the
40% run no kill landed inside a flush). Heavy
stored and virtual reads together peaked near 1,440 MiB of 2 GiB, also without an OOM
kill. One run each: they show that the split holds, not how much faster it is.

`memory.total` (`BRAINWIRE_MEMORY_TOTAL`) is the one-knob alternative to
detection: every budget left unset becomes a share of it (cache 1/4,
memtables 1/16 up to 256 MiB, query 1/8, ingress 1/8 at most 512 MiB, virtual 1/4, limit
9/10), and explicit budgets must fit in it. See
[durability](durability.md#one-ceiling-memorytotal).

In builds with virtual graphs (`virtual-duckdb`), `memory.virtual`
(`BRAINWIRE_MEMORY_VIRTUAL`) is the shared total of every DuckDB instance a
virtual graph or cache build opens. It is opt-in: the default `0` is no
shared total. When set, each instance reserves its
`server.virtual_duckdb_memory_mib` from it, or what is left (at least 64 MiB),
and gives it back when it closes; an instance that cannot get 64 MiB fails
with `virtual graph memory exhausted`. Values other than `0` must be at least
64 MiB.
DuckDB enforces each instance's limit on its buffer manager; allocations
outside it are not counted.

`memory.limit` (default 90% of the detected capacity) is a **sampled admission
threshold**, not a hard process RSS ceiling. On Linux and macOS, the server
samples RSS at startup and every 100 ms. Crossing 80% of this threshold warns
and requests an allocator purge; at 95%, new RUNs and query-pool growth wait up
to `server.admission_wait_ms` (default 900,000) and are then refused. A request may be refused earlier when its shared reservations cannot
fit the sampled headroom. RUN admission also samples RSS on demand and uses
the higher of that sample and the latest periodic sample. On supported RSS
platforms, a failed reading does not refresh the sample: when no successful
reading is available from the past second, new RUNs fail with
`reason=process_monitor` and reservation headroom closes. A fresh reading
reopens admission when the previously observed pressure has cleared. An
already running query can instead receive `reason=process_limit` when its
headroom is unavailable. This does not check every allocation or eliminate
sampling races. On platforms without a supported RSS reader, the server logs
a warning and RSS admission remains best effort.
When RSS falls after a spike, periodic sampling can restore headroom even if
new RUNs arrive during sampling. A higher concurrent RUN observation is retained
for that sampling window.
For cgroup admission, the server reads the clean file cache (active and
inactive, less dirty and writeback pages) on both sides of the usage reading
and discounts the smaller value. If either cache
reading is missing or inconsistent, it discounts no cache. These readings are
not atomic. New RUNs are checked on admission; growth of an active query's
accounted reservation also uses a sampled margin from the visible cgroups.
The sampler attempts a reading every 100 ms and limits growth by the smallest available
margin across visible ancestors. A stale or unreadable known limit closes
query growth until a fresh sample is available. Existing reservations can still
be reused, and Bolt ingress and other allocations do not share this cgroup
margin. For accounted query growth, `reason=process_limit` can reflect this cgroup
margin as well as sampled RSS; the reason alone does not identify which
measurement caused the refusal.
On a cgroup v2 ancestor with an active or previously observed memory controller,
query-growth sampling treats a missing, unreadable or malformed `memory.high`
or `memory.max` as unavailable headroom. Explicit `max` values are unlimited;
an ancestor without a visible controller is skipped. This is stricter than the
RUN admission fallback below: a RUN may be accepted and then refuse its first
additional accounted reservation until the files are readable.
See [the design](design/process-memory-ceiling.md).

The component budgets are accounting budgets. Memtables are a target, not a
wall: writers are not stalled when flushes lag, and each column family may then
hold four memtables of 1/4 of `memory.memtables` (at most 64 MiB each). Sampling,
admission and allocator decay do **not guarantee a global RSS limit or prevent every OOM**.
RocksDB native allocations, message decoding and encoding, operating system page
cache, connections and other application allocations consume additional memory.
A container's memory limit remains the operating system's enforcement mechanism.
Cgroup discovery tests alone do not certify a workload under a 4 GiB limit;
validate representative workloads and concurrent clients separately.

## How much memory

Measured with 0.41.1, the automatic split, 4 CPUs, 1 million nodes and 2 million
relationships. Every client sends the same 11 queries once, all clients at the same
time: seven light ones (point reads, hops, counts, a small grouping) and four heavy
ones (a sort of all nodes, a grouping with almost a million groups, 50 `collect()`
lists, and one list of every id). Clients use `execute_read` and READ transactions
(45% each) and autocommit (10%), with driver retries off.

| Container | Clients | Answered | Light reply: median, worst | Heavy in line: median, worst | Written to disk |
| --- | --- | --- | --- | --- | --- |
| 512 MiB | 1 | 10 of 11 | 0.1 s, 0.1 s | 0 s, 0 s | 0.4 GiB |
| 512 MiB | 8 | 80 of 88 | 0.4 s, 1.1 s | 5 s, 21 s | 3.8 GiB |
| 512 MiB | 32 | 320 of 352 | 0.5 s, 6.0 s | 45 s, 83 s | 15 GiB |
| 512 MiB | 64 | 640 of 704 | 0.4 s, 5.7 s | 110 s, 131 s | 31 GiB |
| 1 GiB | 1 | 11 of 11 | 0.1 s, 0.1 s | 0 s, 0 s | 0.3 GiB |
| 1 GiB | 8 | 88 of 88 | 0.4 s, 1.3 s | 3 s, 10 s | 3.0 GiB |
| 1 GiB | 32 | 352 of 352 | 0.5 s, 2.5 s | 43 s, 60 s | 12 GiB |
| 1 GiB | 64 | 704 of 704 | 0.5 s, 5.7 s | 101 s, 140 s | 24 GiB |
| 2 GiB | 1 | 11 of 11 | 0.2 s, 0.2 s | 0 s, 0 s | 0.4 GiB |
| 2 GiB | 8 | 88 of 88 | 0.5 s, 1.0 s | 4 s, 15 s | 2.9 GiB |
| 2 GiB | 32 | 352 of 352 | 0.4 s, 2.8 s | 36 s, 50 s | 11 GiB |
| 2 GiB | 64 | 704 of 704 | 0.4 s, 4.9 s | 85 s, 101 s | 22 GiB |

No answer was wrong, and no container was killed for memory. The light reply median
is that of the slowest light query. Light queries do not wait in the heavy line.
At 512 MiB the only refusal is the list of every id, every time, with
`reason=statement_limit`: one list must fit `memory.query`. At 1 GiB it fits, but
not with 10% more nodes.

These containers give heavy queries two slots; from v0.46.0 a larger one gives more, one for
each 256 MiB of `memory.query` and every two CPUs, up to eight.
Heavy queries wait for a slot, so with many clients they wait long:
the slowest waited 140 s, well inside the default `server.admission_wait_ms` of
15 minutes. A client that gives up first, through its own transaction timeout or by
closing the connection, leaves the line at once; a timeout ends with
`Neo.ClientError.Statement.ExecutionTimedOut`, never a memory error. With 32 clients
at 512 MiB and a transaction timeout of 28.5 s, 66 of the 128 heavy queries ended
that way and light queries still answered within 2.1 s. Large sorts and groupings
spill to the data directory: keep a few times the table's "Written" free there.

- **512 MiB** is the smallest size that we tested; the server warns at startup below
  it. Light queries stay fast; heavy ones queue.
- **1 GiB** is a better start if one list can hold every id of a label.
- More heavy clients make the line longer, not the memory larger. Give clients a
  timeout that fits the line, or more memory.

## What each size gives

The defaults of a container, in MiB. **Beside the budgets** is what is left below the point where the
server refuses new work (95% of `memory.limit`): connections, graphs, sockets and the allocator live
there.

| Container | Cache | Queries | Messages | One bulk load | Refuses new work from | Beside the budgets | Empty graphs that fit there | Heavy queries at once |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 512 MiB | 128 | 128 | 64 | 154 | 438 | 118 | 50 | 2 |
| 1 GiB | 256 | 256 | 128 | 307 | 876 | 236 | 130 | 2 |
| 2 GiB | 512 | 512 | 256 | 614 | 1,751 | 471 | 280 | 2 |
| 4 GiB | 1,024 | 1,024 | 512 | 1,024 | 3,502 | 942 | 580 | 4 |
| 8 GiB | 2,048 | 2,048 | 512 | 1,024 | 7,004 | 2,396 | 1,500 | 8 |
| 16 GiB | 4,096 | 4,096 | 512 | 1,024 | 14,008 | 5,304 | 3,400 | 8 |

Heavy queries also need two CPUs each. What a size does with a million nodes is under
[How much memory](#how-much-memory). A bulk load is not in the first three budgets: the server counts
it in its accounted total, and the load writes its rows to disk early when memory gets short.

### Idle connections and many graphs

| What | Costs | Example |
| --- | --- | --- |
| An idle connection | about 0.26 MB and one thread | 1,000 idle connections: 261 MB. Raise `server.max_connections` (256) only with that room, and close pools that clients do not use |
| An empty graph | about 1.5 MB and one thread | 200 take 0.3 GB and 1,000 take 1.5 GB. A container of 2 GiB started again with 1,000 of them in 24 s and answered, but had no room left for work: give it 8 GiB, or 4 GiB with a smaller cache |
| A graph with data | the same; its rows share the one cache and the one set of memtables | |

The budgets above do not shrink for connections or graphs. For thousands of either, take the room they
need out of the total first (`memory.total`, or a smaller `memory.cache`).

## Check the container before increasing load

The Compose demo sets a 2 GiB Docker limit, a 256 MiB cache, 32 MiB memtables
inside that cache, and a 256 MiB query pool. Ingress and `memory.limit` still
use detected defaults. Inspect the effective configuration in the running
container rather than assuming a host configuration file was loaded:

```sh
docker compose -p brainwire-demo -f deploy/compose.demo.yaml \
  exec brainwire brainwire config show
docker compose -p brainwire-demo -f deploy/compose.demo.yaml logs --tail 100 brainwire
docker stats --no-stream
```

`docker stats` reports container accounting; it is not the same number as
process RSS or live query reservations. Compare it with Brainwire's memory
logs and the detected capacity in `config show`. Explicit environment values
win over automatic sizing: lowering only Docker's limit does not shrink a
previously configured cache. Recreate the container after changing its limits
or environment, then check the configuration again.

For example, to make the process-admission setting explicit in a separate
`docker run` deployment, pass `--memory 2g` and
`--env BRAINWIRE_MEMORY_LIMIT=1536MiB`, alongside your cache, query and ingress
budgets. This lowers the sampled admission threshold; it does not qualify the
workload or reserve that amount of RAM. No single setting fixes every large
batch. Start with bounded batches and a few clients, then measure peak and
idle memory while increasing the representative load.

A `Neo.TransientError.General.MemoryPressure` refusal means reduce concurrent
work; `Neo.ClientError.Statement.MemoryLimitExceeded` means one statement needs
more than `memory.query`: send it smaller or raise the setting. A missing write acknowledgement is different: reconcile
its outcome before retrying. Container restart after a kernel OOM is recovery,
not evidence that the load is safe. Sustained 2/4/8 GiB production-load
qualification remains open for this beta.

For design context and the limits of comparisons with other graph databases,
see [memory reference notes](design/memory-reference-notes.md). For a store
much larger than the cache (for example 8 GiB of cache in front of hundreds of
GiB), see [reads on a stored graph larger than the cache](stored-read-performance.md).

## The block cache keeps what is hot

Reads fill the shared block cache, so a read that happens once can push out blocks
queries need again. Brainwire keeps the cache for queries:

- A long scan (over 4,096 keys), the orphan scan and sorted ACL readers read past it.
- **A write statement over many rows does too.** A clause that writes at least
  1,000 rows (for example `UNWIND $rows AS r MERGE (n:Item {entity_id: r.id}) ...`
  with a batch of thousands) reads each merged node and primary key once, so
  those reads use blocks already cached but do not insert new ones. Smaller
  writes and every query read still fill the cache. Answers do not change: the
  transaction's own writes and its snapshot decide them, not the cache.

```mermaid
flowchart LR
    Q[query read] -->|fills| C[(block cache)]
    S[write, under 1,000 rows] -->|fills| C
    B[write, 1,000 rows or more] -.->|hits only, no insert| C
    B --> D[(disk)]
```

### What a long scan reads ahead

A long scan reads 2 MiB ahead, so that a disk serves it in large pieces. That buffer is beside the
cache, one for each scan that runs. All of them together may take an eighth of `memory.cache`: 16 MiB
in a container of 512 MiB (8 scans), 256 MiB in one of 8 GiB (128 scans). A scan that finds no room
reads as little ahead as RocksDB does by itself (up to 256 KiB): it sees the same rows, waits for
nobody and holds almost nothing.

### Hot nodes and relationship lists

A quarter of `memory.cache` holds what queries read most, ready to use: node rows, the
relationship list of a node, and the access lists of 1,024 neighbouring nodes at a time. A
hop then costs a lookup in memory instead of a search inside RocksDB blocks.

```mermaid
flowchart LR
    H[a hop of a query] --> M{"kept in memory?"}
    M -->|yes| J["judge this reader's access"]
    M -->|no| R[(RocksDB)] -->|keep the bytes| J
    J --> A[answer]
    W[a commit] -->|before anyone can see it,<br/>drops what it changed| M
```

- It keeps stored bytes, never a decision: what a reader may see is judged on every read.
- A query sees exactly its own snapshot. One that began before a commit neither uses nor
  keeps what that commit changed.
- A row or a list longer than 1/2,048 of `memory.cache` (512 KiB for 1 GiB) is not kept.
- Under memory pressure all of it is given back at once, before the block cache shrinks.

`CALL db.memory()` shows whether the cache works: `blockCacheDataHits` and
`blockCacheDataMisses` (data blocks of every graph since the server started; index and
filter blocks are not counted), `blockCacheUsageBytes` (the shared cache now,
memtables and hot nodes included) and `blockCacheCapacityBytes` (the size in force). A load
that leaves the hit rate of your queries unchanged is not evicting them. The
counters are RocksDB statistics at the `ExceptDetailedTimers` level: atomic
increments, no timers on the read path.

## Shared Bolt input admission

`memory.ingress` limits the combined assembled-message buffer capacity and
PackStream decoded-storage charges across all connections to this server,
including clients that have not authenticated. It is separate from
`memory.query` and the RocksDB budgets. Unset, it uses one eighth of the detected
memory limit, capped at 512 MiB; without detection it defaults to 256 MiB.
When process memory admission is enabled, positive ingress reservations also
respect the sampled process headroom. If RSS monitoring is stale, growth can
be refused until observations recover. Ingress and query keep their own limits
but share an atomic admission ledger against sampled headroom. Concurrent input
and query reservations cannot each spend the same allowance. Results keep their
credit while retained; release and bounded RESET recovery remain possible when
headroom is zero. Setting `memory.limit = 0` disables this process-headroom
coordination, while component budgets still apply. This does not establish a
global RSS ceiling.
Set `[memory] ingress = "128MiB"` in TOML or
`BRAINWIRE_MEMORY_INGRESS=128MiB` in the environment. `config show` reports its
value and source. Explicit values must be positive and fit the platform address
size. Message size and decoded-storage caps still apply independently.

Admission occurs before growing the assembled-message buffer or allocating
charged PackStream storage. Fragmented input reserves the planned buffer
capacity, including geometric growth slack. During a reallocation it reserves
both the old and replacement capacity, then releases the old charge after
growth succeeds. This can refuse a batch whose logical payload would fit but
whose temporary allocation overlap would not.

The first 16 KiB of each message are outside this accounting, so RUN, COMMIT,
ROLLBACK and RESET are read under any memory pressure, also before
authentication. A connection reads one message at a time, so with the default
`server.max_connections` of 256 this is at most 4 MiB, and the pool is smaller by that amount
(never by more than half): both together stay inside `memory.ingress`. The bytes read from a socket
and not yet decoded are also outside it, up to 128 KiB for each logged-on connection that sends at
that moment (32 MiB if all 256 do). Beyond that a message waits for
memory, in order, for up to `server.admission_wait_ms`. A request that cannot fit returns
`Neo.TransientError.General.MemoryPressure` with `reason=ingress` and a size
hint before it reaches the engine. A logged-on session stays open: the rest of
the message is skipped, its transaction is rolled back and RESET recovers it;
an unauthenticated connection closes. Reduce batch sizes and use bounded
backoff after a confirmed rejection. This error is different from an unknown
commit outcome; never retry a write blindly after a lost acknowledgement.
Existing sessions can still use bounded recovery messages such as RESET when
headroom falls to zero; new authentication may fail while memory is pressured.

Partial-message accounting is released on disconnect, timeout or rejection.
Rejected input is discarded before waiting for the small failure response.
A valid request keeps its admission through synchronous engine handling, even
if the socket task is cancelled while that worker remains running.

This is a shared accounting ceiling, not a process RSS limit. Socket/read and
framing buffers, allocator size-class rounding and overhead, engine parameter
copies, output encoding, catalog and native RocksDB allocations remain outside
this budget. An input may need both its encoded size and decoded allocation
estimate simultaneously, so a payload smaller than `memory.ingress` may still
be rejected. Validate representative batches and concurrent workloads under
real container limits before production deployment.

## Configured budget diagnostic

`brainwire config show` prints a memory budget summary after the per-field values
and sources. Its fields include `configured_budget_bytes`,
`detected_capacity_bytes`, `capacity_kind`, `capacity_source` and `comparison`.
The sum is cache + query + ingress (+ `memory.virtual` in builds with virtual
graphs); memtables are included inside cache and are not added again. Capacity and its typed host/cgroup source come from the same
discovery used for defaults, even if every memory field is overridden.

The comparison is `within_detected_capacity`, `exceeds_detected_capacity`,
`unknown` when capacity was not discovered, or `sum_overflow` when adding the
configured budgets exceeds the u64 byte representation. Unknown capacity and
arithmetic overflow are not rendered as a safe zero-byte budget. Physical host
capacity is not a per-process limit; a cgroup limit can also cover other
processes. Hidden ancestors and changes after configuration load remain outside
this snapshot.

`serve` warns if the configured sum exceeds detected capacity or the sum
overflows, including when capacity is unknown. Explicit overrides remain unchanged. The
warning does not reject startup or block offline `db check`, checkpoint or
restore workflows. Unknown capacity alone does not produce a warning.
`within_detected_capacity` compares only three configured budgets; it does not
include every allocation, prove an RSS ceiling or establish workload headroom.

When detected host and cgroup capacities are identical, the current minimum
selection may report the host source. This diagnostic is advisory; do not use
its displayed source as an enforcement decision without separately retaining
and checking the cgroup limit.

## Admission under Linux cgroup pressure

The [pressure smoke receipts](benchmarks/README.md#recent-pressure-admission-smoke)
record refusals, rollbacks and recovery after brief synthetic pressure. The
[pressure investigation](benchmarks/2026-11-05-pressure-investigation.md)
preserves an unexplained failed run. Separately, a
[one-hour mixed workload and restart diagnostic](benchmarks/2026-11-14-mixed-recovery-022b3.json)
checked a 500,000-node, 500,000-relationship graph in a 2 GiB container.
It used the published v0.22.0-beta.3 image, stayed below the memory limit
and stopped writes before SIGKILL. These are workload-specific results.
They do not qualify sustained 2/4/8 GiB production use.

Decision logs include the selected cgroup's raw usage, clean file cache,
effective working-set estimate and limit when the cgroup check refuses a RUN. If any examined cgroup has raw usage
at least 95% but subtracting clean file cache permits admission, a separate
`cgroup_allowed_after_file_cache` diagnostic records the first such cgroup's
inputs, independently of which cgroup has the largest effective usage ratio.
No admission diagnostic is emitted if another cgroup rejects the RUN or required
inputs are unavailable. Each stream
logs at counts 1, 2, 4, 8 and so on. Only numerical memory fields are logged;
query text and credentials are not included. This reuses the admission reads
without additional filesystem I/O. Values come from sequential reads at that
check, not one atomic kernel snapshot. They explain the cgroup check, not whether
later authorization, query or storage work succeeds. Missing/unreadable required limit or usage
inputs remain unavailable and do not manufacture an admission sample. Missing
file-cache data retains the existing conservative fallback of zero reclaimable bytes. These
logs do not diagnose older receipts retroactively or establish a global RSS cap.

For a short controlled investigation, set `BRAINWIRE_TRACE_CGROUP_ADMISSION=1`
before starting the server. It logs at most 64 pressure-guard decisions using
the readings already taken, without query text, identities or filesystem paths.
An allowed pressure-guard decision does not mean the query or its authorization
succeeded. This opt-in writes synchronously to stderr, which can perturb timing
and memory; leave it off for normal operation. It is not a continuous trace or
an atomic measurement.

New Bolt RUNs are checked before copying query parameters and again before
execution. If the working set (controller usage minus the clean file cache
in `memory.stat`, which may be reclaimable) reaches 95% of any
finite visible cgroup ancestor admission limit, the RUN fails with
`Neo.TransientError.General.MemoryPressure`; uncommitted writes in its
transaction are rolled back. Reduce concurrent work and reconcile application
state before retrying. Existing PULL/DISCARD results, COMMIT, ROLLBACK, RESET
and connection cleanup remain available under pressure.
Their own execution and reservation limits still apply, including the staged
commit guard described below.

For RUN admission on cgroup v2, the admission limit is the lower finite value of `memory.high`
and `memory.max` at each visible ancestor. If `memory.high` is missing,
unreadable, malformed or `max`, the check falls back to `memory.max`. Both
values are reread on each check. The diagnostic identifies whether `High` or
`Max` supplied the selected limit. This does not prevent kernel throttling:
the kernel uses its own accounting, samples are not atomic, and in-flight work
continues. Startup budget sizing still uses capacity, not `memory.high`.

The process shares one discovered controller ancestry. Limits and current usage
are reread on each check, but a later cgroup migration needs restart to
rediscover paths. Linux v1/v2 are supported; on other platforms or when visible controller data
is missing or malformed, pressure monitoring is unavailable and the existing
reservation controls remain active. Only visible controllers are sampled;
hidden ancestors cannot be evaluated. Unavailable data never means zero
usage or a proven safe amount of free memory. Controller usage includes memory
other than process RSS and may include neighboring processes.

This is cooperative query admission. In-flight work, native allocation,
compaction and timing races still make a global RSS/OOM guarantee unproven.
See [the admission design](design/cgroup-run-admission.md).

Startup prints a sampled admission status and the shared `denied_runs` and
`unavailable_samples` counters. Later diagnostic messages are emitted only at
power-of-two counter values to avoid one log per rejected request. A startup
probe counts as one sample; reading the counter snapshot does not sample again.
These counters are not an HTTP or Prometheus endpoint. Raw controller usage
includes reclaimable file cache: conservative admission can keep rejecting RUNs
until usage falls, even when some pages could be reclaimed. Missing cgroup data can skip the RUN pressure check. The shared budgets,
RSS admission, and the stricter query-growth checks described above still apply.

## Cypher temporary values

The query budget covers tracked temporary values and retained results. For
example, string expansion, list comprehensions and `DISTINCT` can require
additional reservations even when a query returns few rows. Relationship writes
also account for the temporary allocation before decoding an existing
relationship payload. See [supported Cypher](local-cypher.md) for query syntax.

Scans currently avoid retaining an optional copy of each raw node row in the
query cache. This leaves more query budget available for required work, but
reading several properties can require repeated storage reads. This is a
temporary tradeoff while a cache with safely releasable reservations is developed.
A matched local diagnostic with 257 synthetic nodes, one reader and unindexed
scans measured 7–11% lower median throughput after this change. The result is
specific to those scan conditions and does not measure all query workloads.
It does not establish a process-wide RSS limit.

A compiled regular expression can remain cached for the query and retain part
of its budget. Under a tight limit, that optional cache can cause a later
projection to be refused even when the same work would fit without the cache.
If this happens, use a larger query budget where safe for your deployment. This
does not guarantee a process-wide RSS ceiling; see the [regex contract](cypher-regex.md).

## Staged writes at commit

Before a Cypher write transaction commits, it reserves a conservative estimate
for materializing its staged overlay into the storage batch. Replication
preparation uses the same estimate. A transaction admitted during `RUN` can
therefore still be refused at commit by the query limit or shared pool; that
refusal happens before writing and discards its staged changes. Read-only
completion does not need this write-buffer reservation.
Internal ID ranges durably reserved during `RUN` can remain allocated after a
refusal; the refused commit does not publish its graph records or request receipt.

The estimate is three times the accounted overlay and dependency bytes. It is
a reservation floor, not a measurement of every native allocation. Existing
transaction high-water credit can cover it without new growth; pressure is
sampled when reservation growth needs admission, not on every commit. Live
result owners can retain their credits after transaction completion. These
controls do not guarantee a process RSS ceiling or preempt storage I/O.
