# Vector index

Status: built. How to use it: [docs/vectors.md](../vectors.md).

## Goal

Store embeddings on nodes and find the nearest ones, with the node ACL always enforced,
right after a write, in bounded memory. Target: 1M vectors of 768 dimensions, `k = 10`,
under 100 ms on 8 cores, recall@10 of at least 0.95.

## How the others do it

| | Neo4j | FalkorDB | Qdrant |
|---|---|---|---|
| Structure | HNSW (Lucene segments) | HNSW, in memory | HNSW per segment |
| Codes | scalar quantization | none, 32-bit floats in memory | optional int8 or binary, top candidates scored again with the original vector |
| Filter | after the `k` are cut in `queryNodes`: ask for more and filter | after the `k` are cut | inside the walk of the graph; a very selective filter leaves the graph and scans the matching points |
| Score | cosine `(1 + cos) / 2`, euclidean `1 / (1 + d²)`, higher is nearer | distance, lower is nearer | cosine or distance |

Qdrant's filter row is the lesson: **when the filter is selective, the approximate
graph stops helping and the exact scan is the right plan.** An ACL is exactly such a filter,
it is on every query, and a reader who sees 1% of the nodes is normal, not an edge case.

## Decision: an exact scan of one-byte codes, then exact scores

| | (a) scan of int8 codes | (b) IVF | (c) HNSW in RocksDB |
|---|---|---|---|
| Recall | about 1: every vector is compared | depends on the lists probed | depends on `ef` |
| Own writes, snapshot, rollback | free: codes are ordinary keys | free for codes; centroids drift | a link list per node is a hot key: conflicts between writers |
| Delete and update | one key | one key | repair the links of the neighbours |
| Crash recovery | the write-ahead log, nothing else | same, plus training | same, if every link is a key |
| Memory | block cache | block cache and centroids | random reads: slow unless the graph is cached |
| Reader who sees 1% | always the full `k` | probe more lists, unknown how many | walk can get stuck; needs a scan as fallback |
| Cost of a query | grows with the label | grows with the lists probed | grows with the logarithm |

(a) ships: it meets the recall, it is the simplest one, and (b) and (c) both need it anyway: as the scan inside a list, and as the fallback for a selective filter.

**The latency target is not proven.** The bare loop compares a vector of 768 dimensions in 0.12
to 0.15 µs on one thread, which would be about 20 ms for a million on 8 cores. The server did
much worse on a busy, swapping machine: 680 to 1,200 ms of CPU for a query over 849,000 vectors,
at least 85 ms on 8 cores. A run at 1M on a quiet machine decides whether the one-bit code
[below](#where-it-stops) is needed for it.

## How it works

```mermaid
flowchart LR
    W["SET n.embedding"] --> T["same transaction"]
    T --> N["node row<br/>the original list"]
    T --> C["vector_index_v1<br/>one byte per dimension"]
    Q["queryNodes(k, vector)"] --> S["up to 8 workers<br/>scan the codes in id order"]
    C --> S
    S --> A{"good enough for<br/>the candidate heap?"}
    A -- no --> S
    A -- yes --> V{"ACL: visible?"}
    V -- no --> S
    V -- yes --> H["candidates<br/>max(4k, k + 100)"]
    H --> R["exact score from<br/>the node row"]
    N --> R
    R --> K["k results"]
```

### On disk

Column family `vector_index_v1`: 64 KiB blocks, no compression (codes do not compress).

| Part | Bytes |
|---|---|
| key: index id, node id | 4 + 8, big-endian |
| scale, squared length | 4 + 4, `f32` little-endian |
| codes | 1 per dimension, `round(x / scale)`, `scale = max abs(x) / 127` |

Cosine stores the direction only (length 1), so both similarities rank by one formula:
`2 · a·b − |b|²`. A vector of 768 dimensions takes 788 bytes. The original stays in the node
row, in the encoding properties already have, and is read only for the candidates. The index
holds no second copy of it.

### Why the ACL is judged inside the scan

A candidate is judged when it is about to take a place in the heap, never after the cut. So a
hidden node cannot use up `k`, and the reader gets the `k` nearest nodes *they may see*: ids,
scores and the number of rows are the same as in a database without the hidden nodes. While the
heap has room, verdicts are read in id order with one forward cursor. After that, a shared
floor (the worst rank of any full heap) skips almost every node before its ACL is read.

### Writes, build and drop

```mermaid
stateDiagram-v2
    [*] --> populating: CREATE VECTOR INDEX
    populating --> populating: a batch of 1024 nodes
    populating --> ready: last batch
    ready --> dropped: DROP INDEX
    populating --> dropped: DROP INDEX
    dropped --> [*]: one range tombstone
```

The declaration is in the catalog. Writers keep the code exact in their own transaction, also
while the index is populating. The build reads each node for update, so a writer that commits
first makes the batch retry. Queries are refused until the index is ready. This is the
protocol of the [full-text index](2026-12-04-fulltext-bm25-design.md), jobs and all.

### Older versions

The column family is created by the first `CREATE VECTOR INDEX`, as `relationship_index_v1` is
by the first relationship index. An older version refuses to open a store with a column family
it does not know, so it can never write nodes behind the index. A store that never had a vector
index stays readable by older versions, byte for byte. The full-text index has no such guard;
this one follows the relationship index because a stale vector index would be silent.

### Memory

- A query holds the heaps (16 bytes a candidate) and one property at a time, all charged to
  its budget. The deadline and the cancellation are checked at every vector.
- An index of up to a quarter of the block cache is read through it. A larger one is read with
  readahead past the cache, so a search does not evict what other queries need.

## Where it stops

The cost is linear in the vectors of the label: it is a read of `788 bytes × vectors`. See the
numbers in [docs/vectors.md](../vectors.md#numbers). It stops being enough when:

1. the label has about a million vectors or more (the exact size is still to be measured), or the codes do not fit in the memory of the
   machine (then every query reads them from disk);
2. many searches run at the same time: each one uses up to 8 cores.

**Next step, in this order.** First a one-bit code in front of the int8 code (32 times less to
read than the original, rescored by the int8 code, still a scan with the same guarantees). Then
IVF: put a list number between the index id and the node id in the key, scan the nearest lists,
and keep the full scan for readers whose heap does not fill. Neither changes the syntax, the
transactions or the ACL. HNSW is not planned: it is the one that breaks all three.

## Not included

Vectors on relationships, several labels in one index, several vectors in one property,
searching with an extra property filter before the cut, the bulk of a replicated cluster, and
virtual graphs.
