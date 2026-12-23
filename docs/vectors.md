# Vector search

A vector index finds the nodes whose embedding is nearest to a vector you give, for example
"the 10 messages closest in meaning to this question". The syntax is Neo4j's or FalkorDB's.
The embedding is an ordinary property, a list of numbers, computed by your application.

```mermaid
flowchart LR
    T["text"] --> M["your embedding model"]
    M --> P["n.embedding = [0.12, -0.04, ...]"]
    P --> I["vector index"]
    Q["question"] --> M2["same model"] --> S["queryNodes(k, vector)"]
    I --> S
    S --> A["only nodes the<br/>reader may see"] --> R["k nearest nodes<br/>and their scores"]
```

## Use it

1. Create the index with the number of dimensions of your model.

```cypher
CREATE VECTOR INDEX messages IF NOT EXISTS
FOR (m:Message) ON (m.embedding)
OPTIONS {indexConfig: {`vector.dimensions`: 768, `vector.similarity_function`: 'cosine'}}
```

2. Store embeddings, before or after creating it. Send them as parameters.

```cypher
UNWIND $rows AS row
MERGE (m:Message {entity_id: row.id})
SET m.text = row.text, m.embedding = row.embedding
```

3. Search. Rows come nearest first, and the rest of the query can follow the graph.

```cypher
CALL db.index.vector.queryNodes('messages', 10, $embedding) YIELD node, score
MATCH (node)-[:SENT_BY]->(p:Person)
RETURN node.text, p.name, score
```

The vector can come from a node too, for "more like this one":

```cypher
MATCH (m:Message {entity_id: 'msg-1'})
CALL db.index.vector.queryNodes('messages', 6, m.embedding) YIELD node, score
RETURN node.entity_id, score
```

### FalkorDB's syntax

```cypher
CREATE VECTOR INDEX FOR (m:Message) ON (m.embedding)
OPTIONS {dimension: 768, similarityFunction: 'cosine'}

CALL db.idx.vector.queryNodes('Message', 'embedding', 10, vecf32($embedding)) YIELD node, score
RETURN node.entity_id, score

DROP VECTOR INDEX FOR (m:Message) ON (m.embedding)
```

An index created without a name is called `vector_<Label>_<property>`. Either call reads an
index created with either syntax. They differ in the score:

| Call | cosine | euclidean | Nearest |
|---|---|---|---|
| `db.index.vector.queryNodes` (Neo4j) | `(1 + cos) / 2` | `1 / (1 + d²)` | highest score |
| `db.idx.vector.queryNodes` (FalkorDB) | `1 - cos` | `d` | lowest score |

To compare two vectors without an index, use `vector.similarity.cosine(a, b)` and
`vector.similarity.euclidean(a, b)` (Neo4j's scores), or `vec.cosineDistance(a, b)` and
`vec.euclideanDistance(a, b)`.

## What you can count on

- **The ACL comes first.** A reader gets the `k` nearest nodes *they may see*. Hidden nodes
  never take a place, so a reader who sees 1% of the nodes still gets all `k`.
- **No missed neighbours by design.** Every vector of the label is compared, by a one-byte
  code per dimension, and the best candidates are scored again with the stored numbers. Scores
  are exact. A neighbour can be missed only among more than `max(4k, k + 100)` nodes that are
  almost equally near.
- **It is never behind.** A write is found as soon as it commits, and inside its own
  transaction before that. A restart or a crash loses nothing that was acknowledged.
- **Bounded memory.** The index lives on disk and is read through the block cache or the
  operating system's. A search is charged to the query memory budget and obeys the deadline.

## What is indexed

Only a list with exactly the declared number of numbers. As in Neo4j, any other value is
stored but not found: another length, a text, a `null` inside, a number too large for 32 bits
and, for cosine, a vector of zeros. Fix the value and the node enters the index.
`SHOW INDEXES` gives the state: `populating` while existing nodes are indexed (searches are
refused, with the percentage done), then `vector_ready`.

## Limits

| Limit | Value |
|---|---|
| Dimensions | 1 to 4,096 |
| Results per search (`k`) | 1 to 10,000 |
| Vector indexes per graph | 32, one per property |
| Similarity | cosine, euclidean |
| Cost | grows with the vectors of the label; see the numbers |

Not available: indexes on relationships or on several labels at once, a property filter inside
the search (ask for a larger `k` and filter with `WHERE`), virtual graphs and replicated
clusters. Parameters of approximate indexes (`vector.hnsw.*`, `M`, `efConstruction`,
`efRuntime`) are accepted and have no effect.

`CREATE VECTOR INDEX` and `DROP INDEX` need graph write and instance administrator access, as
other indexes do.

**Upgrading.** The first vector index changes the format of the store: an older version of
Brainwire refuses to open it, also after the index is dropped. Take a
[checkpoint](checkpoints.md) first if you may need to go back. Stores without a vector index
are not changed.

## Numbers

100,000 clustered vectors of 768 dimensions, `k = 10`, cosine, 200 queries. Each server ran in
a container with 8 CPUs and 4 GB on an Apple M5 that was **busy with other work** (load average
about 100 on 10 cores), with the queries interleaved. Read the ratios, not the milliseconds.

| | recall@10 | p50 | p95 | best | load | anonymous memory | disk |
|---|---|---|---|---|---|---|---|
| Brainwire | 1.000 | 45 ms | 137 ms | 13 ms | 234 s | 530 MiB | 713 MiB |
| FalkorDB, defaults | 0.785 | 13 ms | 45 ms | 3.5 ms | 368 s | 800 MiB | 140 MiB |
| Qdrant 1.19.1, int8, defaults | 0.898 | 8 ms | 32 ms | 2.1 ms | 60 s | not read | 429 MiB |

With `ef = 200`, FalkorDB reached 0.997 at 26 ms, against 50 ms here in the same run. In
another run, Qdrant with `ef = 200` and four times oversampling reached 0.9995 at 40 ms, against
17 ms here. An approximate index does far less work for a query, so it is faster whenever the
cores are busy; what the scan gives in return is the recall, the transactions and the ACL.

**Not measured yet: one million vectors.** One thread took about 0.12 to 0.15 µs for each vector
of 768 dimensions, which projects to 15 to 20 ms of scan per million on 8 free cores, plus the
exact scores. Measure with your own data before relying on it:
`scripts/bench_vectors.py` runs the comparison above.

How it works inside: [design note](design/2026-12-23-vector-index.md).
