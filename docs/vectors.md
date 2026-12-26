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

The rows it finds can be written. This links each message to its nearest ones:

```cypher
MATCH (m:Message)
CALL db.index.vector.queryNodes('messages', 6, m.embedding) YIELD node, score
WITH m, node, score WHERE node <> m
MERGE (m)-[r:SIMILAR]->(node) SET r.score = score
```

On many nodes, run it in [batches](local-cypher.md#supported-cypher).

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

## Words and meaning together

Words find names, codes and exact terms; vectors find the same idea in other words. One query
asks both and ranks a node by its place in each list, so their scores need not be comparable:

```mermaid
flowchart LR
    Q["question"] --> W["full-text index"] --> R["add 1 / (60 + place)<br/>from each list"]
    Q --> V["vector index"] --> R
    R --> T["best nodes"]
```

```cypher
CALL {
  CALL db.index.fulltext.queryNodes('message_text', $words, {limit: 50}) YIELD node, score
  WITH node, score ORDER BY score DESC, node.entity_id
  WITH collect(node) AS found
  UNWIND range(0, size(found) - 1) AS place
  RETURN found[place] AS node, 1.0 / (61 + place) AS part
  UNION ALL
  CALL db.index.vector.queryNodes('messages', 50, $embedding) YIELD node, score
  WITH node, score ORDER BY score DESC, node.entity_id
  WITH collect(node) AS found
  UNWIND range(0, size(found) - 1) AS place
  RETURN found[place] AS node, 1.0 / (61 + place) AS part
}
WITH node, sum(part) AS score ORDER BY score DESC, node.entity_id LIMIT 10
RETURN node.text, score
```

This is reciprocal rank fusion. Both lists hold only what the reader may see. From Python, the
[context client](context-api.md) builds the same query:

```python
ContextClient(graph).search('message_text', question,
                            vector_index='messages', vector=embed(question))
```

## What you can count on

- **The ACL comes first.** A reader gets the `k` nearest nodes *they may see*. Hidden nodes
  never take a place, so a reader who sees 1% of the nodes still gets all `k`.
- **No missed neighbours by design.** Every vector of the label is compared, by a one-byte
  code per dimension, and the best candidates are scored again with the stored numbers. Scores
  are exact. A neighbour can be missed only among more than `max(4k, k + 100)` nodes that are
  almost equally near. Embeddings of hundreds of dimensions rarely are; many vectors of a few
  numbers are, so ask for a larger `k` there and keep the first ones.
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

**A search visits every vector of the label, so its latency grows in proportion to them.** It ranks
one-byte codes first and scores the best candidates exactly, which is why the recall is about 1.

These numbers are provisional: the machine (Apple M5, 10 cores) was busy with other work and
short of memory, so the latencies are too high and vary a lot. Recall is not affected.
Clustered vectors of 768 dimensions, cosine, `k = 10`; each server in a container with 8 CPUs
and 4 GB.

| Brainwire, vectors | recall@10 | p50 | p95 | best | load average |
|---|---|---|---|---|---|
| 100,000 | 1.000 | 14 ms | 32 ms | 9 ms | 78 |
| 250,000 | 1.000 | 50 ms | 147 ms | 15 ms | 135 |
| 500,000 | 1.000 | 72 ms | 229 ms | 44 ms | 114 |
| 750,000 | 1.000 | 89 ms | 207 ms | 56 ms | 77 |
| 1,000,000 | 0.999 | 120 ms | 415 ms | 70 ms | 10 to 31 |

The p50 passes 100 ms at about 850,000 vectors here. A quiet machine is not measured yet.

One million vectors, one system at a time, on the same kind of data:

| 1,000,000 vectors | recall@10 | p50 | p95 | best | process memory | on disk |
|---|---|---|---|---|---|---|
| Brainwire | 0.999 | 120 ms | 415 ms | 70 ms | 447 MiB | 4.2 GiB |
| Qdrant 1.19.1, int8, `ef = 200` | 0.960 | 44 ms | 161 ms | 10 ms | 1,048 MiB | 3.7 GiB |

The load average was 10 to 31 for Brainwire and about 53 for Qdrant, so Qdrant's latency on a
quiet machine is better than this one. Past a million vectors, use an approximate index.

Beside approximate indexes, at 100,000 vectors and a load average of 100 to 120:

| | recall@10 | p50 | p95 |
|---|---|---|---|
| Run 1: Brainwire | 1.000 | 45 ms | 137 ms |
| Run 1: FalkorDB, defaults | 0.785 | 13 ms | 45 ms |
| Run 1: Qdrant 1.19.1, int8, defaults | 0.898 | 8 ms | 32 ms |
| Run 2: Brainwire | 1.000 | 50 ms | 121 ms |
| Run 2: FalkorDB, `ef = 200` | 0.997 | 26 ms | 191 ms |
| Run 3: Brainwire | 1.000 | 17 ms | 43 ms |
| Run 3: Qdrant, `ef = 200`, 4 times oversampling | 0.9995 | 40 ms | 108 ms |

Compare inside a run only. An approximate index does far less work for a query, so it wins as
the label grows; the scan gives in return the recall, the transactions and the ACL. On disk,
the 750,000 nodes with their vectors and the index took 3.2 GB.

`scripts/bench_vectors.py` repeats the comparison. Its load times mostly measure the Python
client.

How it works inside: [design note](design/2026-12-23-vector-index.md).
