# More graph algorithms

These `algo.*` calls come on top of the ones in [local-cypher.md](local-cypher.md#falkordb-procedure-names).
They work the same way: one options map (or none), only the nodes and relationships the reader
may see, the same `nodeLabels`, `relationshipTypes`, `maxNodes` and `maxRelationships`, memory
charged to the query budget and refused with a message when it does not fit, the deadline checked
while they run, and the changes of the open transaction included. Not available on a
[virtual graph](hybrid-graphs.md). A relationship that lacks the number a weight needs is an error.

## Louvain communities

```cypher
CALL algo.louvain({weightAttribute: 'w'})
YIELD node, communityId, modularity
RETURN communityId, count(*) AS members, modularity
```

```mermaid
flowchart LR
  subgraph one[community 1]
    a --- b --- c --- a
  end
  subgraph two[community 2]
    d --- e --- f --- d
  end
  c --- d
```

Groups the nodes so that there are more relationships inside a group than chance would give
(modularity). Relationship direction is ignored; parallel relationships add up; a self loop counts
twice in its node's degree. The result is the same for the same data: nodes are visited in id
order and ties keep the first candidate.

| Option | Default | Meaning |
| --- | --- | --- |
| `weightAttribute` | none (every weight 1) | relationship property, from 0 to 1e100 |
| `maxLevels` | 10 (1-100) | times the groups are merged into a coarser graph |
| `maxIterations` | 10 (1-1000) | passes over the nodes at each level |

`communityId` is the id of the lowest-id node of the group; `modularity` is the same on every row,
recomputed from scratch for the answer returned. It is never below the modularity of leaving
every node alone. Finding the best partition is NP-hard: this is the usual greedy search, not a
proof of the best one. Limit: the graph is held in memory; the query budget is charged up to about 200 bytes per
relationship and 300 per node.

## Node similarity

```cypher
CALL algo.nodeSimilarity({topK: 3, similarityCutoff: 0.2})
YIELD node1, node2, similarity
RETURN node1.name, node2.name, similarity
```

```mermaid
flowchart LR
  a --> x & y & z
  b --> y & z & w
  c --> x
```

Jaccard similarity of the **outgoing** neighbours of two nodes: shared neighbours divided by
the neighbours of either (a and b above share 2 of 4, so 0.5). Parallel relationships count
once; a node with no neighbour is never similar to anything. For each node it returns its `topK`
most similar nodes, best first, ties by node id; the pair may come out in both directions.

| Option | Default | Meaning |
| --- | --- | --- |
| `topK` | 10 (1-1,000,000) | most similar nodes returned for each node |
| `similarityCutoff` | 0 | smallest similarity returned (0-1); a pair sharing nothing is never returned |
| `degreeCutoff` | 1 | nodes with fewer neighbours are left out, on both sides of a pair |

It does not compare every pair: for each node it only visits the nodes that share a
neighbour with it, counting in one array reused for all nodes. Memory is linear in nodes and
relationships, never in their square. Time grows with how many nodes point at the same
neighbour: a neighbour followed by a million nodes costs a million steps for each of them.

## Triangle count and clustering coefficient

```cypher
CALL algo.triangleCount()
YIELD node, triangles, coefficient
RETURN node.name, triangles, coefficient ORDER BY triangles DESC LIMIT 10
```

```mermaid
flowchart LR
  a --- b --- c --- a
  c --- d
```

`triangles` is how many triangles the node is in; `coefficient` is the share of its neighbours'
pairs that are themselves connected: `triangles / (d * (d - 1) / 2)` for `d` neighbours, 0 when
`d < 2` (above, `c` has 3 neighbours and 1 triangle: 1/3). Direction, self loops and parallel
relationships are ignored. Options: `nodeLabels`, `relationshipTypes`, `directed`. Each triangle is found
once, from its node of lowest degree, so the time is about the relationships times the square
root of the relationships. Memory is linear.

`directed: true` (experimental, default false) makes `coefficient` the relationships from one
neighbour to another divided by `d * (d - 1)`, so a pair joined in both directions counts twice and
one joined in a single direction once. `triangles` stays the same.

## K-core decomposition

```cypher
CALL algo.kCore()
YIELD node, coreValue
RETURN coreValue, count(*) AS nodes ORDER BY coreValue DESC
```

```mermaid
flowchart LR
  subgraph core2[coreValue 2]
    a --- b --- c --- a
  end
  c --- d[d: coreValue 1]
  e[e: coreValue 0]
```

The k-core is what remains after removing, again and again, every node with fewer than k
neighbours. `coreValue` is the largest k whose k-core holds the node: dense centres get high
values, tails and isolated nodes get 1 and 0. Direction, self loops and parallel relationships are
ignored. Options: `nodeLabels`, `relationshipTypes`. Time and memory are linear in nodes plus
relationships.

## Closeness centrality

```cypher
CALL algo.closeness({wassermanFaust: true})
YIELD node, score, reachable
RETURN node.name, score ORDER BY score DESC LIMIT 10
```

```mermaid
flowchart LR
  a --> b --> c
  d((d))
```

How near a node is to the nodes it can reach, following relationships forward: with `r` nodes
reachable at distances adding up to `s` hops, `score = r / s`. A node that reaches nothing scores
0. In a graph with separate parts that favours nodes of a small part, so
`wassermanFaust: true` multiplies by `r / (n - 1)`, the share of the graph reached (above, `a`
scores 2/3 by default and 4/9 with it). Distances count hops; weights are not used. Options:
`nodeLabels`, `relationshipTypes`, `wassermanFaust` (default false). `reachable` is `r`.
It is exact: one search per node, so a call is refused above 400 million steps (nodes times
nodes plus relationships), like `algo.HarmonicCentrality`.

## FastRP node embeddings

```cypher
CALL algo.fastRP({embeddingDimension: 64, randomSeed: 7})
YIELD node, embedding
SET node.embedding = embedding
```

```mermaid
flowchart LR
  a --- b --- c
  a & b & c --> v["random start, then<br/>neighbour averages"]
  v --> e["one unit vector per node"]
```

Gives every node a vector of floats so that nodes with similar surroundings get similar
vectors. Each node starts from a sparse random vector; each step replaces it by the mean of its
neighbours' vectors; the steps are normalised, weighted and added. The result is a list that can be
stored with `SET` on a property under a [vector index](vectors.md) and searched with
`db.index.vector.queryNodes`. Direction and weights are ignored.

| Option | Default | Meaning |
| --- | --- | --- |
| `embeddingDimension` | 128 (1-4096) | length of each vector |
| `iterationWeights` | `[0.0, 1.0, 1.0]` | one weight from 0 to 1e100 per step (1-10 steps), the first for neighbours' mean |
| `normalizationStrength` | 0 | start vectors are multiplied by degree to this power, from -10 to 10 |
| `randomSeed` | 42 | same seed and graph give the same vectors |

Each vector has unit length, rounded to single precision as the vector index stores it; a node
without relationships gets all zeros. A node's random start depends on the seed and on its
position among the visible nodes, so it changes when nodes are added or hidden: compute the
vectors again after the graph changes, and keep one seed for vectors you compare. The query budget is
charged about 56 bytes per node per dimension, plus the graph.

## Eigenvector centrality

```cypher
CALL algo.eigenvectorCentrality({weightAttribute: 'w'})
YIELD node, score
RETURN node.name, score ORDER BY score DESC LIMIT 10
```

```mermaid
flowchart LR
  a --> hub
  b --> hub
  c --> hub
  hub --> x
  x2 --> x
```

A node is important when important nodes point at it: the score of a node is proportional to
the sum of the scores of the nodes with a relationship into it, weighted. Scores are the leading
eigenvector, scaled to unit length, by power iteration starting from equal scores. The iteration
adds the identity matrix to the adjacency matrix, which leaves the answer unchanged and lets
graphs that would otherwise swing back and forth (two nodes pointing at each other) settle. In a
graph with separate parts, or one that is not strongly connected, the score concentrates in
the part with the largest eigenvalue and the others tend to 0.

| Option | Default | Meaning |
| --- | --- | --- |
| `weightAttribute` | none (every weight 1) | relationship property, from 0 to 1e100 |
| `maxIterations` | 100 (1-10,000) | iterations at most |
| `tolerance` | 1e-7 | stop when no score changes by more than this; 0 runs all iterations |

Parallel relationships add up and a self loop counts for its node. It does not report whether it
converged: use a larger `maxIterations` and a smaller `tolerance` and compare. Memory is linear.

## Memory

An algorithm keeps only what it needs of the graph, in lists of 32-bit places. The query budget is
charged for these before they are allocated:

| Kept | Bytes per relationship | Algorithms |
| --- | --- | --- |
| where each node leads | 4 | `WCC`, `pageRank`, `closeness`, `HarmonicCentrality` |
| the same in both directions | 8 | `labelPropagation`, `betweenness`, `kCore`, `nodeSimilarity` |
| both directions, and each pair of neighbours once | 12 | `triangleCount` |
| the relationships themselves | 96 or more | `MSF`, `maxFlow`, and `louvain` or `eigenvectorCentrality` with a weight |

`louvain` and `fastRP` also build a weighted copy, 72 bytes per relationship. Lists may have up to a
quarter of unused room. Each node adds 40 to 110 bytes, and each row returned costs memory too:
aggregate or `LIMIT` when you do not need every node.

## Timings

Release build, one machine (Apple silicon, 32 GB), RocksDB on local disk, `algo_timings` example
(`cargo run --release -p brainwire-cypher --example algo_timings -- 1000000`). Graph: every node has 10
outgoing relationships, 8 to nodes of its block of 1,000 and 2 to random nodes; the
relationship count is a little under 10 per node because repeats merge. Each call ran 3 times,
each run loading the projection again and returning `count(*)`; median, with the lowest and
highest run, in milliseconds. This is one run of three on one machine, not a comparison with any
other system.

| Call | 1M relationships (100,000 nodes) | 10M relationships (1,000,000 nodes) |
| --- | --- | --- |
| `algo.WCC` (loading alone, for reference) | 129 (122-565) | 8,476 (8,010-10,170) |
| `algo.louvain` | 372 (367-382) | 12,226 (11,771-13,250) |
| `algo.nodeSimilarity` (`topK: 3`) | 346 (320-401) | 11,750 (10,853-11,771) |
| `algo.triangleCount` | 198 (177-218) | 10,072 (9,095-10,340) |
| `algo.kCore` | 188 (184-191) | 10,100 (9,711-10,369) |
| `algo.eigenvectorCentrality` (up to 100 iterations) | 230 (208-248) | 9,192 (9,102-9,993) |
| `algo.fastRP` (`embeddingDimension: 32`) | 350 (337-367) | 11,557 (10,027-12,808) |

Most of the time at 10M is loading the visible graph, which every `algo.*` call does. 10M
ran with a 24 GiB query budget. `algo.closeness` is exact, one search per node, so it is
refused above 400 million steps; on 5,000 nodes and 49,845 relationships of the same shape it
took 815 ms (810-889).
