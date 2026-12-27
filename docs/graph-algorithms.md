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
| `weightAttribute` | none (every weight 1) | relationship property, finite and not negative |
| `maxLevels` | 10 (1-100) | times the groups are merged into a coarser graph |
| `maxIterations` | 10 (1-1000) | passes over the nodes at each level |

`communityId` is the id of the lowest-id node of the group; `modularity` is the same on every row,
recomputed from scratch for the answer returned. It is never below the modularity of leaving
every node alone. Finding the best partition is NP-hard: this is the usual greedy search, not a
proof of the best one. Limit: the graph is held in memory, about 130 bytes per relationship and
100 per node while it runs.
