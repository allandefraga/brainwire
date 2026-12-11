# Warehouse join and aggregate pushdown (2026-12-11)

Status: implemented on `feat/warehouse-pushdown` (item 5b of
`2026-12-11-lift-limits.md`).

Counts and grouped aggregates over 1M-row warehouse tables timed out or hit
`MemoryPressure`: every table of a join was fetched whole into DuckDB, and a
virtual→stored link sent the stored keys to the warehouse in batches of 65,536.
The warehouse answers the same questions in under a second.

## What is pushed

### 1. A join under an aggregate (virtual→virtual)

A `SELECT` whose every table reference is an inner-joined table of one
warehouse source, with a count, sum, average, minimum, maximum or `DISTINCT`
aggregate, or a `GROUP BY`, becomes one warehouse statement:

```sql
SELECT g0 AS "bw:g0", ..., count(*) AS "bw:a0", sum(...) AS "bw:a1"
FROM t0 AS "bw:t0", t1 AS "bw:t1"
WHERE <join equalities> AND <pushed filters>
GROUP BY g0, ..., md5(<string groups>)
```

The local statement reads the grouped rows and re-aggregates them:

| Cypher aggregate | Warehouse partial | Local |
|---|---|---|
| `count(*)`, `count(x)` | `count` | `coalesce(CAST(sum AS BIGINT), 0)` |
| `sum(x)`, integer | `sum(CAST(x AS DECIMAL(38,0)))` | `sum` |
| `sum(x)`, `DECIMAL(p,s)` | `sum(CAST(x AS DECIMAL(38,s)))` | `sum` |
| `avg(x)`, integer | sum and count | `sum / sum` as `DOUBLE` |
| `min`, `max` of a number | `min`, `max` | `min`, `max` |
| any `DISTINCT` aggregate | its argument becomes a group column | the aggregate itself |

Every column the statement reads outside an aggregate (the `RETURN` keys, a
`WHERE` that stays local, `ORDER BY`, `HAVING`) becomes a group column. Group
columns are integers, booleans or strings, so the grouped rows carry them
exactly. A float sum depends on the order of additions and is not pushed;
temporal and list columns are not pushed.

### 2. A virtual→stored link under an aggregate

Rule 7 already turned a bind join's aggregate into per-key partials. When the
stored side is a scan of every node of the boundary label (no filter, no
property) and the attached graph is a warehouse, the planner now runs the
fragment once, without keys, and probes each key's stored nodes: the warehouse
groups by the link column (with item 1 when the fragment joins). A key with no
stored node, or with one the reader does not see, matches nothing, as in the
bind join. A stored side with a filter or an index lookup keeps the bind join.

## Exactness rules

- **Collation.** A warehouse may call more strings equal than DuckDB does:
  Redshift ignores trailing blanks, and a case-insensitive collation ignores
  case. A string join equality or filter is still sent, since it only narrows
  what comes back, but it is checked again locally over the grouped columns,
  which group by `md5` as well, so two strings with different bytes never
  share a group. An integer or boolean equality is exact and is not checked
  again.
- **No cross product.** The pushed join equalities must connect every table.
  If they do not, the statement stays local.
- **One statement.** Every pushed filter is written in full. An `IN` list over
  10,000 values, or a string a dialect could read differently (a backslash or
  control character), is not pushed. It stays local.
- **Row cap.** The cap (`server.virtual_warehouse_max_rows`) counts grouped
  rows. A link aggregate over more distinct keys than the cap fails with the
  usual client error.

## ACL

A join is pushed only when no table carries a row filter: the unrestricted
reader, or a label whose table-level (constant) ACL the reader passes. Those
are the conditions under which single-table aggregates were already pushed.
Under row ACL the per-row `bw_visible` check and its prefilter run in DuckDB,
so the join stays local (the scans still carry the prefilter). A reader who
sees nothing never reads the table. The stored side of a link is probed with
the reader's visibility.

### 3. One stored node reached from several sources (semi join)

`MATCH (p:Pedido)-[:SOLICITADO_POR]->(c:Cliente)<-[:ABERTO_POR]-(:Chamado)
RETURN count(DISTINCT c)` reads two attached graphs (cut at `c`). It used to
bind-join both islands row by row: every order and ticket came back as a row.

When the stored node is a scan of its whole label and the aggregation after the
islands reads only that node, the planner makes one `SemiJoin` operator:

```mermaid
flowchart LR
  A[Redshift: SELECT fk, count GROUP BY fk] --> I[intersect keys]
  B[Fabric: SELECT fk, count GROUP BY fk] --> I
  I --> P[probe stored nodes with the reader's visibility]
  P --> G[aggregate: one row per node, with its match count]
```

- Each island runs once, without keys, as the link-aggregate fragment of item 2
  (`RETURN key, count(*)`): grouped at a warehouse, with its ACL prefilter,
  string-key `md5` grouping and `IN`-list limits; a reader who cannot read the
  label reads nothing.
- Islands that key the node alike intersect by key text in one hash map
  (`key -> count`), before any probe. Islands keyed differently (entity id and
  an email) each probe their keys and intersect by stored node.
- A key with no stored node, or one the reader does not see, drops out.
- Each surviving node is bound once with the product of its counts: how many
  rows the bind joins would have made. `count(*)` and `count(<island var>)`
  fold that number; `DISTINCT` aggregates, `min` and `max` read the node;
  `RETURN DISTINCT` over the node's values works too.
- The key maps are retained against the query's memory: a key set larger than
  the query pool fails with `MemoryPressure` instead of growing. It does not
  spill.

It applies to one island too (`count(DISTINCT c)` over one link, which rule 7
cannot fold), with pushed filters on any island, and to several `MATCH`
clauses on the same node. It does not apply, and the bind joins run as before,
when the stored node has a filter or an index lookup, an `OPTIONAL MATCH`, a
second stored end, a local filter, or an aggregate reading an island value
(`sum(p.total)`, `count(DISTINCT p)`).
