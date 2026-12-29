# Named metrics over a graph

> **Experimental.** The catalog and the request may still change.

Write down once what "revenue" or "customers" means, then ask for it by name. An application or an
agent sends the names of metrics and dimensions; `brainwire.metrics` turns them into one read-only
Cypher query with parameters and gives back the groups and the total.

The idea is that of the semantic layers of [dbt MetricFlow][mf-metrics] and [Cube][cube-measures]. A
graph adds two things: a dimension can be reached **through a path**, such as the region of the
customer of the order, and records have an identity, so each is counted **once**, however many ways
the path finds it.

```mermaid
flowchart LR
  R["revenue by category"] --> C[catalog.json] --> V{fits the<br/>live schema?}
  V -- no --> E[an error that says what to change]
  V -- yes --> Q["one read-only query"]
  Q --> W["walk the path:<br/>order o1 reaches 2 tools and 1 toy"]
  W --> D["keep each order once per group:<br/>o1 in tools, o1 in toys"]
  D --> G["groups: tools 100, toys 100"]
  D --> T["total over distinct orders: 100<br/>and a note: the groups overlap"]
```

## Try it

The [virtual graph example](../examples/virtual_graph/README.md) has three customers and five orders.
With its server running and the package installed from this checkout:

```sh
python -m brainwire.metrics examples/semantic_metrics/catalog.json          # list the metrics
python -m brainwire.metrics examples/semantic_metrics/catalog.json customers \
  --database shop --by product
```

```json
{
  "graph": "shop",
  "rows": [
    {"product": "Anvil", "customers": 2},
    {"product": "Bolt", "customers": 2},
    {"product": "Cable", "customers": 1}
  ],
  "total": {"customers": 3},
  "truncated": false,
  "groups_add_up": {"customers": false},
  "notes": ["customers: the groups overlap, because one record can be in several. Their sum is not the total; use total."]
}
```

Two customers bought two products each, so the groups add up to 5 and there are 3 customers. Add
`--explain` to see the Cypher without running it. In Python:

```python
from brainwire import connect
from brainwire.metrics import Metrics

metrics = Metrics.read("examples/semantic_metrics/catalog.json")
with connect("bolt://127.0.0.1:7687", "shop", auth=None) as graph:
    metrics.query(graph, ["units", "units_per_customer"], group_by=["region"], order_by="-units", limit=10)
```

`units_per_customer` divides what was ordered (a relationship) by customers (a node). Each is grouped by its own path to
`region`, in the same query, and the groups are put together afterwards.

## The catalog

One JSON file with entities (what is counted, and what can split it) and metrics:

```json
{
  "version": 2,
  "entities": {
    "order": {
      "label": "Order", "time": "placed_at",
      "dimensions": {
        "status": {"property": "status"},
        "placed_at": {"property": "placed_at", "type": "time"},
        "region": {"property": "region", "via": "-[:PLACED_BY]->(:Customer)"},
        "category": {"property": "category", "via": "-[:CONTAINS]->(:Product)"}
      }
    }
  },
  "metrics": {
    "revenue": {"entity": "order", "aggregation": "sum", "property": "amount",
                "description": "Value of the orders", "synonyms": ["sales"]},
    "late_orders": {"entity": "order", "aggregation": "count",
                    "filters": [{"dimension": "status", "value": "late"}]},
    "orders": {"entity": "order", "aggregation": "count"},
    "late_share": {"numerator": "late_orders", "denominator": "orders"}
  }
}
```

| Part | What it takes |
| --- | --- |
| Entity | a node type (`label`), or a relationship type (`relationship` with its `source` and `target` labels) |
| Dimension | a `property` of the entity or, with `via`, of the node at the end of up to six directed steps. On a relationship entity `from` says which end the property or the path starts from. `"type": "time"` for dates |
| Metric | `count` of the entities, or `count_distinct`, `sum`, `avg`, `min`, `max` of one of their properties, with optional `filters` |
| Ratio | `numerator` and `denominator`, two metrics that are not ratios. Null when the denominator is 0 |
| Any of them | `description` and `synonyms`. Say what it means; numbers about the data get old |

Two customers may share a name. To group by who they are, declare a dimension on `entity_id`.

## The request

| Field | Meaning |
| --- | --- |
| `metrics` | one or more names. Metrics of different entities need the same dimension names on each |
| `group_by` | dimensions; a time one takes a grain: `placed_at:month` (`day`, `week`, `month`, `quarter`, `year`). `time:month` is each entity's own `time` |
| `filters` | `{"dimension", "op", "value"}`, all of which must hold. `op` is `=` (default), `!=`, `<`, `<=`, `>`, `>=`, `in` or `is_null` (with `true` or `false`) |
| `time_range` | `{"from": "2026-01-01", "to": "2027-01-01"}` on the entity's `time`; the last day is not included |
| `order_by`, `limit` | a metric or a group, with `-` in front for largest first; 50 groups unless told otherwise, 1,000 at most |

Names are checked against the catalog and values travel as parameters, so nothing in a request becomes
Cypher. The entities, paths and property types are checked against the schema of the graph before the query
runs. A stored graph can hold properties that its schema does not declare: when no record you can read has
one, `notes` says so.

## What is counted

- **Once in a group.** An order with two tools is one order in `tools`, also when they are two
  relationships to the same product.
- **Once in the total.** `total` is computed over distinct records, not by adding the groups.
  `groups_add_up` is `true` only for a count or a sum whose groups do not overlap in this answer.
- **Never dropped.** A record without the dimension is in the group `null`. So is an order with one product
  that has no category, beside the groups of its other products.
- **One path, one record.** Dimensions whose paths begin alike speak of the same nodes there. Orders
  grouped by `brand` where `category` is `toys` show the brands of the toys, not of what else is in the
  order. A filter keeps the records for which some path fits: `category != toys` keeps orders with
  something that is not a toy.
- **Weeks begin on Monday**, and are shown by that day. Periods without records are not filled in.
- **The value belongs to the entity.** `revenue` by `category` is the whole value of the orders that contain
  the category. For the part that is due to it, make the relationship the entity and sum its own property.

## Where it works

| Graph | |
| --- | --- |
| Stored | everything. Dates may be date values or ISO 8601 text; anything else is an error |
| [Virtual](virtual-graphs.md) | everything. A date in a text column must be ISO 8601: a group that is not is an error, and a filter compares it as text |
| [Hybrid](hybrid-graphs.md) | paths that start in a stored node, or that stay in one attached graph. From an attached table to a stored node, records that lack the dimension cannot be kept: the request is refused until it says to leave them out, with the filter `is_null` `false` on that dimension |

The query runs with the reader's own [permissions](node-acl.md): the answer is that of a graph without what
is hidden from them. The catalog itself is not hidden, and is no authorization policy.

A request reads the schema, then the groups and the total in one query and one snapshot. When a path is
expected to reach one record, a shorter query runs first and checks that in the same snapshot; if it does
not hold, its answer is thrown away and the full query runs. `--explain` prints the full one. Set the server's
[time and memory limits](local-cypher.md): a small answer can still read the whole graph. An answer that must be
ordered by a ratio, or that joins two entities, reads at most 10,000 groups and is refused beyond that.

## For agents

Start the [MCP server](agent-mcp.md) with `--metrics catalog.json`. It adds `brainwire_metrics`, which lists
names, meanings and dimensions, and `brainwire_metric_query`, which takes the request above.

## Measured

Forty questions over an invented company of 3,465 nodes, each with the query someone would write first and
the answer known in advance
([all of them](../benchmarks/semantic_metrics/run.py), `python -m benchmarks.semantic_metrics.run questions`):

| | Wrong | |
| --- | ---: | --- |
| First query | 16 of 40 | median error 17%, largest 213%. Fourteen sums, averages or filters over a path to many, two counts through shared accounts |
| Metrics | 0 of 40 | |

We chose the questions, and 27 of them cross a path that can repeat records, so the share says nothing about
your own. None of the 13 others went wrong, and neither did the counts where `DISTINCT` came to mind. The trap
is the sum, for which `sum(DISTINCT o.amount)` is wrong too: it merges different orders of the same value.
An average is off by little (0.6% to 1.5% here), which makes it harder to notice.

Latency over the same kind of company with 999,920 nodes and 3,127,644 relationships, in a 1 GB container:
median of three, in milliseconds. **This is a rehearsal**: the machine was busy with other work, so read the
proportions, and those roughly.

| Question | Best query by hand | The metric |
| --- | ---: | ---: |
| Orders and their value by status | 144 | 447 |
| Value by month | 195 | 605 |
| Value by customer region | 706 | 5,931 |
| Value by category, each order once | 13,740 | 23,980 |
| The same, for one month | 467 | 548 |
| Ten customers with most value | 1,476 | 3,585 |
| Total value of the orders with toys | 1,563 | 806 |

The queries by hand give the right groups and nothing else. The metric reads the records again for the total,
and keeps those without a group, which costs most on a path that reaches one record (eight times on region).
The first request over a path that repeats records also pays for the attempt that found it out; the medians
leave it out.

## Compared with MetricFlow and Cube

| | [MetricFlow][mf-joins] | [Cube][cube-joins] | Here |
| --- | --- | --- | --- |
| Records | entities: primary, unique and foreign keys of tables | cubes with a primary key | node and relationship types; the graph has the identity |
| Reaching a dimension | joins of up to two hops, found from the entities | declared joins with their cardinality, or a join path | a declared path of up to six steps |
| A path that repeats records | refused: a join that would fan out is not made | allowed; distinct keys, when the declared cardinality is right | allowed; always distinct, nothing to declare |
| Groups that overlap | cannot happen | not reported | reported, with the total beside them |
| Not here | [cumulative, conversion and derived metrics][mf-metrics], offsets to an earlier period, percentiles, filled periods | [rolling windows, time shifts, calculated measures][cube-measures], pre-aggregations, approximate counts | |

[mf-metrics]: https://docs.getdbt.com/docs/build/metrics-overview
[mf-joins]: https://docs.getdbt.com/docs/build/join-logic
[cube-joins]: https://docs.cube.dev/docs/data-modeling/joins
[cube-measures]: https://docs.cube.dev/reference/data-modeling/measures

dbt models cannot be read as they are: they name tables and keys, and not the relationship that a foreign key
became.

`examples/semantic_metrics/acceptance.py` compares random requests with a brute-force count in Python, on
stored, virtual and hybrid graphs, and a restricted reader with a graph that never held the hidden records.
