# Connected evidence for a question

> **Experimental.** Options, defaults and scores may still change.

`db.context.query` answers "what should an agent read to answer this?" in one call. It finds the
records that match the question and follows their relationships, because the record that links
two facts often shares no word with the question.

Its parts are known methods: [reciprocal rank fusion](https://dl.acm.org/doi/10.1145/1571941.1572114)
to merge searches, and personalised PageRank to spread from them, as
[HippoRAG](https://arxiv.org/abs/2405.14831) does for retrieval.

```mermaid
flowchart LR
  Q["Question<br/>text, vector or both"] --> S["Seeds<br/>full-text and vector indexes"]
  S --> P["Spread<br/>PageRank from the seeds,<br/>only nodes that matter are read"]
  P --> R["Result<br/>best first, up to limit<br/>and maxBytes, with the path"]
```

## Try it

With the [demo server and the Python helper](getting-started.md), save this as `evidence.py` and
run `.venv-brainwire/bin/python evidence.py`:

```python
import time
from brainwire import connect

with connect("bolt://127.0.0.1:7687", "demo", auth=None) as graph:
    for label in ("Issue", "Purchase", "Supplier", "Approver"):
        graph.run_cypher(f"CALL db.createLabel('{label}')")
        graph.run_cypher(
            f"CREATE FULLTEXT INDEX {label}_text IF NOT EXISTS FOR (n:{label}) ON EACH [n.text]"
        )
    for kind, source, target in (
        ("ABOUT", "Issue", "Purchase"),
        ("BOUGHT_FROM", "Purchase", "Supplier"),
        ("APPROVED", "Approver", "Supplier"),
    ):
        graph.run_cypher(f"CALL db.createRelationshipType('{kind}', '{source}', '{target}')")
    while any(row["state"] == "populating" for row in graph.run_cypher("SHOW INDEXES")):
        time.sleep(0.1)

    graph.upsert_node("Issue", "i1", {"text": "Pump leaks at the north site"})
    graph.upsert_node("Purchase", "po7", {"text": "PO 7, 40 units"})
    graph.upsert_node("Supplier", "s1", {"text": "Acme Metals"})
    graph.upsert_node("Approver", "a1", {"text": "Ana Reis"})
    graph.upsert_edge(("Issue", "i1"), "ABOUT", ("Purchase", "po7"))
    graph.upsert_edge(("Purchase", "po7"), "BOUGHT_FROM", ("Supplier", "s1"))
    graph.upsert_edge(("Approver", "a1"), "APPROVED", ("Supplier", "s1"))

    for row in graph.run_cypher("""
        CALL db.context.query({text: 'who agreed to the vendor of the broken pump'})
        YIELD node, score, via
        RETURN node.text AS text, round(score, 3) AS score,
               [n IN nodes(via) | n.entity_id] AS via
    """):
        print(row)
```

Only the issue has a word of the question. The answer, Ana, comes with the way to her:

```text
{'text': 'PO 7, 40 units', 'score': 0.278, 'via': ['i1', 'po7']}
{'text': 'Pump leaks at the north site', 'score': 0.268, 'via': ['i1']}
{'text': 'Acme Metals', 'score': 0.118, 'via': ['i1', 'po7', 's1']}
{'text': 'Ana Reis', 'score': 0.05, 'via': ['i1', 'po7', 's1', 'a1']}
```

## Who knows about X?

`labels` returns only records of those labels. The search and the spread still use every label,
and `limit` and `maxBytes` count only what is returned.

```cypher
CALL db.context.query({text: 'leaking pump', labels: ['Approver'], limit: 5})
YIELD node, score RETURN node.entity_id, score
```

## Options

At least one of `text` and `vector` is needed.

| Option | Default | Meaning |
| --- | --- | --- |
| `text` | | Plain words, no search syntax. The [limits of a query text](fulltext.md#limits) apply |
| `vector` | | The question as an embedding |
| `indexes` | all | Names of full-text and vector indexes to search. By default, a vector searches the indexes with its number of dimensions |
| `labels` | all | Labels to return |
| `limit` | 20 | Records to return, at most 1,000 |
| `maxBytes` | 32,768 | Text of the returned properties, names included. Embeddings do not count, nor does `via` |
| `maxHops` | 3 | Relationships between a seed and a record, at most 10 |
| `maxNodes` | 1,000 | Nodes whose relationships are read, at most 100,000 |
| `maxPerType` | 100 | Relationships read of one node, for each type and direction, at most 10,000 |

| Column | Meaning |
| --- | --- |
| `node` | The record |
| `score` | Its part of the PageRank. Compare it only inside one call |
| `via` | The shortest path found from a seed; between two as short, from the better seed. A seed has a path of length 0 |
| `capped` | Which of `maxNodes`, `maxPerType` and `maxBytes` cut something. The same list on every row |

- **Order.** By `score`, then by internal node id. The same call on the same data gives the same rows.
- **Seeds.** The hits of all full-text indexes form one list by score, and each vector index forms
  another. The first 40 of each are merged. A hit far below the best of its list counts little.
- **Hubs.** Each type and direction of a node gets the same part of its score, so one approval
  among 100,000 orders is not lost. At the cap, the first relationships in storage order are used.
- **Size.** A record larger than `maxBytes` is passed over. The first one that no longer fits
  ends the list. If none fits, the call is an error.
- **Permissions.** Seeds, scores, order, paths and caps use only what the reader may see
  ([node ACL](node-acl.md)).
- **Limits.** The query's memory, deadline and cancellation apply. Virtual and hybrid graphs are
  refused.

## How much of the evidence it finds

Measured on an invented company of 50,000 records and 110,800 relationships, where many records
share words with the questions. The evidence of each question is known by construction. The
defaults were chosen on 30 questions; the tables show 30 others. Those others are not fully
unseen: the results of two earlier settings on them were known before the last choice.

Recall of the evidence in 20 records, in %. In parentheses, questions with all of it found:

| Method | 1 hop | 2 hops | 3 hops | All |
| --- | --- | --- | --- | --- |
| Full-text only | 40 (0) | 28 (0) | 16 (0) | 28 (0) |
| Full-text and direct neighbours of the best 5 | 80 (80) | 37 (0) | 28 (0) | 48 (27) |
| `db.context.query` | 80 (80) | 73 (60) | 48 (0) | 67 (47) |

"Who knows about X?", where the answer is the person linked to most records on the topic. Ten
questions, five people returned for each, in %:

| Method | The right one is first | Among the five |
| --- | --- | --- |
| Full-text only | 0 | 0 |
| Full-text and neighbours of the best 20 | 30 | 100 |
| Full-text and neighbours of the best 20, the most linked first | 100 | 100 |
| `db.context.query` with `labels: ['Person']` | 80 | 100 |

Time of one call on a busy laptop: 15 ms at p50 and 102 ms at p95. Full-text with neighbours
took 9 ms and 56 ms.

Where it does not help:

- **One hop.** Direct neighbours find as much, in less time.
- **The search misses the start.** If no seed is near the evidence, the spread cannot reach it.
  In 6 of the 30 questions it returned no evidence, not even the record the question describes.
- **All the evidence at three hops.** No question of three hops was complete.
- **Counting.** To rank people by how many records they have on a topic, count them in Cypher.

The company is invented and both halves use the same twelve kinds of question, so measure on your
own data too. Vectors were not part of this measurement.

Run it yourself:

```sh
cargo run --release --locked -p brainwire-cypher --example context_query
```
