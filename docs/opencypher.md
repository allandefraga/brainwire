# openCypher conformance

Brainwire runs the [openCypher TCK](https://github.com/opencypher/openCypher/tree/main/tck),
the public conformance suite of the Cypher language, on every change. The result is
recorded scenario by scenario, and a scenario that stops passing fails the build.

```mermaid
flowchart LR
  A["3,897 scenarios<br/>of the TCK"] --> B["a server started<br/>for the run"]
  B --> C{"same as the<br/>recorded list?"}
  C -->|yes| D["build passes"]
  C -->|no| E["build fails and names<br/>each scenario"]
```

## What a scenario can be

| Group | Meaning |
| --- | --- |
| passes | Same rows, same side effects, or the same class of error |
| `unsupported` | Refused with a clear error; nothing is answered |
| `wrong` | Another answer, or another class of error |
| `lenient` | An answer where the TCK asks for a refusal, such as `range(0.0, 3)` |
| `model` | The scenario needs a graph Brainwire does not model |

The list is
[opencypher_tck_known.tsv](../crates/server/tests/opencypher_tck_known.tsv): every scenario
that does not pass, with its group.

The runner declares the labels and relationship types of a scenario before it runs,
because a Brainwire graph is [schema first](online-catalog.md), and gives a label to the nodes a
scenario creates without one, which it takes out of the answers again. A scenario that reads or
changes labels runs as written.

## What the model leaves out

- A node has exactly one label, fixed when it is created: `CREATE ()`, `CREATE (:A:B)` and
  `REMOVE n:A` are refused.
- There is one relationship of a type between two nodes, in each direction. Writing it again
  updates it, so a load can be repeated without duplicates.
- A date or a duration is a value in a query, not in a property: store its ISO text.

## Run it

```sh
git clone https://github.com/opencypher/openCypher.git /tmp/openCypher
git -C /tmp/openCypher checkout 677cbafabb8c3c5eed458fd3b1ec0daec8d67d23
cargo build -p brainwire-server --bin brainwire
python -m pip install neo4j
python crates/server/tests/opencypher_tck.py --binary target/debug/brainwire --tck /tmp/openCypher/tck
```

`--only match` runs the feature files whose path has that text, `--out result.jsonl` keeps the
query, the expected answer and the answer of every scenario, and `--update` records a new
result. The suite is by the openCypher community, under the Apache License 2.0; it is downloaded
for the run and is not part of this repository.
