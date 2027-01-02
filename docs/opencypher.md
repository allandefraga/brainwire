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

The suite runs twice: as Brainwire is, and with `CYPHER strict=true` before the query of each
scenario ([strict mode](local-cypher.md#strict-opencypher)).

| Result | Default | Strict |
| --- | --- | --- |
| passes | 3,813 of 3,897 (97.8%) | 3,840 of 3,897 (98.5%) |
| `unsupported` | 0 | 0 |
| `wrong` | 0 | 0 |
| `lenient` | 27 | 0 |
| `model` | 57 | 57 |

The list is
[opencypher_tck_known.tsv](../crates/server/tests/opencypher_tck_known.tsv): every scenario
that does not pass by default, with its group. The strict run must pass the `lenient` ones and
fail no other.

The runner declares the labels and relationship types of a scenario before it runs,
because a Brainwire graph is [schema first](online-catalog.md), and gives a label to the nodes a
scenario creates without one, which it takes out of the answers again. `MERGE (n)`, which finds any
node, gets that label only where no node of the scenario has another. A scenario that reads
or changes labels runs as written.

50 scenarios call a procedure that they define themselves, as a table of arguments and answers.
A **debug** build of the server reads such tables from a file the runner writes, and calls them
through the same code as every procedure: the arguments and their types, `YIELD`, the names in
scope. A release build has no such file and no user-defined procedures: a
[test](../crates/cypher/tests/call.rs) covers both builds. The two scenarios that name a
procedure nobody has are answered by the server alone.

## What the model leaves out

- A node has exactly one label, fixed when it is created: `CREATE ()`, `CREATE (:A:B)`,
  `SET n:B` and taking away the label a node has are refused. `REMOVE n:B` on a node that is
  not a `B` changes nothing, as in openCypher.
- There is one relationship of a type between two nodes, in each direction. Writing it again
  updates it, so a load can be repeated without duplicates: `MERGE (a)-[:T {name: 'r2'}]->(b)`
  changes the `name` of the `T` that is there. A type with
  [merge keys](temporal-data.md#keyed-relationships) keeps one for each value of the key.

## What else does not pass

Accepted (`lenient`). Each has one possible answer, and that is the answer given;
`CYPHER strict=true` refuses them all:

| Query | Scenarios | What it does here |
| --- | --- | --- |
| `WHERE (n)-[r]->(m)`, with `r` or `m` new | 14 | The same as `EXISTS { (n)-[r]->(m) }`, as in FalkorDB. Check the spelling: a mistyped name matches any node |
| `RETURN (n)-->()` | 2 | True or false. FalkorDB returns a list of paths; for that write `[p = (n)-->() \| p]` |
| `range(0, 3.0)` | 4 | A float with no fraction counts as the integer: JavaScript has no other number |
| `RETURN a.x + 1, a.x + 1 + count(*)` | 3 | `a.x + 1` is a column, so it groups the rows |
| `WITH a.x AS x, min(a.y) AS y ORDER BY sum(a.y)` | 2 | Sorts the groups by an aggregate that is not returned |
| `MERGE (a)-[:T {x: null}]->(b)` | 1 | Writes the `T` without `x`, or takes `x` away: a load can send every column of a row |
| `SET n.list = [{a: 1}]` | 1 | Properties hold maps and lists of maps |

Four scenarios return an offset with seconds, `+02:05:59`. The server sends all of it and the
Python driver 5.28 cuts it to minutes as it reads, so for these the runner compares the bytes on
the wire with those the expected text makes. In a program, `toString()` gives the whole offset.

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
