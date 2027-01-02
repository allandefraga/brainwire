# Run Cypher queries

Choose how to connect before running a query:

| Your task | Use |
| --- | --- |
| Query a running server | A Bolt client such as the [Python helper](python-package.md) |
| Query local database files | `brainwire cypher`, with the server stopped |
| Inspect the running graph | The [connected TUI](connected-status.md), which is read-only |

The local CLI needs exclusive access to its RocksDB directory. On a
[hybrid graph](hybrid-graphs.md) it reads the stored graph only and refuses a
query that names a label or type the stored catalog lacks; run such queries
through the server. For a
runnable server example, start with the [Docker guide](container.md).

## Run a local example

`brainwire cypher` runs the [supported Cypher](#supported-cypher) against an embedded
RocksDB database on this computer. Each successful query commits its writes
atomically; an execution error discards that query's staged graph changes.
Separate command invocations reopen the same directory and see committed data.
This command is separate from the synthetic `shell --demo` interface.

If you already have the CLI installed, use `brainwire` in place of
`./target/debug/brainwire` below. To build from the repository root:

```sh
cargo fetch --locked
cargo build --locked --offline -p brainwire-server --bin brainwire
```

Initialize an isolated example database with the synthetic test ontology and
write a Customer. The small cache budgets below suit this example:

```sh
BRAINWIRE_MEMORY_CACHE=64MiB BRAINWIRE_MEMORY_MEMTABLES=16MiB \
./target/debug/brainwire cypher \
  --database ./data/local-demo \
  --ontology crates/core/tests/fixtures/graph_mapping.json \
  --query "MERGE (c:Customer {entity_id: 'demo-c1'}) SET c.name = 'Ana' RETURN c"
```

Read it in a new process, without applying the ontology again:

```sh
BRAINWIRE_MEMORY_CACHE=64MiB BRAINWIRE_MEMORY_MEMTABLES=16MiB \
./target/debug/brainwire cypher \
  --database ./data/local-demo \
  --query 'MATCH (c:Customer {entity_id: $id}) RETURN c.name AS name' \
  --params '{"id":"demo-c1"}'
```

## Read results and handle errors

The output is JSON with `fields` and `rows`. Scalars, lists and maps use normal
JSON values. A returned node has an explicit envelope with `type: "node"`,
`id`, `label` and `properties`; its properties include the virtual `entity_id`.
The `properties(n)` and `keys(n)` functions expose application node properties,
excluding that virtual identity; wildcard map projection `n{.*}` follows the same
rule. Read `n.entity_id` explicitly, or project `n{.entity_id, .*}`, when the
identity is needed. Whole-node results retain it for identity and client
compatibility. A literal map key or a relationship property named `entity_id`
remains ordinary application data and is preserved. Reserved `acl_*` names,
matched case-insensitively, remain hidden from node and relationship scalar,
property-map, wildcard-map and whole-entity results, including legacy rows.
Errors print a category and explanation, and exit unsuccessfully. JSON integer
parameters must fit signed 64-bit; fractional parameters must be finite.
Nonfinite stored float values cannot be represented in JSON and cause an
output error. Output serialization or a broken output pipe can fail after a
successful write query has already committed.

`--database` names a directory, not a remote database alias. `--config` selects
a TOML configuration; memory settings follow the same defaults, file and
`BRAINWIRE_*` environment precedence as the existing config commands.
`--ontology` explicitly applies a JSON ontology before the query, in a separate
operation: a later query error does not undo the ontology update. RocksDB's
exclusive lock prevents this command from attaching to a directory already
open by another process. Stop that process or choose another local directory.

The ontology is a versioned catalog of labels, property column IDs, edge
signatures and event streams. Reapplying it preserves existing type and column
IDs and appends newly declared columns, so old rows remain decodable. Use
`brainwire db schema NAME --json` to inspect a named database's persisted
catalog while the server is stopped. `identifier_columns` remains a declaration. `indexed_fields` and
`er_fields` create physical equality indexes for string, Boolean and finite numeric
values in `idx`, with a bounded atomic backfill on ontology application.
List and map predicates still scan the label. `entity_id` has its
separate primary-key lookup. `db schema --json` reports whether a legacy
database's scalar index is ready.
Catalog versions track schema revisions. To record events and their time in a
graph, use the [timeline modeling guide](temporal-data.md).

## Bulk parameters from a file

For larger imports, write the same parameter object to JSON and pass
`--params-file`. This avoids the operating system's command-line argument-size
limit and cumbersome shell quoting. It is mutually exclusive with explicit
`--params`; omitting both uses an empty object. The file is read and validated
before opening storage, with the same signed-integer and finite-float checks.

For example, after initializing the ontology above:

```sh
python3 - <<'PYDATA'
import json
from pathlib import Path
path = Path("data/import-params.json")
path.parent.mkdir(parents=True, exist_ok=True)
path.write_text(json.dumps({"rows": [
    {"id": f"bulk-{i}", "name": f"Customer {i}"}
    for i in range(10_000)
]}))
PYDATA

BRAINWIRE_MEMORY_CACHE=64MiB BRAINWIRE_MEMORY_MEMTABLES=16MiB \
./target/debug/brainwire cypher \
  --database ./data/local-demo \
  --params-file ./data/import-params.json \
  --query 'UNWIND $rows AS row MERGE (c:Customer {entity_id: row.id}) SET c.name = row.name RETURN count(*) AS processed'
```

File input still materializes the parameter document. Read-only MATCH/UNWIND
can process intermediate rows incrementally; writes and final JSON output remain
materialized and subject to conservative accounting.

## Parameters from a Bolt driver

A driver sends every Cypher value: null, booleans, integers, floats (NaN and
infinity too), strings, bytes, lists, maps, dates, times with or without an offset,
datetimes with an offset or a named zone, and durations. What a query returns as it
came is equal to what was sent.

- **Bytes** can be returned, compared, sorted and grouped. They cannot be stored in a
  property: store them as text, for example Base64.
- **Points** are refused, because a point has no type here. Send the coordinates as
  numbers.
- **Nesting.** A request holds lists and maps up to 400 levels deep, two of them its
  own. A deeper one fails that query and the session goes on. A property holds up to
  64 levels.

## Supported Cypher

The clauses and functions below describe the current implementation. The fixed differential test suite covers synthetic query shapes; an older
passing run does not prove compatibility for a new binary or every query shape.
Test the queries your application uses.
Unsupported forms return an error.

**Clauses.** `MATCH`, `OPTIONAL MATCH`, `WHERE`, `WITH` (`DISTINCT`, `WHERE`,
`ORDER BY`, `SKIP`, `LIMIT`, aggregation mid-query), `RETURN` (same options,
plus `*`), `UNWIND`, `UNION` / `UNION ALL` (the two cannot be mixed in one
query), `CREATE`, `MERGE ... ON CREATE SET / ON MATCH SET`, `SET`
(`n.p = v`, `n += map`, `n = map`, `n:Label`), `REMOVE`, `DELETE`,
`DETACH DELETE` (nodes, relationships, paths), `CALL ... YIELD ... WHERE`, and
`CREATE INDEX` / `DROP INDEX` (mapped to catalog procedures).

`SHOW INDEXES` lists every index, full-text and vector ones included, with the
columns `name`, `state`, `entityType`, `labelsOrTypes`, `properties`, `type`,
`populationPercent`, `options`, `documents` and `truncatedDocuments`. States use
Brainwire's own readiness values.

```cypher
SHOW INDEXES
SHOW FULLTEXT INDEXES                       // or RANGE, VECTOR; INDEX works too
SHOW INDEXES WHERE type = 'VECTOR'
SHOW INDEXES YIELD labelsOrTypes, properties
WHERE $label IN labelsOrTypes RETURN properties
```

`CALL db.showIndexes()` answers the same. `SHOW CONSTRAINTS` takes the same clauses
and has Neo4j's columns; it has no rows, because constraints cannot be declared.
`RETURN` needs a `YIELD` before it, and nothing else can follow. Other `SHOW` commands are not supported.

**Patterns.** Several hops in one pattern, comma-separated patterns, variable
length `*`, `*n`, `*n..m` (bound 64), untyped relationships `-[r]->`,
alternative types `[:A|B]`, undirected `-[r]-`, unlabeled `MATCH (n)`,
relationship property maps, named paths `p = (...)`, and relationship
uniqueness within one `MATCH`. Naming a type twice, or a type that is not
declared, changes nothing. Pattern predicates such as `(a)-[r:A|B]->(b)` and
`exists(pattern)` work where an expression does and answer as `EXISTS { }` does:
a variable of the row keeps its value (also a relationship), a null one matches
nothing, and a name with no value matches anything. `(a)-[r]-(b)` is always a
pattern, never a subtraction.

**`SKIP` and `LIMIT`** take any expression over constants and parameters, `CASE`
and list expressions included. It is computed once, before the first row. A row
variable, an aggregate, a pattern or a subquery there is an error.

**Aggregates inside an expression.** `[x IN collect(p.name) | toUpper(x)]`,
`reduce(s = 0, x IN collect(p.n) | s + x)` and `any(x IN collect(p.n) WHERE x > 1)`
work, with grouping keys beside them. Next to an aggregate only grouping keys and
the loop variable can be read; anything else is an error. The body of the list
expression cannot hold an aggregate.

**Expressions.** `CASE`, list comprehensions, `any/all/none/single`, `reduce`,
map projection, list indexing and slicing, `+ - * / % ^` on numbers, strings
and lists, `STARTS WITH`, `ENDS WITH`, `CONTAINS`, `IN`, `XOR`, `n:Label`,
`IS [NOT] NULL`, parameters and three-valued logic.
`IS NULL`, `IN`, the text operators and `=~` are read before `=`, `<>`, `<` and `>`:
`a = b IN c` is `a = (b IN c)`. Against a number, NaN gives `true` for `<>` and
`false` for every other comparison.

**Subqueries.** A subquery runs once per row and reads that row's variables.

```cypher
MATCH (a:Page) WHERE EXISTS { (a)-[:LINK]->(b) WHERE b.score > 1 } RETURN a
MATCH (a:Page) RETURN a, COUNT { (a)-[:LINK]->() } AS links
MATCH (a:Page) RETURN COLLECT { MATCH (a)-[:LINK]->(b) RETURN b ORDER BY b.score } AS l
MATCH (a:Page) RETURN [p = (a)-[:LINK]->(b) WHERE b.score > 1 | b.title] AS titles
MATCH (a:Page) CALL { WITH a MATCH (a)-[:LINK]->(b) RETURN count(b) AS n } RETURN a, n
MATCH (a:Page) CALL (a) { MATCH (a)-[:LINK]->(b) RETURN b LIMIT 3 } RETURN a, b
```

- `EXISTS { }`, `COUNT { }` and `COLLECT { }` take a pattern with an optional
  `MATCH` and `WHERE` (not `COLLECT`), or whole read clauses with `UNION`. They
  work where an expression does, except in `SKIP`, `LIMIT` and procedure
  arguments. `EXISTS` stops at the first row. All outer variables are visible.
- `CALL { }` sees only what its first `WITH` names, which can only name
  variables; `CALL (a, b) { }` and `CALL (*) { }` import without a `WITH`. It
  ends with `RETURN`, under names the outer query does not use, and an outer
  row for which it returns no row is dropped. It may also end with a write:
  then it returns nothing and every outer row goes on, once.
- `CALL { }` also takes writes and the procedures that only read, such as a vector
  search for each row. `EXISTS`, `COUNT` and `COLLECT` take neither. Subqueries nest
  8 deep.
- A subquery or pattern beside an aggregate in the same expression can only read
  variables that are grouping keys: compute it in a `WITH` first. Inside an
  aggregate it can read any.
- The memory limit, the deadline and the reader's permissions apply inside.

**Writes for each row.** A `CALL { }` that writes runs row by row, and each run reads what
the ones before it wrote. `FOREACH` does the same for each element of a list, and also
serves to write on a condition:

```cypher
MATCH (a:Page) CALL { WITH a MERGE (s:Site {entity_id: a.site}) MERGE (a)-[:ON]->(s) }
MATCH p = (:Page {entity_id: 'p1'})-[:LINK*1..3]->(:Page {entity_id: 'p9'})
FOREACH (n IN nodes(p) | SET n.seen = true)
MATCH (a:Page) FOREACH (_ IN CASE WHEN a.score > 9 THEN [1] ELSE [] END | SET a.top = true)
```

**`SET` reads before it writes.** The items of one `SET` all see the values from before it, so
`SET a.i = b.i, b.i = a.i` swaps them; Neo4j applies the items one after the other. For that
order, write two `SET` clauses. An expression of constants that always fails, such as `1/0`, is
an error also when the query has no rows.

`FOREACH` takes `CREATE`, `MERGE`, `SET`, `REMOVE`, `DELETE` and `FOREACH`. What it binds
stays inside, and its variable needs a name of its own. An empty list or null writes nothing.

**Large changes in batches.** One transaction holds everything it changes in memory until
its commit, so a change to millions of nodes does not fit in one. `IN TRANSACTIONS` commits
it in parts:

```cypher
MATCH (a:Page) WHERE a.score < 1
CALL { WITH a DETACH DELETE a } IN TRANSACTIONS OF 5000 ROWS
```

```mermaid
flowchart LR
  A["rows of the query<br/>read from one snapshot"] --> B["batch 1<br/>5000 rows"] --> C[(commit)]
  A --> D["batch 2<br/>5000 rows"] --> E[(commit)]
  A --> F["..."]
  C -.->|then| D
```

- Without `OF n ROWS` a batch has 1,000 rows. The number is a literal or a parameter.
- A login that is changed or removed in the middle does not stop it: the batches left are
  committed (see [bolt-auth.md](bolt-auth.md#change-logins-while-the-server-runs)).
- **What was committed stays**, also when a later batch fails or the query times out. Write
  the query so that it can run again: `MERGE`, or a `WHERE` that skips what is done.
- `ON ERROR FAIL`, the default, stops the query with the error. `ON ERROR CONTINUE` undoes that
  batch and goes on; `ON ERROR BREAK` starts no other. The rows of a batch that failed or never
  began have null for what the subquery returns.
- `REPORT STATUS AS s`, with `CONTINUE` or `BREAK`, gives each row a map: `started`, `committed`,
  `transactionId` and `errorMessage`.
- The server's query timeout (30 s) counts for each batch. A timeout the client asks for counts
  for the whole query.
- A batch that meets another writer runs again by itself, up to ten times.
- Indexes can be created and dropped, and labels, relationship types and properties added, while
  it runs: the next batch goes on with them. Without an index it was using, each row reads the whole
  label, so drop that one afterwards. Any other schema change stops it, with what was committed.
- The clauses after it read every batch.
- Send it as a query of its own (`session.run` in the drivers). It is refused in an explicit
  transaction, including `execute_query` and `execute_write`, inside another subquery or a
  `UNION`, after a write in the same query, on cluster graphs and for restricted readers.

**Shortest paths.** `shortestPath((a)-[:LINK*..5]->(b))` is the path with the
fewest relationships, or null; `allShortestPaths(...)` is every path of that
length. Both work in an expression, where both nodes are bound first, and as
`MATCH p = shortestPath(...)`. They take one relationship, in any direction,
with optional types, properties and upper bound. The lower bound is 0 or 1. A
node has no path to itself, except the empty one with `*0..`. A `WHERE` on the
path of `MATCH p = shortestPath(...)` is refused, because it would test one path
and not look for another: use `WITH p WHERE ...`. With `allShortestPaths` it
filters the paths found.

**Functions.** `id`, `elementId`, `labels`, `type`, `properties`, `keys`,
`startNode`, `endNode`, `nodes`, `relationships`, `length`, `size`,
`coalesce`, `head`, `last`, `tail`, `range`, `reverse`, `exists`, `isEmpty`,
`valueType`, `timestamp`, `rand`, `pi`, `e`; conversions `toString`,
`toInteger`, `toFloat`, `toBoolean` and the `...OrNull` forms; strings
`toLower`, `toUpper`, `trim`, `ltrim`, `rtrim`, `replace`, `substring`,
`left`, `right`, `split`; math `abs`, `ceil`, `floor`, `round`, `sqrt`,
`sign`, `exp`, `log`, `log10`.

`toBooleanList`, `toIntegerList` and `toFloatList` convert each list item using
the corresponding `...OrNull` conversion. Unconvertible values become `null`;
a `null` list returns `null`, and a non-list argument is an error. These are
list conversions; for embeddings see [vector search](vectors.md).

`toBooleanOrNull` accepts booleans, strings and integers; unsupported value types
and invalid strings return `null`. `toBoolean` retains its stricter type errors.

`toInteger` accepts finite float inputs in the signed 64-bit range. Decimal
strings near the range boundaries retain more restrictive legacy parsing;
exact decimal conversion is not supported. Spaces around the number are ignored,
where Neo4j returns null. `valueType` of a list is always `LIST<ANY> NOT NULL`.

`round(value[, precision])` returns a float and propagates null from either
argument. With omitted or zero precision, ties round toward positive infinity:
`round(-2.5) = -2.0`. With positive precision, ties round away from zero:
`round(-1.25, 1) = -1.3`. Precision accepts an integer or an integral float in
`0..=2147483647`; invalid precision fails rather than wrapping. High precision
preserves a value when rounding cannot change its binary float representation.
NaN and infinity parameters remain unchanged. Decimal rounding still uses binary
floating-point arithmetic, so this is not exact decimal arithmetic or financial
rounding. The three-argument rounding-mode form is not supported. The zero and positive precision cases intentionally use different tie rules.

**Regular expressions.** `text =~ pattern` matches the whole string using a
bounded Rust regex subset. Pass patterns as parameters. Java-specific
lookaround and backreferences are unsupported. See the [regex
contract](cypher-regex.md) for flags, memory, errors and performance limits.

**Dates and times.** `date`, `localtime`, `time`, `localdatetime`, `datetime` and
`duration` build values from ISO 8601 text, from a map of components, or from
another value. A property holds them as they are:

```cypher
MERGE (c:Contract {entity_id: 'c-1'}) SET c.ends_at = date('2027-01-31')

MATCH (c:Contract)
WHERE c.ends_at >= date() AND c.ends_at < date() + duration('P30D')
RETURN c.name, duration.inDays(date(), c.ends_at).days AS days_left
ORDER BY days_left
```

- Text: `date('2026-01-10')`; a datetime text gives its date part, with `T` or a
  space in the middle. `datetime(...)` without an offset is UTC; `time(...)` is a time
  of day with an offset, `time('21:40:32+01:00')`, and `Z` when there is none. Text that
  is not a date is an error, `null` gives `null`.
- Maps: `date({year: 2026, month: 2})`, also by `week`/`dayOfWeek`,
  `quarter`/`dayOfQuarter` or `ordinalDay`; `datetime({date: d, hour: 5, timezone:
  '-03:00'})`; `datetime({epochMillis: n})`, `datetime.fromEpoch(s, ns)`,
  `datetime.fromEpochMillis(ms)`; `duration({days: 1.5, hours: 2})`.
- Now: without an argument, or as `date.transaction()` and `date.statement()`, every
  call in one query sees the same instant, in UTC (pass an offset or a time zone name
  for another clock: `date({timezone: 'America/Sao_Paulo'})`,
  `datetime.transaction('America/Sao_Paulo')`). `date.realtime()` reads the clock each
  time.
- Time zones: an offset (`+01:00`, `-03:00`, `Z`) or a name of the IANA database
  (`America/Sao_Paulo`, spelled exactly), in the `timezone` of a map, in the argument
  of the now forms and of `truncate`, and in datetime text,
  `datetime('2026-01-10T10:00:00[America/Sao_Paulo]')` or with the offset,
  `...-03:00[America/Sao_Paulo]`. A datetime with a named zone keeps it: it prints
  `2026-01-10T10:00:00-03:00[America/Sao_Paulo]`, `.timezone` is the name (the offset
  for a fixed one) and `.offset` is the offset in force. Where the clock skips an
  hour a reading moves forward by the gap; where it shows an hour twice the earlier
  offset is taken, unless the text gives the other. Adding months or days moves the
  clock of the zone, adding hours or less moves the instant, and the offset follows.
  A zone that does not exist is an error. A `time` takes an offset only; a named zone
  there gives the offset in force now.
- Components: `.year .quarter .month .week .weekYear .day .dayOfWeek .dayOfQuarter
  .ordinalDay .hour .minute .second .millisecond .microsecond .nanosecond .timezone
  .offset .offsetMinutes .offsetSeconds .epochSeconds .epochMillis` (the last two on a
  datetime). A duration has totals per group (`.months`, `.days`,
  `.hours`, `.minutes`, `.seconds`) and remainders (`.monthsOfYear`,
  `.minutesOfHour`, `.secondsOfMinute`). An unknown component is an error.
- Arithmetic: value ± duration, duration ± duration, duration `*` or `/` number.
  Adding months stops at the end of the month: 31 January plus `P1M` is 28 February.
  Two dates do not subtract: use `duration.between(from, to)`, `duration.inMonths`,
  `duration.inDays` or `duration.inSeconds`.
- `date.truncate('month', d)`, and the same for the other three types, from
  `millennium` to `microsecond`; a third argument sets the finer components.
- Values of one type compare and sort in time order; across types `=` is
  `false`, `<>` is `true`, and `<` or `>` is `null`. Datetimes and times compare by instant,
  then by offset (and a datetime then by zone), so `time('10:00+01:00') = time('09:00Z')`
  is `false`. Durations are only equal or
  not (`P1M` has no fixed number of days); `ORDER BY`, `min` and `max` use their mean
  length.
- Drivers receive and send native values (`neo4j.time.Date` in Python; a datetime with
  a named zone travels as a zoned datetime, a time as a time with an offset). The CLI's
  JSON prints ISO text.

**Stored dates, times and durations.** A property of a node or a relationship takes any of
the six types, also inside a list or a map, and gives back the same value to the nanosecond.
An [index](indexes.md) on it serves `=`, `IN` and, except for durations, `<`, `<=`, `>` and
`>=`.

- A datetime keeps its instant and its zone, the zone by name. When the rules of a zone
  change, a newer server shows the same instant with the new offset. If a release lacks the
  zone, the value still reads, with its name and the offset it was written with; only
  adding to it or truncating it is an error.
- ISO text is another value: `c.ends_at = '2027-01-31'` is `false` for a stored date, and
  `<` between the two is `null`. Keep one form per property. To convert text already in
  the graph: `MATCH (c:Contract) SET c.ends_at = date(c.ends_at)`, which reads a date as
  well as text, so it can run twice.
- `entity_id`, the keys of a relationship and the `acl_*` properties stay text. A
  [declared property type](typed-properties.md) has no date type: leave the property
  undeclared. A [virtual graph](virtual-graphs.md) refuses a temporal value in a query.
- An older server cannot read them and refuses to open the store, see
  [durability](durability.md#rocksdb-in-one-picture).

Years go from -999999999 to 999999999, as in Neo4j. Text of a year before 0000 or after 9999
has a sign, and a `-` after the year: `date('-0044-03-15')`, `date('+12026-01-01')`. The Python
driver has no such dates and fails to read one: return `toString(d)`. The zone data (IANA 2026f) is inside the server; for years
before the zones were set, a zone follows the clock of the zone it is linked to in that
release (`Europe/Stockholm` before 1900 reads as Berlin). Not supported: `sum` and `avg`
of durations.

**Aggregates.** `count`, `sum`, `avg`, `min`, `max`, `collect`, `stdev`,
`stdevp`, `percentileCont`, `percentileDisc`, with `DISTINCT` and grouping.
`percentileDisc` retains the selected numeric input, including large integers;
its retained values count against the query budget, so large aggregates may be
refused. With `DISTINCT`, numerically equal integer and float inputs share a key
and the first representative is kept. `stdev` and `stdevp` of no value are null,
and of one value 0.

**Conditional value.** `nullIf(a, b)` returns `null` when the two values are
equal; otherwise it returns `a`. Comparisons that evaluate to unknown, such as
`nullIf(1, null)`, return the first value.

**Procedures.** `db.labels`, `db.relationshipTypes`, `db.propertyKeys`,
`dbms.components`, `db.schema`, `db.indexes`, `db.commitState`,
`db.checkpoint`, `db.memory`, `db.storage`, `db.counts`, `db.setNodeAcl(s)`, `db.nodeAcls`, `db.assertNodeState`,
the catalog calls `db.createLabel` and `db.createRelationshipType`
([online catalog](online-catalog.md)), `db.createIndex` and `db.dropIndex` (what
`CREATE INDEX` and `DROP INDEX` run), the load calls `db.bulk.*` ([bulk load](online-bulk-load.md)),
the online administration calls `dbms.vgraph.*`, `db.hybrid.*` and
`dbms.housekeeping.*` (see [hybrid graphs](hybrid-graphs.md#online-administration)
and [housekeeping](guides/housekeeping.md)), `graph.project`, `graph.degree`, `graph.pagerank`, `graph.wcc`, `graph.scc`,
`graph.reachable`, `graph.shortestPath`, `graph.distances`, `knowledge.rank`,
[`db.context.query`](context-query.md) and the
[FalkorDB-named calls](#falkordb-procedure-names). See
[sparse analytics](sparse-analytics.md) and
[explainable knowledge ranking](knowledge-ranking.md).

A call on its own may leave out the parentheses: `db.createLabel`,
`db.index.vector.queryNodes`, `db.idx.vector.queryNodes` and `db.idx.fulltext.queryNodes` then
take their arguments from the parameters of the same names (`$newLabel`; `$indexName`,
`$numberOfNearestNeighbours`, `$query`; `$label`, `$attribute`, `$k`, `$query`). Inside a larger
query the arguments are written.

`CALL db.assertNodeState($label, $entity_id, $expected)` checks a node's
bounded scalar properties and adds a transaction dependency. Use it in the
**same explicit standalone write transaction** as the protected mutations.
If the node changes before commit, the transaction conflicts and rolls back.
Missing nodes and mismatched fields return a generic precondition error. A
null expected value matches an absent property. The call requires unrestricted
graph-write access; identified or replicated transactions are not supported.
An autocommit call only guards itself, not a later write. This is not a lock or
a guarantee against writers that do not participate in the protocol.

**Returned values.** Nodes, relationships, paths and lists or maps of them are
returned as Bolt Node, Relationship and Path structures (JSON envelopes with
`type` in the CLI). Relationship variables read properties
(`r.weight`, missing is null) and can be deleted with `DELETE r`.

**Identity rules.**

- A node has exactly one label, fixed at creation. Writes (`CREATE`, `MERGE`)
  need a label; reads may omit it.
- `MERGE` without `entity_id` uses every node of the label that has the
  properties given, and creates one when there is none. Finding them costs an
  index lookup when a property is [indexed](indexes.md) and a scan of the label
  otherwise, so a load should give an `entity_id`. In a longer pattern each node
  is found on its own. A property that is null is refused: nothing equals null.
  `CREATE` without `entity_id` generates one.

**Not supported.** `LOAD CSV`, spatial types other than latitude and longitude points,
`CALL { } IN n CONCURRENT TRANSACTIONS`, and in a subquery the procedures that change
the graph, its schema or its access. On a hybrid graph, a subquery,
a pattern comprehension or a shortest path that can read a virtual label is refused,
and so is one inside a `MATCH` that reads a virtual label.
For indexed ranges, see [node indexes](indexes.md) and
[relationship indexes](relationship-property-indexes.md).

Update a matched relationship with `SET r.property = value`, merge properties
with `SET r += map`, or replace properties with `SET r = map`. A replacement
for a keyed relationship must preserve its immutable key fields. `DELETE r`
removes the matched relationship, preserves endpoint nodes and respects graph
write authorization.
An ontology can opt a new relationship type into immutable merge keys; see
[keyed relationships](temporal-data.md#keyed-relationships) for the supported
semantics, migration and mixed-version restrictions.

Some read pipelines process intermediate rows incrementally; writes and the
final result remain materialized. Over Bolt, a read that returns nodes,
relationships or paths keeps them as handles and materializes their properties
one PULL page at a time ([design](design/bolt-result-streaming.md)); the row set
itself is still computed before RUN answers. This is not demand-driven Bolt
execution for every query. `memory.query` enforces conservative accounting rather than a
hard RSS ceiling. The [connected TUI](connected-status.md) shows ontology,
query memory, indexes and a bounded neighborhood. The Bolt server
uses the same executor and store.

The CLI uses configured `memory.query` as a [conservative allocation guard](query-allocation-guards.md).
An exceeded guard fails atomically. `LIMIT` stops read pipelines early.
`server.query_timeout_ms` sets a cooperative execution deadline, including
rollback on expiry. A mistake is a client error, with the code Neo4j gives it
(`Neo.ClientError.Statement.` and the name below); storage and IO failures stay
database errors.

| Code | Mistake |
| --- | --- |
| `SyntaxError` | The text is wrong whatever the data: an unknown variable, a name bound twice, `RETURN 1 AND true`, a negative `LIMIT`, an unsupported construct |
| `TypeError` | A value of a type the operator or function does not take, found while reading rows |
| `ArgumentError` | A value out of range, such as a zero step in `range()` |
| `ArithmeticError` | Integer overflow or division by zero |
| `EntityNotFound` | A property of a node this query deleted |
| `SemanticError` | The rest: reserved properties, bad signatures, ACL validation, bad element ids |

A read pattern using an undeclared node label or relationship type produces no
matches. `OPTIONAL MATCH` preserves the input row with nulls for newly introduced
bindings; a zero-hop variable-length path can still match its starting node.
Schema validation remains strict for writes.

**Paths under a restricted reader.** A variable-length pattern, `shortestPath`,
`allShortestPaths`, `graph.reachable` and `graph.shortestPath` judge every node and
every relationship on the path with the reader's permissions, so a path never runs
through something the reader cannot see. The shortest path is the shortest one the
reader can see. A subquery counts, collects and tests only what the reader can see.

## FalkorDB procedure names

These run FalkorDB's `algo.*` calls and a few catalog calls with the same names,
arguments and `YIELD` columns. Names are case-insensitive. All are read-only and a
reader can call them; they follow the [reader's visibility](#supported-cypher): a node or
relationship the reader cannot see is not loaded, counted or hinted at, and a path
or component never crosses one. They may follow a `MATCH` and take its variables
(`MATCH (a:Person {entity_id: 'x'}) CALL algo.BFS(a, 2, null) YIELD nodes, edges ...`),
and run once per row. Later clauses may write what they return
(`CALL algo.WCC() YIELD node, componentId SET node.component = componentId`).

```cypher
CALL algo.pageRank('Page', 'LINK') YIELD node, score RETURN node.title, score ORDER BY score DESC LIMIT 5
```

```mermaid
flowchart LR
  Q[CALL algo.X] --> V{visible node / edge?}
  V -- no --> S[skipped, never counted]
  V -- yes --> N[small in-memory network]
  N --> A[algorithm] --> R[rows]
```

| Call | Arguments | Yields |
| --- | --- | --- |
| `algo.pageRank(label, type)` | a label and a type, or `null` for all | `node, score` |
| `algo.BFS(start, maxDepth, type)` | a node, depth (`0` or `-1` = no limit), a type or `null` | `nodes, edges` |
| `algo.SPpaths({...})` | `sourceNode, targetNode, relTypes, weightProp, costProp, maxCost, maxLen, relDirection, pathCount` | `path, pathWeight, pathCost` |
| `algo.SSpaths({...})` | as above, without `targetNode` | `path, pathWeight, pathCost` |
| `algo.WCC({...})` | `nodeLabels, relationshipTypes` | `node, componentId` |
| `algo.labelPropagation({...})` | the same, plus `maxIterations` (10) | `node, communityId` |
| `algo.betweenness({...})` | the same, plus `samplingSize` (32), `samplingSeed` | `node, score` |
| `algo.HarmonicCentrality({...})` | `nodeLabels, relationshipTypes` | `node, score, reachable` |
| `algo.MSF({...})` | the same, plus `objective`, `weightAttribute` | `edges, nodes` (one row per tree) |
| `algo.maxFlow({...})` | `sourceNodes, targetNodes, relationshipTypes` (one), `capacityProperty` (`capacity`), `nodeLabels` | `nodes, edges, edgeFlows, maxFlow` |
| `algo.louvain({...})` and others | see [graph-algorithms.md](graph-algorithms.md) | |
| `db.constraints()` | none | `type, label, properties, entitytype, status` (no rows: there are no constraints) |
| `db.meta.stats()` | none | `labels, relTypes, relCount, nodeCount, labelCount, relTypeCount, propertyKeyCount` |
| `dbms.procedures()`, `dbms.functions()` | none | `name, mode` / `name` |
| `db.idx.fulltext.queryNodes(label, query)` | a label with one full-text index | `node, score` |
| `db.idx.vector.queryNodes(label, property, k, vector)` | a [vector index](vectors.md) | `node, score` (a distance) |

Path searches return simple paths by increasing weight. `pathCount` is how many (default 1);
`0` means every path of the lightest weight. With `pathCount: 1` each node is expanded once,
unless a `maxCost`, or a `maxLen` with a weight, is set; more paths can take far longer. The weight is `weightProp` summed, or the
number of relationships; `maxCost` bounds the sum of `costProp`.

**Size.** The visible nodes and relationships are loaded into memory first, charged to the
query memory budget as they load, with the deadline checked: a graph that does not fit is
refused with a message, and the server keeps running. `maxNodes` and `maxRelationships` in the
config map (both are Brainwire additions) set a lower ceiling than the built-in 10 million nodes
and 1 billion relationships. Restrict with `nodeLabels` and `relationshipTypes` to use less.
BFS and the path searches load only what they reach. After a `MATCH`, whole-graph
calls load the graph once while the labels, types and limits stay the same and the memory
budget has room to keep it, but the algorithm still runs for each row: call them first or once.

**Differences from FalkorDB.**
- `keys(n)`, `properties(n)` and `n{.*}` leave out the node's identity: ask for
  `n.entity_id`, or `n{.entity_id, .*}`. FalkorDB includes it.
- `componentId` and `communityId` are `id()` of the first node of the group, not
  FalkorDB's own internal id. Group membership is the same.
- `labelPropagation` is the synchronous one, so a pair of nodes can swap labels each
  round, as in FalkorDB. `betweenness` sampling is unscaled, as in FalkorDB, but the random
  choice of sources differs; without sampling the scores are the same.
- `algo.HarmonicCentrality` is exact; FalkorDB estimates it (about 0.2% off) and
  is refused here above 400 million steps (nodes times nodes plus relationships).
- Ties between equal paths, and which edges an unweighted `algo.MSF` picks, may come out
  in another order.
- `edgeFlows` are floats and `maxFlow` an integer when whole, as FalkorDB's.
- A relationship that lacks the numeric property a call needs is an error, never a zero.
- `db.constraints` has no rows. `db.propertyKeys` still lists declared columns only: an
  undeclared property is stored in the row, and finding its name would scan the graph.
- Not available: `db.idx.fulltext.createNodeIndex`
  and `drop` (use `CREATE FULLTEXT INDEX`), and any `algo.*` on a [virtual graph](hybrid-graphs.md).

## How queries are planned

Each pattern starts from its cheapest node (the anchor), then expands:

1. a variable already bound earlier in the query;
2. `id(n)` / `elementId(n)` equality;
3. `entity_id` equality or `IN` (primary-key lookups), then an `entity_id`
   range or `STARTS WITH`;
4. an indexed property with `=`, `IN`, a range or `STARTS WITH`;
5. a label scan.

Patterns separated by commas in one `MATCH` are not matched in written order. The next one is
the pattern with the cheapest start, counting the variables the ones before it bound, so a
node named by its key comes first and a pattern joined to it before another scan.

Unless a node is found by its key, a reader without restrictions also gets a choice by size: the
stored counts of nodes per label and relationships per type tell how much each start would
read. Another start is taken when it is clearly cheaper and the query is not a small one. The
plan of a restricted reader does not use the counts, since they include what is hidden from it.

`WHERE` conjuncts run right after the step that binds their variables; one that holds
a pattern waits for the hops that only join two known nodes.
A label scan expanded in one direction streams the adjacency column family
without reading the nodes, and property reads decode one field instead of the
whole row. When many rows go on from the same node, what the rest of the pattern finds from it
is kept for the query and not read again, and a node that sorts after a full
`ORDER BY ... LIMIT` page is left out before its row is made. `ORDER BY n.entity_id [WHERE n.entity_id > $after] LIMIT k` walks
the primary key in order and stops after `k` rows. A label scan of at least
50,000 nodes that ends in an aggregation, `ORDER BY ... LIMIT` or the final
`RETURN` is split across up to eight worker threads; results keep the
sequential order, and a visibility-restricted transaction filters each worker's
share with its policy. A visibility that hides nothing (`allow_all` without
`deny_all` or knowledge grants) runs ordinary read pipelines on the unrestricted
path. Procedure calls retain the policy so private ACL metadata and physical scan
counters stay protected; all visibility transactions remain read-only. `DISTINCT`
aggregates and cursor pages stay sequential. `UNWIND ... MERGE (n {entity_id: ...}) SET ...`
is fused into one node write per row when no value reads `n`.

### Writing fast queries

- Look nodes up by `entity_id`, or by an indexed property declared in the
  ontology (`indexed_fields`). An unindexed property predicate scans the label.
- Page with a cursor on the primary key, not `SKIP`:

  ```cypher
  MATCH (n:Customer) WHERE n.entity_id > $after
  RETURN n.entity_id, n.name ORDER BY n.entity_id LIMIT 1000
  ```

  Pass the last `entity_id` of each page as `$after`.
- Batch writes with `UNWIND $rows AS row MERGE (n:Label {entity_id: row.id})
  SET n.a = row.a`. Start with small batches, measure their memory/latency and
  increase only within the configured query budget.
- Change or delete many nodes with [`CALL { } IN TRANSACTIONS`](#supported-cypher): one
  transaction must hold its whole change in memory.
- Filter early and anchor on the most selective node; a bound or
  `entity_id`-keyed node makes every later hop a seek.

## List and text size

```cypher
RETURN size([1, null, 3]) AS items, size('é🧠') AS characters
```

Returns `3` and `2`. `size(null)` returns null, including missing properties.
Strings count Unicode code points, not bytes or displayed grapheme clusters;
`size('é')` is `2` for the decomposed accent.

```cypher
MATCH (c:Customer) WHERE size(c.name) > 3 RETURN c.entity_id, size(c.name)
```

Exactly one argument is required. Numbers, maps, booleans and node values are
rejected. Lists can hold document chunks or vector components, but `size()`
does not compare vectors; see [vector search](vectors.md). It also works in UNWIND,
SET, `count(size(...))` and `size(collect(DISTINCT x))`. A pattern has no size:
write `COUNT { (c)-[:OWNS]->() }`.

The [Python/Bolt integration check](../benchmarks/archive/2026-10-08-size/python_bolt.py)
starts a disposable local server, verifies parameter sizes and a persisted SET,
and shuts down in `finally`. Build `brainwire-server`, then run
`.venv-brainwire/bin/python benchmarks/archive/2026-10-08-size/python_bolt.py`.

## Typed neighborhood reads

Outgoing and incoming typed hops seek the existing RocksDB adjacency key prefix
for the start node **and relationship type**, rather than visiting every edge
of that node and discarding other types. For example:

```cypher
MATCH (c:Customer {entity_id:$id})-[:WORKS_AT]->(company:Company)
RETURN company.entity_id
```

This is automatic in embedded queries and the Python/Bolt server, including
the eager matching path used by writes. It needs no additional index declaration
or storage migration. Snapshot visibility, pending transaction changes and
selected-edge order are preserved. `DETACH DELETE` still examines every type
and retains its existing conflict checks.

The gain depends on how many unrelated edges the start node has. This does not
change CSR projection or PageRank execution. See the
[mixed-type hub measurements](benchmarks/2026-10-06-typed-adjacency.md)
for the synthetic workload, raw samples and reproduction commands.

## String normalization

`toLower(expr)` and `toUpper(expr)` each accept exactly one string or null.
Function names are case-insensitive; numeric, Boolean, list, map and node inputs
raise an error rather than being coerced. Missing properties return null.
They compose with `coalesce`, `size`, predicates, SET and top-level `count`:

```cypher
RETURN toLower('OPEN') AS status, toUpper('straße') AS title
MATCH (c:Customer {entity_id:$id}) SET c.email=toLower(c.email)
MATCH (c:Customer {email:$normalized_email}) RETURN c.entity_id
```

The example returns `open` and `STRASSE`. Indexed SET removes the old equality
entry and writes the new value atomically; failure in a later row rolls back the
whole query/transaction. A predicate such as `WHERE toLower(c.email)=$email` does
not gain an equality seek from this function: normalize before writing and use
a plain indexed property predicate when possible.

Brainwire uses Rust whole-string Unicode casing, independent of locale. Unicode
expansion can change length (`toUpper('ß')` is `SS`), and whole-string lowercasing
preserves contextual Greek final sigma. It is not grapheme normalization,
case-insensitive collation or a promise of exact casing compatibility with every
JVM Unicode version. Null inputs propagate; non-string values are rejected.

Before conversion the existing budget/shared query pool reserves a deliberately
conservative allowance: 24 times input UTF-8 bytes plus value overhead. Total query
accounting also includes input/output and validation-time evaluations; it is not
simply one 24-times charge. Long strings can therefore be rejected despite lower
actual allocation. A measured normalization workload hitting this guard is the
trigger to refine it. Cooperative deadlines are checked before/after conversion;
one standard-library conversion can overshoot the deadline. No hard RSS or
immediate-cancellation guarantee is added.

## More functions, chained comparisons, label alternatives

**Chained comparisons.** `20 < p.x < 36` means `20 < p.x AND p.x < 36`. Any mix of
`= <> < <= > >=` works, and each value is computed once, so a middle value can be
`rand()` or a `COUNT { ... }`.

> **Behaviour change.** A chain used to be read from the left, as `(20 < p.x) < 36`.
> Results can change: `0 = (0) = 0` was `false` (`true = 0`) and is now `true`.
> Write the parentheses to get the old reading. On a virtual graph, a chain with a
> computed middle (`1 < v.x + 1 < 9`) is refused; write it as two comparisons.

**Label alternatives.** `MATCH (n:Person|Company)` matches a node with either
label. Pattern comprehensions take them too: `[(p)--(x:Person|Company) | x.name]`.
`CREATE` and `MERGE` refuse them. A node has one label.

**Names.** Function names are not case sensitive. Dotted names such as
`string.join` work. `pi()`, `e()` and `rand()` work.

| Group | Functions |
|---|---|
| Text | `string.join(list[, sep])`, `string.matchRegEx(text, re)` (all matches, each a list: whole match, then groups), `string.replaceRegEx(text, re, with)` (replaces every match; `with` is literal), `toStringList`, `btrim(text[, chars])`, `char_length`, `character_length`, `a \|\| b` (text only), `intern` |
| Lists | `list.sort(l[, ascending])`, `list.dedup`, `list.remove(l, index[, count])`, `list.insert(l, index, value[, allowDuplicates])`, `list.insertListElements(l, values, index[, allowDuplicates])`. A negative index counts from the end; out of range changes nothing. |
| Math | `pow`, `sin`, `cos`, `tan`, `cot`, `asin`, `acos`, `atan`, `atan2`, `degrees`, `radians`, `haversin`, `log2`, `isNaN` |
| Other | `typeOf`, `randomUUID`, `toJSON`, `hasLabels(n, [labels])` |
| Graph | `inDegree(n[, type, ...])`, `outDegree(n[, type, ...])`: count only relationships you may read, to nodes you may read |
| Points, vectors | `point({latitude, longitude})`, `distance(p1, p2)` (meters, great circle), `vecf32(list)`, `vec.euclideanDistance`, `vec.cosineDistance`, `vector.similarity.cosine`, `vector.similarity.euclidean` |

A null argument gives null. A wrong type or a bad argument is an error. Regular
expressions follow the same limits as `=~` (see [regular expressions](cypher-regex.md)).

**Differences from FalkorDB.** A point is a map with `latitude` and `longitude`
(`typeOf` says `Point`); `vecf32` returns a list of floats, so `typeOf` says
`List` and there is no vector type. `||` and `btrim`/`log2` are not in FalkorDB;
they follow openCypher. `inDegree`/`outDegree` of a node you cannot see is null,
and on a [hybrid graph](hybrid-graphs.md) every type must be written as text and be a stored
one (`inDegree(n, 'KNOWS')`): a count that could miss a virtual relationship is refused.

**Not supported.** Points in 2D or 3D cartesian form, `point.withinBBox`,
and `point.distance`.

## Strict openCypher

Experimental. Write `CYPHER strict=true` before a query and it refuses what openCypher refuses
and Brainwire otherwise answers. It is off by default and holds for that query only. For a plan,
write `EXPLAIN CYPHER strict=true MATCH ...`.

```cypher
CYPHER strict=true
MATCH (n:Person) WHERE (n)-[:KNOWS]->(frend) RETURN n.name
// SyntaxError: variable frend is not defined
```

| Refused | Write instead |
|---|---|
| A new variable in a pattern used as a condition | `EXISTS { (n)-[:KNOWS]->(friend) }` |
| `RETURN (n)-->()` | `RETURN exists((n)-->())` |
| `RETURN n.x + 1, n.x + 1 + count(*)` | `WITH n.x + 1 AS x RETURN x, x + count(*)` |
| `ORDER BY` an aggregate that is not returned | Return it too |
| A float in `range()`, even `3.0` | `range(0, 3)` |
| A map, or a list with one, as a property. `point()` is accepted | One property for each value |
| `MERGE (a)-[:T {x: null}]->(b)` | `MERGE (a)-[r:T]->(b) SET r.x = null` |

The first four are decided from the text of the query. The others look at a value the query
computed, so a restricted reader never gets an error about data it cannot see.

## Nullable values with coalesce

`coalesce(expr, ...)` returns the first non-null argument, evaluated left-to-right.
It requires at least one argument and returns null when all arguments are null.
False, zero, empty text, lists/maps and node bindings are valid non-null results.
For example, `RETURN coalesce(null, 'normal') AS priority` supplies a default, and
`MATCH (t:Ticket) RETURN t.entity_id, coalesce(t.priority, 'normal') AS priority LIMIT 20`
works on optional ticket properties.

Later runtime evaluation stops after a result: `coalesce('normal', $missing)` does
not require the later parameter; `coalesce(null, $missing)` still fails. Variable
names and aggregate shapes in every argument are validated, even when a branch
is skipped or MATCH returns no rows. Existing nesting and allocation guards remain.

Protected Bolt sessions also check the complete parsed query against graph and
operation grants before execution. A read-only token cannot hide MERGE/SET behind
UNWIND or MATCH. See [service-token permissions](bolt-auth.md).

## Behaviour change: `WITH ... SKIP/LIMIT ... WHERE`

The `WHERE` of a `WITH` that has `SKIP` or `LIMIT` now filters the rows the limit kept
(openCypher and Neo4j). Before, it filtered first and the limit then counted only the
survivors. Such a `WHERE` can only read the variables the `WITH` returns.
