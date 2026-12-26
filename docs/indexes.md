# Create and use scalar indexes

An index can avoid a full label scan for supported node predicates. Start by declaring
an indexed field in the ontology or creating an index on a running standalone
server. See [online catalog changes](online-catalog.md) for permissions and
transaction rules. For edge predicates, see
[relationship property indexes](relationship-property-indexes.md). For ranked text
search, see [full-text search with BM25](fulltext.md). For the nearest embeddings, see
[vector search](vectors.md).

## Create and inspect an online index

For an existing `Customer` label with an unindexed `name` property:

```cypher
CREATE INDEX customer_name IF NOT EXISTS FOR (c:Customer) ON (c.name)
CALL db.indexes() YIELD label, property, state, name, entityType
WHERE entityType = 'node'
RETURN label, property, state, name
```

Run each statement as its own query using a graph writer with instance-admin
access for the creation step. A new online index starts as `populating`; queries
scan until the background build finishes. `scalar_equality_ready` means it is
available for supported predicates. The builder resumes after a server restart.

Create every index a label needs in one go: indexes that are building at the same time share
one read of the label, and one created while another builds catches up with it first.

## Supported query paths

Ontology `indexed_fields` and `er_fields` declare string, Boolean, finite numeric, date, time and duration equality
indexes. `entity_id` has a separate primary lookup. Node writes, overwrites,
NULL removal and deletion update index keys in the same RocksDB transaction;
commit syncs the WAL. Ready declarations have been atomically backfilled.
Legacy catalogs without the v2 ready marker scan until reapplied.

Both query forms can use a ready equality index:

```cypher
MATCH (c:Customer {email:$email}) RETURN c.entity_id
MATCH (c:Customer) WHERE c.email=$email RETURN c.entity_id
```

The executor extracts equality conjuncts on the pattern's starting node when
the other operand is a literal or parameter. Reversed equality works too.
Primary/pattern constraints remain preferred, existing bindings are retained,
and the full WHERE predicate is still checked on each candidate. One-hop
patterns can seek their starting node before expanding; multi-hop patterns
anchor on their cheapest node.

```cypher
MATCH (c:Customer)
WHERE $email=c.email AND c.segment=true
RETURN c.entity_id
```

Standalone OR/NOT, row-dependent expressions, unsupported values and
unready declarations scan. Equality, `IN`, string, date and time ranges and `STARTS WITH`
can use an indexed property as an anchor (see
[how queries are planned](local-cypher.md#how-queries-are-planned)). String
range and prefix candidates are visited incrementally, so an unordered `LIMIT`
can stop early. A number, date or time range, with one bound or two, uses the index too: rows are read a batch at a time in ID order, and a range that
holds more than a quarter of a large label is scanned instead. A number index made
before v0.46 leaves out the infinities, so a range open at one end still scans: drop
the index and create it again. In quorum mode it always scans. A range over dates or times reads the values of the
type of its bounds; datetimes and times are kept by instant, whatever their offset
or zone. A duration has no order, so only `=` and `IN` use the index.

The index of a property that holds lists has an entry for each distinct element, so
`'deploy' IN n.tags` finds the nodes whose list holds the value. A list with more than 256
distinct elements (an embedding, say) has one entry in all, and its row is read for every
such query. An index made before v0.46 holds no lists: drop it and create it again. While any
node of the label has a plain value there instead of a list, the query scans, because `IN`
on a plain value is an error with or without an index. Another index that the query can use,
over a range say, is preferred.

An index that names a large part of a label costs more than reading the label. On a label
of 50,000 nodes or more, where a query can read it with several threads, an equality, range
or list lookup that names more than one node in 16 (with eight threads; one in 4 with two) scans
it instead. A page in id order (`ORDER BY n.entity_id LIMIT 50`) is read from the label in that
order when the index names so many nodes that the page fills first.

A text longer than 256 bytes is indexed by its first 256 bytes and a digest of the whole, so an
index over long texts stays small. Equality and `IN` still go straight to the value. A range or
`STARTS WITH` that reaches past those bytes reads every node whose text begins the same way and
compares the whole text. An index made before v0.46 keeps whole texts: it still answers, and
takes the smaller form when it is dropped and created again.

**Going back to an earlier version.** An index made by v0.46 or later has entries that v0.45 can
neither read nor write, so from the commit that declares the first one (`CREATE INDEX`, or a new
property in `indexed_fields`) v0.45 refuses to open the graph and names `scalar_index_v3`. That
holds after the index is dropped too. Take a [checkpoint](checkpoints.md) first if you may go back.
A graph with only older indexes opens in both versions, with the same answers.

Use `ORDER BY` when a stable result order is needed; unordered
index results can follow index-key order. `IN` still materializes candidate IDs;
lookup keys and candidate IDs are conservatively charged to the query budget.
This accounting does not impose an RSS ceiling. A safe equality outside an OR
can still narrow an AND: `c.segment=true AND (c.email=$a OR c.email=$b)`. Selection uses the first
usable equality; there are no selectivity statistics, intersections, ending-node
index plans or cost-based optimization yet.

Inspect actual snapshot/catalog readiness over Bolt or embedded Cypher:

```cypher
CALL db.indexes() YIELD label, property, state, entityType
WHERE entityType = 'node'
RETURN label, property, state
```

`state` is `scalar_equality_ready`, `populating` or `declared_only`; `name` is
also available. Indexes can be created and dropped on a running server; see
[online catalog changes](online-catalog.md). This reads metadata rather
than scanning entries. Readiness does not imply support for every property
type: a list compared as a whole, maps, vectors and NaN still scan. The built-in primary lookup
is not listed. `db check NAME` separately audits full graph/index invariants.

Use the [connected TUI Indexes pane](connected-status.md) to inspect a running
server's declarations and readiness. The offline `shell --overview --view query`
panel also explains the selected graph's indexes and query path; stop the server
before opening its local files. These views do not execute the displayed queries.

### The first rows in the order of an index

A page sorted by an indexed property is read from the index in that order, and the read stops
once the page is full and the nodes tied with its last row were seen:

```cypher
MATCH (d:Doc) WHERE d.score >= 0.8 RETURN d.entity_id, d.score ORDER BY d.score DESC, d.entity_id LIMIT 10
MATCH (d:Doc) WHERE d.score IS NOT NULL RETURN d.entity_id ORDER BY d.score DESC LIMIT 10
MATCH (d:Doc) RETURN d.entity_id ORDER BY d.score LIMIT 10
```

It works for `RETURN` and `WITH`, with `SKIP`, more sort keys after the first and more
conditions in the `WHERE`, when:

- the pattern is one node with one label, in a query that starts with it, and the rows are not
  grouped or made `DISTINCT`;
- the first sort key is the property itself;
- the `WHERE` has a range, a `STARTS WITH` or `IS NOT NULL` on it, or the order is ascending.
  In descending order null comes first, and an index does not hold the nodes without a value, so
  add `IS NOT NULL` when you do not want them;
- without a range, the index was made by v0.46 or later, and no node the reader sees has a list,
  a map, a duration or NaN there.

Where the `WHERE` or the reader's permission rejects most nodes, or very many are tied, the
read ends after about 1,000 entries and four more for each row of the page (fewer in a small label),
and the query runs as it did without it.

## Run the small index diagnostic

Reproduce a warm comparison with temporary synthetic data, correctness
assertions, five warmups and 25 measured samples after reopening:

```sh
cargo run --locked --offline -p brainwire-cypher --example index_lookup -- 10000
cargo run --locked --offline -p brainwire-cypher --example index_lookup -- 100000
```

Append `number` to compare the same unique integer in indexed `email` and
unindexed `name`; the field names are synthetic. Both runs use an explicit
256 MiB allocation guard.
Open time and network latency are excluded; temporary data are removed.

## Numeric encoding and migration

Integers preserve all 64 bits. Integral floats within the signed 64-bit range
use the same key as their equal integer, including `-0.0` and `0`. Other finite
floats use their exact bit representation. This agrees with Cypher equality
at the 2^53 precision boundary and the signed 64-bit endpoints; no lossy cast
of every integer to float is used. Ranges read the same entries.

Older string/Boolean-only stores have a v1 marker. The new engine ignores that
marker and scans all declared fields until `db apply-ontology NAME SCHEMA.json`
rebuilds the active indexes atomically and publishes the v2 marker. Reapply the
same appropriate ontology, not the sample schema.

`db apply-ontology` fills a newly declared index in the same transaction as the catalog when
that changes at most 100,000 entries. A larger one is left to the background job that builds
the index of `CREATE INDEX`: queries scan until it is online, and the command waits for it.
The entries of an index that is dropped, or no longer
declared, are removed in the background too, and before an index of the same property is built
again. On a replica the larger build is refused, and the catalog does not change.

Do not downgrade a v2 store to an old binary; that binary cannot
maintain numeric entries correctly.

A malformed v2 marker cannot enable a partial index.
