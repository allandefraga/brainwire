# ACL on virtual and hybrid graphs

A virtual graph reads rows where they live (a DuckDB or DuckLake lake, Delta or
Parquet files, Unity, Fabric, Redshift, Databricks). A restricted reader sees
exactly the rows a stored graph would show it if the same ACL were stored on
each node. This guide explains how, what the mapping must declare, and how to
test it end to end through an application such as a data platform that
generates the mappings.

Reference: [virtual graphs, section 6](../virtual-graphs.md#6-permissions),
[hybrid graphs](../hybrid-graphs.md), [node ACL](../node-acl.md).

## 1. One rule for both sides

```mermaid
flowchart LR
  R["Reader<br/>ReadVisibility"] --> P{"sees_everything?"}
  P -->|yes: admin, allow_all| U["no filter"]
  P -->|no| K{"label ACL all constants?"}
  K -->|yes| D["decided once per query<br/>hidden: read nothing<br/>visible: read whole"]
  K -->|no| F["bw_visible(row ACL) in SQL<br/>+ Rust recheck of every returned node"]
  F --> W{"warehouse table?"}
  W -->|yes| PF["prefilter sent to the warehouse<br/>allow contains a principal<br/>OR connector_ids contains an open connector"]
  W -->|no| L["DuckDB filter inside the scan"]
```

The rule is `ReadVisibility::is_visible`, the same function stored nodes use:

```text
visible = NOT deny_all AND deny ∩ principals = ∅ AND TABLES AND (allow_all OR (ENTRY AND (OPEN OR ROW)))
ROW    = allow ∩ principals ≠ ∅
ENTRY  = (no allowed_connectors) OR connector_ids ∩ allowed_connectors ≠ ∅
         (empty connector_ids: passes unless entry_strict)
OPEN   = connector_ids ≠ ∅ AND connector_ids ⊆ open_connectors
TABLES = (no table_scope) OR (sources ≠ ∅ AND ANY table in sources is readable)
```

A document row (a `knowledge-doc:` token in `allow`, a `doc_props__` source, or
a `document_id`) requires a matching document grant after checking explicit denies when the reader sends
`knowledge_grants`, and then by `TABLES` too.

### The table axis

A reader may carry `table_scope: {names: [...], allow: bool}` in
`brainwire_visibility`: `allow: true` reads only `names`, `allow: false`
every table but `names`. Each node's tables are its ACL `sources` (stored with
`db.setNodeAcl(..., sources: [...])`, or a virtual label's `sources` field,
usually a constant naming its table). A node is readable when **any** of its
tables is: a node merged from an allowed and a blocked table is shown with all
its properties, including those the blocked table wrote. On stored graphs two
more policy fields, `property_scope` and `denied_tables`, hide a property or the
whole node by the table that wrote it
([node ACL](../node-acl.md#hiding-a-property-by-the-table-that-wrote-it));
a virtual graph applies them [when its elements name their
tables](#property-rules-and-denied-tables). A virtual row has one
table, so a blocked table hides it. `*` (untracked) is never a table, and
a node without tables is hidden while the scope restricts anything. Names
compare in one canonical form on both sides (spaces trimmed, `"` and backtick
quoting dropped, `/` read as `.`, lower case), so `fabric/s/atendente` and
`"Fabric"."S"."Atendente"` are `fabric.s.atendente`; a missing catalog prefix
is a different name. The axis binds every branch: `allow_all` and document
grants too. Stored and virtual nodes apply the same rule, in Rust and in SQL.

```mermaid
flowchart LR
  N["node sources<br/>[fabric.s.atendente, clean.x]"] --> A{"any name readable?"}
  S["table_scope<br/>names=[fabric.s.atendente], allow=false"] --> A
  A -->|no| H[hidden]
  A -->|yes| R["ENTRY / OPEN / ROW as usual"]
```

In the drawing `clean.x` is readable, so the node goes on to the other rules. The
axis fails closed: a node with no readable table, or with no table at all, is
hidden, and so is every relationship that touches it. Relationships are judged
too, by the tables they declare (any readable one is enough):

- **Stored relationships** carry their tables in the reserved property
  `acl_sources` (a list of names, written like any property; as every `acl_*`
  name it reads as null). Every pattern, variable-length expansion, pattern
  predicate and `graph.*` projection skips a relationship with no readable table.
- **Virtual edge tables and hybrid links** take an optional `sources` list in
  the mapping or link definition, decided once per query.
- A relationship that declares no tables follows its endpoints alone: stamp
  `acl_sources` (or `sources`) on every relationship whose table can be blocked.

```mermaid
flowchart LR
  A["(a) from an allowed table"] -- "edge read from a blocked table" --> B["(b) from an allowed table"]
  A -.-> X["(c) from a blocked table: hidden"]
  classDef ok fill:#e8f0ff,stroke:#2255e6
  class A,B ok
```

Without `sources` on it, the edge between `a` and `b` is still returned; the edge to `c` is not,
because `c` is hidden.

### Property rules and denied tables

A virtual row comes from one table. When the mapping names that table (`"sources": {"const":
["crm.clients"]}` on a label, `"sources": ["crm.clients"]` on a relationship or link), a reader's
`property_scope` and `denied_tables` are settled once per transaction: either the reader may read
the table and nothing of the row is hidden, or the whole row is.

```mermaid
flowchart LR
  P["policy with property_scope<br/>or denied_tables"] --> Q{"would a rule hide a property<br/>of a row that stays visible,<br/>or is a table not known?"}
  Q -->|no| R["runs, on the table axis alone"]
  Q -->|yes| F["refused"]
```

A reader is refused, and in a hybrid graph the attached graph is closed to it as without a grant,
when one element of the graph:

- names several tables, and the policy blocks some of them;
- takes its `sources` from a column, or names none, while the policy denies a table or has a rule
  on one of the element's properties. A label that names no table is the exception under
  `denied_tables`: as on a stored graph, all its rows are hidden and the rest of the graph is read;
- maps a column that a `writer` rule reads.

So name the table of every label, relationship and link that such readers use.

### Deny

`deny` is enforced the same way on stored nodes (`db.setNodeAcl(..., deny:
[...])`) and virtual rows (column or constant). A stored node that is written
with `deny: []` has no deny, so to keep a crawled deny on both sides the writer
must send it to `setNodeAcl` as it sends it in the virtual mapping.

- A NULL `allow` retains only explicit denies. Open connectors cannot supply
  missing grants. A matching deny always hides the node and its edges,
  even with `allow_all`, a team grant or a document grant.
- An **ungoverned** graph has no ACL at all: invisible to restricted readers.
  Readers that see everything (no visibility, or `allow_all` without
  `deny_all` and without principals, table scope or document grants) read it whole.
- A relationship (a virtual edge table or a hybrid link) has no allow list of its
  own: it is visible when **both** endpoints are, and one of the tables it
  declares, if any, is readable. Counts, `OPTIONAL MATCH`,
  aggregates, `LIMIT`, unlabeled scans and `UNION` all run after the filter.

## 2. The column contract

Each node table declares `acl` in the mapping. Every field is a **column of
the table** or a **constant** (`{"const": ...}`), and they mix freely.

| Field | Type | Meaning |
| --- | --- | --- |
| `allow` (required) | list of strings | principals that may read the row (`user:<inst>:<id>`, `group:<inst>:<id>`, `connector:<uuid>`, any string) |
| `deny` | list of strings | principals refused even when allowed |
| `connector_ids` | list of strings | connectors the row came from (ENTRY and OPEN) |
| `source_table`, `sources` | text / list | document-grant routing (rare) |
| `document_id` | any column | marks a document row (document grants) |

List columns must be lists of strings: `VARCHAR[]` in DuckDB and DuckLake,
`array<string>` in Delta, Parquet or Databricks, and character text holding a
JSON array (`'["user:i:ana"]'`) on Redshift or a Databricks `STRING`.
`vgraph create` (`dbms.vgraph.create`) checks every ACL column and refuses the
mapping with the table and the column named:

```text
table "tickets" has no column "acl_source_rules"
table "tickets" column "acl_source_rules": is String but must be a list of strings
```

Names compare **exactly**: send principals and connector ids in the same case
the source holds them (lower case on both sides is the safe choice). Lists hold
at most 5000 non-empty strings of at most 256 bytes.

### The two ACL modes a platform uses

```mermaid
flowchart TB
  subgraph M1["Mode 1: mirror the source"]
    G["source grants<br/>(warehouse grants, Drive sharing)"] --> C1["per-row columns<br/>allow = [user:i:ana, group:i:sales]"]
    G --> C2["per-table constants<br/>allow = {const: [...]}, deny = {const: [...]}"]
  end
  subgraph M2["Mode 2: managed in the platform"]
    O["open to the org"] --> K1["allow = {const: [group:i:everyone]}"]
    T["restricted to teams / people"] --> K2["allow = {const: [group:i:finance, user:i:ana]}"]
    R["ungoverned connector data"] --> K3["allow = {const: []}<br/>connector_ids = {const: [uuid]}<br/>reader gets connector:uuid as an open connector"]
  end
```

Both modes are the same mapping fields, so Brainwire needs nothing per mode:

| Source table | Mapping `acl` | Decided |
| --- | --- | --- |
| Lake clean table (row grants) | `{"allow": "acl_source_rules", "connector_ids": "acl_connector_ids"}` | per row |
| Lake raw table (ungoverned) | `{"allow": {"const": []}, "connector_ids": {"const": ["<uuid>"]}}` | once per query |
| Federated warehouse table (crawled grants) | `{"allow": {"const": [...]}, "deny": {"const": [...]}, "connector_ids": {"const": ["<uuid>"]}}` | once per query |
| Table open to the org, or to teams | `{"allow": {"const": ["group:i:everyone"]}}` | once per query |

A row read from several sources (a join, an entity merged across connectors)
is visible when **any** of its sources allows it: the writer unions the allow
lists into the row (ANY), and Brainwire applies the row as written. Brainwire
does not intersect lists across edges, so the decided ANY semantics are kept.

## 3. Where the filter runs

| Read path | How the reader is enforced |
| --- | --- |
| Label scan, key lookup (`{id: ...}`), `WHERE` | `bw_visible` in the table's SQL; each returned node rechecked in Rust |
| Virtual → virtual hop | both endpoint tables filtered; the edge exists only between visible rows |
| Stored → virtual and virtual → stored (hybrid links) | stored side checked before its keys go to SQL; virtual side filtered in SQL |
| `count`, `sum`, `min`, `max`, `collect`, `DISTINCT` | computed after the filter (never pushed under a row filter) |
| Constant-ACL label | decided at plan time: hidden reads nothing (no SQL, no error, no row cap); visible reads as unrestricted (aggregates and `LIMIT` pushed) |
| Cache mode | the cache copies the ACL columns; the same filter runs on the copy |
| `vgraph materialize` | writes each row's ACL (columns and constants) onto the stored node |
| Redshift, Databricks scans | the reader's principals are sent as a prefilter, the local filter still decides |
| Platform readers (document grants, table scope) | compiled to SQL too, vectorized in the scan, instead of a per-row function call |
| Too large | a restricted reader gets a generic "result too large", never the table or the cap |
| `EXPLAIN` | shows SQL with placeholders; never the mapping's constant grants or the reader's principals |

### Warehouse prefilter

For a row ACL on Redshift or Databricks, the scan sends a superset of the
visible rows, so restricted reads fetch only candidate rows and a table larger
than `server.virtual_warehouse_max_rows` still answers a reader whose rows fit:

```sql
-- Redshift, allow held as JSON text
WHERE (POSITION('"user:i:ana"' IN "allow") > 0 OR POSITION('"group:i:sales"' IN "allow") > 0
       OR POSITION('"<open uuid>"' IN "connector_ids") > 0)
-- Databricks, allow as array<string>
WHERE (array_contains(`allow`, :p0) OR array_contains(`allow`, :p1))
```

It is not sent (the full scan runs, as before) for document grants, more than
64 principals, a constant `allow`, a `SUPER`/`json` column, or a principal with
a character a JSON writer may escape (`"`, `\`, `/`, non-ASCII). Deny,
ENTRY and `entry_strict` are always applied locally.

Whatever the warehouse returns, the rows the reader may not see are dropped page by
page as they arrive, so the row limit counts only the rows of a node table that the
reader sees. A relationship table has no ACL columns: all its rows that match the
query count.

## 4. Test plan for the platform stack

Run each step as each reader and compare with the expected column. Use
synthetic data. Readers are sent per transaction as `brainwire_visibility`
metadata (the platform does this for its logged-in user).

```mermaid
sequenceDiagram
  participant U as Test user
  participant P as Platform API
  participant B as Brainwire
  participant L as Lake / warehouse
  U->>P: query as Ana / Bob / Eve / admin
  P->>B: Cypher + brainwire_visibility
  B->>L: SQL with bw_visible (+ prefilter)
  L-->>B: candidate rows
  B-->>P: rows Ana may see
  P-->>U: answer
```

### Setup

1. One lake clean table `tickets` with per-row columns:

   | id | `acl_source_rules` | `acl_connector_ids` |
   | --- | --- | --- |
   | t1 | `[user:i:ana]` | `[lake]` |
   | t2 | `[user:i:ana, group:i:support]` | `[lake]` |
   | t3 | `[group:i:support]` | `[other]` |
   | t4 | `[]` | `[lake]` |
   | t5 | NULL | `[lake]` |
   | t6 | `[user:i:bob]` | NULL |

2. One raw table `events` (ungoverned connector `raw-1`), rows `1..3`,
   `ABOUT` edges to `t1, t2, t3`.
3. One federated table `orders` (mode 1 constants): allow
   `[group:i:sales, user:i:ana]`, deny `[user:i:eve]`, connector `fed-1`; `FOR`
   edges `10→t1, 11→t3, 12→t6`.
4. One table managed by the platform (mode 2), open to a team: allow
   `[group:i:finance]` as a constant.
5. Apply the ontology so the platform attaches the virtual graphs to its stored
   graph, then confirm with `CALL db.labels()` as an admin.

### Readers

| Reader | principals | allowed_connectors | open_connectors | entry_strict |
| --- | --- | --- | --- | --- |
| admin | (none: unrestricted) | | | |
| ana | `user:i:ana` | (absent) | | false |
| ana-gated | `user:i:ana, group:i:support` | `lake` | | false |
| support | `group:i:support` | all four | | false |
| eve-in-sales | `user:i:eve, group:i:sales` | all four | | false |
| open-raw | `user:i:zed` | all four | `raw-1` | false |
| strict | `user:i:bob` | all four | | true |
| nobody | `user:i:nobody` | | | false |

### Queries and expected results

| # | Query | admin | ana | ana-gated | support | eve-in-sales | open-raw | strict | nobody |
| - | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | `MATCH (t:Ticket) RETURN t.id ORDER BY t.id` | t1–t6 | t1, t2 | t1, t2 | t2, t3 | — | — | — | — |
| 2 | `MATCH (t:Ticket) RETURN count(t)` | 6 | 2 | 2 | 2 | 0 | 0 | 0 | 0 |
| 3 | `MATCH (t:Ticket {id:'t3'}) RETURN count(*)` | 1 | 0 | 0 | 1 | 0 | 0 | 0 | 0 |
| 4 | `MATCH (e:Event) RETURN count(e)` | 3 | 0 | 0 | 0 | 0 | 3 | 0 | 0 |
| 5 | `MATCH (o:Order) RETURN count(o)` | 3 | 3 | 0 | 0 | 0 | 0 | 0 | 0 |
| 6 | `MATCH (o:Order)-[:FOR]->(t:Ticket) RETURN o.id, t.id` | 3 rows | 10→t1 | — | — | — | — | — | — |
| 7 | `MATCH (e:Event) OPTIONAL MATCH (e)-[:ABOUT]->(t) RETURN e.id, t.id` | 3 rows | — | — | — | — | 1, 2, 3 with t = null | — | — |
| 8 | `MATCH (n) RETURN count(n)` | 12 | 5 | 2 | 2 | 0 | 3 | 0 | 0 |
| 9 | `EXPLAIN MATCH (o:Order) RETURN o.total` | SQL | no grant names in the output | | | | | | |
| 10 | a stored `Customer` linked to `Ticket` (hybrid link), `MATCH (c:Customer)-->(t:Ticket) RETURN count(*)` | all links | only links whose customer **and** ticket ana sees | | | | | | |

Notes on the table: `t5` (NULL allow) is visible to no restricted reader; `t4`
(`[]`) only to a reader holding `lake` open; `t6` has no connector ids, so it
passes ENTRY for a non-strict reader and fails it for `strict` (Bob's own
row stays hidden from him in strict mode). `ana` without `allowed_connectors`
skips ENTRY, so the `Order` constants show her all three orders, while
`ana-gated` is not allowed connector `fed-1`. Eve is in `group:i:sales` but
denied.

Also check:

- **Table axis** (mode 2 table rule): block `fabric.<schema>.atendente` for
  Carla (`table_scope: {names: [<every spelling>], allow: false}`): her
  `MATCH (a:Atendente) RETURN count(a)` is 0 and her reads of other labels
  (stored `Cliente`, virtual `Pedido`) answer as before, instead of every read
  being refused. Ana, on the rule's team, still counts 500. A stored node
  whose `sources` name only the blocked table is hidden the same way.
- **Deny on both sides**: with a crawled deny on a federated table, the
  denied principal sees neither the virtual rows nor stored nodes written with
  the same `deny`.
- **Restricted speed**: run `MATCH (p:Pedido)-[:SOLICITADO_POR]->(c:Cliente)
  RETURN count(*)` and the `Chamado-ATENDIDO_POR->Atendente` traversal as
  admin and as Ana; the restricted time should be within about 3x of the
  admin's (the test `restricted_reads_of_a_large_virtual_table_cost_about_what_an_admin_read_does`
  checks this on 300,000 rows).

- **Mode 2 team table**: a member of `group:i:finance` reads it whole
  (`count` is pushed to the warehouse when it is one); anyone else gets 0 and
  the warehouse log shows no statement for that table.
- **Revocation**: remove `user:i:ana` from `t1` in the lake (a new snapshot)
  and re-run query 1 in a new transaction: `t1` disappears; a transaction
  opened before the change still reads its pinned snapshot.
- **Large warehouse table**: with more rows than
  `server.virtual_warehouse_max_rows`, a restricted reader whose rows fit gets
  its answer; an admin `RETURN` of every row fails with the cap message.
- **Broken contract**: rename the ACL column in the lake and re-apply: the
  apply fails naming the table and the column.

The same matrix runs automatically in
`crates/virtual/tests/acl_contract.rs` (every reader, every read path, against
`is_visible`) and, stored against virtual on DuckDB, DuckLake, Redshift and
Databricks stand-ins, in `row_acl_oracle_*`,
`capped_row_acl_sends_the_reader_principals` and
`capped_row_acl_counts_only_what_the_reader_sees` in
`crates/server/src/hybrid_tests.rs`. `a_hidden_row_changes_no_answer_and_no_error`
in `crates/virtual/tests/graph.rs` compares a table with one whose hidden rows
were deleted, over expressions that fail on every hidden row.
