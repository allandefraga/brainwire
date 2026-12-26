# Hiding a property, or a relationship, by the table that wrote it

Status: implemented, unreleased.

A node merged from rows of several source tables is visible when any one of them is readable
(`table_scope`). What a blocked table wrote on it was then visible too, so an application had to
refuse the reader or rewrite every query. The engine now judges single properties, and a table
can be denied outright.

## Two new policy fields

```json
{
  "table_scope": {"names": ["crm.clients"], "allow": false},
  "denied_tables": ["hr.salaries"],
  "property_scope": {
    "phone": {"tables": ["crm.clients"]},
    "title": {"writer": "title_from"}
  }
}
```

| Rule | Hidden |
|---|---|
| `property_scope.<p>.tables` | `p` of an element that came from one of these tables |
| `property_scope.<p>.writer` | `p` of an element whose property `writer` names no readable table |
| `denied_tables` | every node and relationship one of these tables wrote, whatever else grants it |

- An element's tables are the node's private `sources`, or the relationship's `acl_sources`.
  Names compare in the canonical form `table_scope` uses.
- What is not known is hidden. An element without tables, or with the marker `*`, loses every
  property with a `tables` rule, and is itself hidden while `denied_tables` is not empty. That
  includes a relationship that declares no `acl_sources`.
- Both rules of a property may be given; either one hides it.
- `entity_id` cannot be named: it is the identity. Nor can `acl_*`, null for everyone.
- The rules bind every branch, `allow_all` and document grants included.

## What hidden means

A hidden property reads as null, as if it had never been written. A hidden relationship is not
there.

```mermaid
flowchart LR
  Q[query] --> A[index, scan or traversal]
  A -->|candidate| V{node and relationship visible?}
  V -->|no| X[skipped]
  V -->|yes| P[property read]
  P --> H{hidden by its rule?}
  H -->|yes| N[null]
  H -->|no| R[stored value]
  N --> F[WHERE, ORDER BY, aggregates, output]
  R --> F
```

| Read path | Where it is applied |
|---|---|
| `n.p`, `n[k]`, `WHERE`, `ORDER BY`, aggregates, `DISTINCT` | the one property read of a node and of a relationship |
| `keys()`, `properties()`, `n{.*}`, a node or relationship over Bolt, also in a path, list or map | the one property map of each |
| Index anchors (equality, `IN`, range, prefix) and relationship indexes | the index only proposes; the predicate stays in the plan and reads the property as above |
| Full-text | postings of a hidden field are dropped before document frequency, lengths, `NOT`, `+` and score. The scores are those of the collection without that text |
| Vector search | a node whose vector is hidden is not a candidate, so `k` is filled by others |
| Counts kept by the store | only for a reader that sees everything, which one with these fields is not |
| Paths, `EXISTS`, `COUNT`, degree, algorithms, projections | the one relationship check; a hidden weight is a missing weight |
| `knowledge.rank` | a hidden `term` is not a candidate and counts toward no limit |
| Parallel workers, verdict pages, decisions kept per thread | carry the policy, and compare it whole |

Catalog names (`db.schema`, `db.propertyKeys`, `db.indexes`) are not values and stay listed.

## Cost

A policy without the new fields takes one test of an empty option per property read. With them,
only a read of a property that has a rule looks at the element's tables. The decoded tables are
kept per distinct ACL row.

## Refused

- A policy with a field the server does not know, by every version: an older server refuses it
  rather than ignore it. A server that knows them says so in the second row of
  `dbms.components()`.
- Virtual graphs whose elements do not each name one source table. A purely virtual graph
  refuses the transaction. In a hybrid graph the attached part is closed to the reader and
  queries over stored data run. With one table each, the policy
  [is settled before the query](../guides/virtual-acl.md#property-rules-and-denied-tables).
- Writes, as for every reader with a visibility policy.

## Known limits

- The full-text index keeps the first 4,096 distinct terms of a document, fields in declaration
  order. A long hidden field can leave a term of a later visible field unindexed, for everyone.
- Time and memory are not hidden: a query that proposes many hidden candidates is slower.

## Proof

`crates/cypher/tests/property_acl_oracle.rs` builds random graphs twice: as given, and with
everything the policy hides removed. The same query on both must give the same answer.
