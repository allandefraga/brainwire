# Describe graph types for applications and agents

Ontology mappings accept three optional fields on each node and relationship type:

| Field | What it holds |
|---|---|
| `description` | What the type means in the business |
| `synonyms` | Other names people use for the type |
| `property_descriptions` | What each property means, by property name |

They help an application or an agent choose the right records when the question
uses the words of the business and not those of the schema.

```json
{
  "version": "1",
  "nodes": [
    {"label": "Ticket", "description": "A support request, identified by its source ticket ID",
     "synonyms": ["case", "request"],
     "properties": ["sla"],
     "property_descriptions": {"sla": "Hours agreed for the first answer"}}
  ],
  "edges": [
    {"type": "RELATED", "from": {"label": "Ticket"}, "to": {"label": "Ticket"},
     "description": "A documented connection between two support requests"}
  ]
}
```

Apply the ontology using the existing ontology apply command. Descriptions are
stored in the same versioned catalog transaction and survive restart. Inspect
node and relationship maps with:

```cypher
CALL db.schema() YIELD nodes, relationships RETURN nodes, relationships
```

Each map includes `description`, `synonyms` and `propertyDescriptions` when they are
declared. The [agent tools](agent-mcp.md) return the same maps. Existing ontology and
catalog files without descriptions remain readable, and existing result maps
without descriptions retain their shape. Reapplying an ontology without a
description preserves an existing description; an explicit empty string replaces
it with empty text. Synonyms follow the same rule, and `[]` clears them. Multiple
declarations for one label or relationship type must agree on descriptions; their
synonyms are joined.

A type description may contain at most 4,096 UTF-8 bytes and a property description
1,024. A type takes up to 32 synonyms of 1 to 128 bytes each. None may contain NUL, and
a described property must be declared. `db.schema()` returns up to 1 MiB of text, so keep
the descriptions of a large ontology short.
Invalid declarations reject the ontology update. Normal schema inspection
permissions, output-size limits and query memory budgets apply.

Synonyms do not work as labels in a query. Descriptions and synonyms are
application-supplied, untrusted text. They explain types; they
do not infer relationships, enforce business semantics, prove provenance or grant
tools and permissions to an agent. Catalog versions are not historical node or
relationship revisions.

Mixed-version quorum groups and downgrade after writing description metadata
have not been qualified. Upgrade all replicas with the same tested version;
older software may ignore and later remove metadata it does not understand.
