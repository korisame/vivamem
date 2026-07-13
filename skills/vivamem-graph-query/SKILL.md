---
name: vivamem-graph-query
description: Query the VivaMem temporal knowledge graph. Use when you need everything about an entity (client, product, order, trip, project), relationships between entities, or what was true at a past date (price history, status audits).
---

# VivaMem: querying the knowledge graph

Typed entities (client, product, order, travel, agent, project) and
bi-temporal edges with provenance. Contradicted facts are closed with a
timestamp, never deleted: history is always queryable.

```
graph_query(entity, hops, at_time)
```

## Recipes

- Everything about one entity: `graph_query("customer Rossi", hops=0)`.
  Resolution is automatic (aliases, normalized names, fuzzy): you do not
  need the exact stored name.
- Context around an entity: `graph_query("order 1042", hops=2)`
  returns the connected entities (client, products, shipments) and the
  edges among them, each with a readable `fact` and `[ep:id]` provenance.
- Point-in-time audit: `graph_query("product-42", hops=0,
  at_time="2026-06-01")` shows what was TRUE on June 1st (e.g. the price
  before a re-quote). Great for "what did we quote them back then".
- Follow provenance: every edge carries `source_episode_id`; read the raw
  story with `memory_get_episode(id)`.

## Writing to the graph

Use `memory_assert_fact(subject, predicate, object)`: it resolves the
subject to an entity and writes a temporal edge (new info wins, old value
closed). For entity-to-entity links keep predicates ALL_CAPS-able
("ordered", "shipped via", "routed to"): the graph normalizes them.

## Caveats

- hops max 3; results capped at 200 entities. Narrow the entity instead
  of raising hops.
- Names that differ by digits are different entities by design
  (order 1042 vs order 1043 never merge automatically).
