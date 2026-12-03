---
name: vivamem-graph-query
description: Query the VivaMem temporal knowledge graph. Use when you need everything about an entity (client, product, order, trip, project), relationships between entities, what was true at a past date (price history, status audits), or what the system believed at a past date.
---

# VivaMem: querying the knowledge graph

Typed entities (client, product, order, travel, agent, project) and
bi-temporal edges with provenance. Contradicted facts are closed with a
timestamp, never deleted: history is always queryable.

```
graph_query(entity, hops, as_of_valid, as_of_known)
```

## Recipes

- Everything about one entity: `graph_query(entity="Nord Stella", hops=0)`.
  Resolution is automatic (aliases, normalized names, fuzzy): you do not
  need the exact stored name.
- Context around an entity: `graph_query(entity="ordine QX-2001", hops=2)`
  returns the connected entities and the edges among them, each with a
  readable `fact`, `provenance_kind`, `trust`, `support_count` and
  `[ep:id]` provenance when present.
- Valid-time audit: `graph_query(entity="collana Corallo", hops=0,
  as_of_valid="2026-06-01")` shows what was TRUE IN THE WORLD on June 1st
  according to what we know today (e.g. the price before a re-quote).
- Known-at audit: `graph_query(entity="collana Corallo", hops=0,
  as_of_known="2026-06-01")` shows what the system BELIEVED on June 1st,
  including values later superseded or retracted. Combine both to ask
  "what did we think on June 1st was true on May 1st".
- Follow provenance: `source_episode_id` is nullable (facts asserted
  without an episode, or migrated ones, have none). When present, read the
  raw story with `memory_get_episode(episode_id)`; `support_count` and
  `support_episode_ids` (in `memory_get_facts`) tell how many distinct
  episodes confirmed the same value.
- Full history of one fact: `memory_timeline(entity="collana Corallo",
  slot="PRICE")` lists every value with `created_at`, `expired_at`,
  `valid_until`, `provenance_kind`, `trust`, `support_count`.

## Limits of known-at (transaction time)

Rows migrated from the legacy `facts` table have `created_at` equal to
`valid_from`, so `as_of_known` cannot tell when they were learned. Facts
expired by TTL before schema v6 have `invalid_at` equal to the time the
nightly job closed them, not to the planned expiry. `invalid_at` is not
versioned: if a successor was asserted with a retroactive `valid_at`, a
known-at snapshot shows the predecessor already closed. These limits are
documented, not fixable: the data was never recorded.

## Writing to the graph

- Scalar fact: `memory_assert_fact(subject="collana Corallo",
  predicate="PREZZO", object="4200 EUR", source_episode_id=<id>)` resolves
  the subject to an entity and writes a temporal edge (new info wins, old
  value closed; a fact dated before the active one enters already closed).
- Entity-to-entity link: `memory_assert_fact(subject="ordine QX-2001",
  predicate="SHIPPED_VIA", object="corriere Volpe Express",
  object_is_entity=true)`. With `object_is_entity` the object is resolved
  as an entity and the edge gets slot `RELATION` (links accumulate, they do
  not supersede). Without it the object is stored as a scalar value and no
  entity link is created.
- Predicates are normalized to ALL_CAPS and mapped to a closed slot
  vocabulary (STATE, VERSION, OWNER, CONTACT, PRICE, LOCATION, ROUTING,
  POLICY, DEADLINE, IDENTIFIER, URL, ROLE, QUANTITY, CREDENTIAL_REF, NOTE,
  RELATION). Only slotted facts supersede a previous value.
- A fact citing an external-source episode (web, email, pdf, transcript) is
  rejected until `memory_verify_episode` has been run on that episode.

## Caveats

- hops max 3; results capped at 200 entities. Narrow the entity instead
  of raising hops. Multi-hop reasoning over the graph is not what recall
  does: recall goes from named entities to their source episodes.
- Names that differ by digits are different entities by design
  (QX-2001 vs QX-2002 never merge automatically).
- Facts with an expired TTL disappear from every read immediately; with
  `memory_get_facts(subject, include_history=true)` they are visible and
  flagged `expired`.
