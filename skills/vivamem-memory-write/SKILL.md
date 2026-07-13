---
name: vivamem-memory-write
description: Write durable memory to VivaMem correctly. Use whenever a session produces agreements, outcomes, anomalies, business data changes (price, status, contact, routing) or a mistake worth learning from, and at every session end or context checkpoint.
---

# VivaMem: writing memory

Four stores, four write tools. Pick by WHAT the information is, not by size.

| What happened | Tool | Notes |
|---|---|---|
| Event, agreement, outcome, anomaly | `memory_remember` | RAW text, no summarizing. kind: `decision` and `error` surface in STATE.md. importance >= 0.8 if binding |
| Business datum changed (price, status, contact, routing) | `memory_assert_fact` | subject + predicate + object. Pass `source_episode_id` from the remember you just did. Old value is closed, never deleted |
| Mistake made or pattern discovered | `memory_add_lesson` | Reusable heuristic "when X, do Y". Inherited by ALL agents. scope: `global` or agent name |
| Current picture changed (task, open loops, blockers) | `update_state` | Key-value, in place: `current_task`, `open_loops`, `blockers`, `next_step`. Empty value deletes the key |

## Rules

- Episode first, fact second: `memory_remember` returns the id, cite it as
  `source_episode_id` in `assert_fact`. Provenance is mandatory culture.
- Never summarize-and-discard: the archive is lossless, your summary is not.
- At session end or context checkpoint: `memory_remember(kind='result')`
  with goal, state, decisions, file paths, THEN `update_state` for
  current_task and next_step. A fresh session resumes from both.
- Leave `agent` empty: the server's namespace fills it. Set it only when
  writing on behalf of another agent.
- Do not store secrets (API keys, passwords) in any memory store.
