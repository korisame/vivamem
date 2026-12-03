---
name: vivamem-memory-write
description: Write durable memory to VivaMem correctly. Use whenever a session produces agreements, outcomes, anomalies, business data changes (price, status, contact, routing) or a mistake worth learning from, at every task checkpoint and at every task completion.
---

# VivaMem: writing memory

Four stores, four write tools. Pick by WHAT the information is, not by size.

| What happened | Tool | Notes |
|---|---|---|
| Event, agreement, outcome, anomaly | `memory_remember` | RAW text, no summarizing. kind: `decision` and `error` surface in STATE. importance >= 0.8 if binding |
| Business datum changed (price, status, contact, routing) | `memory_assert_fact` | subject + predicate + object. Pass `source_episode_id` from the remember you just did. Old value is closed, never deleted |
| Mistake made or pattern discovered | `memory_add_lesson` | Reusable heuristic "when X, do Y". Inherited by ALL agents. scope: `global` or agent name |
| Current picture changed (task, open loops, blockers) | `update_state` | Key-value, in place: `current_task`, `open_loops`, `blockers`, `next_step`. Empty value deletes the key. `task_id` ties the key to a task, `ttl_days` makes it expire |

## Rules

- Episode first, fact second: `memory_remember` returns `episode_id`, cite it
  as `source_episode_id` in `memory_assert_fact`. Provenance is how trust is
  computed, not decoration: a fact inherits the trust of the episode it
  cites, so a fact citing a `web` or `transcript` episode is REJECTED until
  someone runs `memory_verify_episode(episode_id, note)` on that episode
  (after verification the fact is accepted at trust 1, confidence <= 0.7).
  `source_kind` on the fact is the declared trust; the effective trust is
  the higher of the two. Only the closed vocabulary counts
  (`chat|user|file|command|repo|web|email|dm|pdf|transcript`, case and
  surrounding spaces ignored): a misspelled label such as `webpage` is
  `unknown` = trust 2 and the fact is rejected with
  `source_kind_unrecognized: true`, never silently accepted.
- `memory_remember` never truncates silently: over 20000 characters the
  text is split into linked episodes (`episode_ids`, `parent_episode_id`).
  `overflow="truncate"` is an explicit legacy opt-in and reports
  `truncated: true`; `overflow="reject"` refuses. Recognisable secrets
  (API keys, tokens, IBAN, `password:`) are redacted before writing, best
  effort: do not rely on it, do not store secrets.
- Capture contract for transcripts: on hosts that pass a transcript path
  (Claude Code) the PreCompact/SessionEnd hook appends the FULL delta of the
  transcript to a private archive file (complete, unredacted, permissions
  0600, kept indefinitely) and stores redacted 4000-char chunks as `bulk`
  episodes searchable with `memory_search_transcripts(query, session_id)`.
  Codex and Hermes do not pass a transcript path: for them only what you
  write explicitly is captured. Do not describe the store as lossless for
  those hosts.
- Never summarize-and-discard what you were given: write the raw text, then
  the structured fact.
- Leave `agent` empty only when the server namespace is configured for this
  consumer; otherwise set it. Unknown agent names get a `warning` in the
  response. Labels are attribution, not access control.
- Hooks record, the agent judges: when you decide NOT to save something,
  or to save it as a lesson rather than a fact, the reason belongs in the
  episode text.

## Task checkpoint vs task completion (they are different)

- Task still open (context nearly full, session ending, or on demand):
  `memory_task_checkpoint(task_id="<id>", status="...", summary="...",
  next_step="...", resume_condition="...", blockers="...", open_loops="...",
  reason="compaction")` with `reason` in `compaction | session_end | manual`.
  One transaction writes an `event` episode with the structured payload and
  the working-state keys (`current_task`, `next_step`, `blockers`,
  `open_loops` plus `task:<id>:status`, `task:<id>:next_step`,
  `task:<id>:resume`). Nothing is cleared.
- Task finished: `memory_task_complete(task_id="<id>", result="<what was
  done, files touched, what remains>")`. One transaction writes a `result`
  episode and deletes ONLY the working-state keys of that task (and the
  singleton keys if they belong to it or to no task). Keys of other tasks
  and durable facts are untouched; no episode is ever deleted.
- Two concurrent tasks: use two different `task_id`s. Completing one leaves
  the other's keys in place.
