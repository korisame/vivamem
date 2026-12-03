---
name: vivamem-sleep-cycle
description: Operate the VivaMem nightly consolidation (sleep cycle). Use when asked about memory maintenance, nightly reports, pending entity merges, quarantined LLM proposals, candidate lessons, stale working state, or when running a deep consolidation on demand.
---

# VivaMem: sleep cycle operations

Nightly job (launchd, 03:30) that turns raw episodes into structure.
Phase 1 is deterministic; phase 2 uses a cheap model on subscription CLIs
(`claude -p`, `codex exec`; models come from `~/.vivamem/runner.toml`,
defaults are marked UNVERIFIED). Episodes are never modified.

## On-demand

- Fast deterministic pass: `memory_consolidate()` (recomputes ranks and
  derived pins, closes TTL-expired facts, retires unused lessons,
  regenerates all STATE files, WAL checkpoint). Semantic indexing runs
  only if THIS server process opted in with `VIVAMEM_EMBED_ENCODE=1`; by
  default the report shows `embeddings.status = "disabled"` and no model
  (~1 GiB per process) is loaded. Indexing belongs to the nightly job or
  to `embed.py --index` from a shell (RUNBOOK, "Ramo semantico").
- Deep pass with extraction: `memory_consolidate(deep=true)` (1-3 min, uses
  cheap-model quota). Every extracted edge and lesson cites an episode of
  the batch (`source_episode_id`), is labelled `provenance_kind="extracted"`,
  carries agent `sleep-cycle` and confidence <= 0.6. Trust is inherited from
  the cited episode: proposals from external-source episodes are skipped.

## Reading the nightly report

- `memory_health()` exposes `last_sleep_report_episode_id`, `last_sleep_at`
  and `last_sleep_job` (id, status, finished_at): read the report with
  `memory_get_episode(episode_id)`.
- Alternative: `memory_recall("sleep-report", tier="bulk", kind="event",
  order="recent", k=1)`. Reports are `bulk` episodes; a curated recall does
  not see them, and relevance ranking cannot promise "latest" without
  `order="recent"`.
- The report carries: facts ranked and pinned, TTL closures, lessons
  retired, edges and lessons applied, proposals queued, skipped proposals
  with reasons, contradictions found, pending merges, stale state keys.

## Phase 2 state machine (what `memory_health()` shows)

- Each eligible episode (curated `decision|result|error|note`) has a status:
  `pending` -> `claimed` -> `done`, or `failed` -> back to `pending` with
  `attempts+1`; after 3 failures `quarantined` (`consolidation_quarantined`).
  `consolidation_lag` counts pending episodes; nothing is skipped by a
  cursor any more.
- `consolidation_legacy_unknown`: episodes below the pre-v6 cursor whose
  outcome is unknown. They are NOT reprocessed automatically; the operator
  runs `sleep.py --requeue-legacy` (or `--requeue-before N`) from the shell
  to put them back in `pending`.

## What needs a human (or main agent)

- `contradictions`: reported, never auto-resolved. Inspect the cited edge
  ids with `graph_query(entity)` and fix with `memory_assert_fact` or
  `memory_retract_fact(edge_id, reason)`.
- Quarantined proposals (`pending_proposals`, list in `proposals`): the
  LLM proposed a value that contradicts a fact asserted by a person or an
  agent. The asserted fact stays active until you decide with
  `memory_resolve_proposal(proposal_id, decision="accept"|"reject",
  reason="...")`. Accept creates the extracted edge and closes the conflict;
  reject keeps a trace. Rows live in the `fact_proposals` table.
- Candidate lessons (`lessons_candidate`): lessons extracted by the LLM are
  stored with `candidate=1` and stay out of STATE and compiled context
  until someone uses them (`memory_lesson_used(lesson_id)`) or promotes them
  (`memory_promote_lesson(lesson_id, reason)`). See them with
  `memory_get_lessons(include_candidates=true)`.
- Pending entity merges: gray-zone pairs (score 0.82 - 0.94). The LLM may
  accept only pairs with score >= 0.82; lower-scored accepts are closed as
  `distinct`. Judge with `memory_resolve_merge(queue_id, decision)` where
  decision is `accept | reject | distinct` (`distinct` closes the case for
  good). Merges are reversible.
- Facts needing review (`facts_needing_review`): their source episode was
  corrected after the fact was asserted. Re-check and re-assert or retract.
- Stale working-state keys (older than 7 days) and expired keys
  (`state_keys_expired`): confirm still relevant or clear them with
  `update_state(key="...", value="")` or `memory_task_complete`.

## Troubleshooting

Log: `~/vivamem/consolidate.log`. `skipped_no_runner` means no CLI answered
the probe (`memory_health()` -> `runner`): phase 1 still ran, episodes stay
`pending`, nothing is lost. `aborted_malformed_json` means the model
answered garbage: episodes go back to `pending` with `attempts+1` and are
retried next night; after three failures they are quarantined and counted.
`already_done` / `claimed_elsewhere` mean another process handled or holds
the same batch (idempotent batch keys).
