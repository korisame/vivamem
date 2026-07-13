---
name: vivamem-sleep-cycle
description: Operate the VivaMem nightly consolidation (sleep cycle). Use when asked about memory maintenance, nightly reports, pending entity merges, stale working state, or when running a deep consolidation on demand.
---

# VivaMem: sleep cycle operations

Nightly job (launchd, 03:30) that turns raw episodes into structure.
Phase 1 is deterministic; phase 2 uses a cheap model on subscription CLIs
(claude -p haiku, codex exec fallback). Episodes are never modified.

## On-demand

- Fast deterministic pass: `memory_consolidate()` (promotes hot facts,
  retires unused lessons, regenerates all STATE files, WAL checkpoint).
- Deep pass with extraction: `memory_consolidate(deep=true)` (1-3 min,
  uses cheap-model quota; proposals are applied with confidence cap 0.6,
  agent 'sleep-cycle', full provenance).

## Reading the nightly report

`memory_recall("sleep-report", kind="event", k=1)` returns the latest
report episode: counters for promoted facts, retired lessons, applied
edges/lessons, skipped proposals, contradictions found, pending merges,
stale working-state keys.

## What needs a human (or main agent)

- `contradictions`: reported, never auto-resolved. Inspect the cited edge
  ids with graph_query and fix with memory_assert_fact.
- pending merges: gray-zone entity pairs (score 0.80-0.92). The LLM can
  only accept those the score also supports (>= 0.85); the rest wait.
  Inspect via the report; judge from Python:
  `VivaMem().graph.judge_merge(queue_id, accept=True|False)`.
- stale working-state keys (older than 7 days): confirm still relevant or
  clear them with `update_state(key, '')`.

## Troubleshooting

Log: `~/vivamem/consolidate.log`. `skipped_no_runner` means no CLI was
available: phase 1 still ran, batch is carried over by cursor, nothing
is lost. `aborted_malformed_json` means the model answered garbage: same
guarantee, it will retry next night.
