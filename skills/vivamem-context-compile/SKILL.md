---
name: vivamem-context-compile
description: Build a deterministic, token-budgeted context from VivaMem with compile_context. Use when starting work on a task that needs memory context, when briefing a sub-agent, or when a session restarts and needs to resume cheaply.
---

# VivaMem: compiling context

Context is a COMPILED ARTIFACT, not preserved history. `compile_context`
returns a deterministic context measured on the rendered text under a token
budget.

```
compile_context(agent, task, query, turns_json, budget, task_id)
-> { stable, volatile, total_tokens, section_sum_tokens, token_counter,
     budget, stable_hash, warnings[], sources{}, omitted{}, sections[] }
```

## One startup owner, one memory payload

- If the prompt already contains a `<vivamem-state>` block, the session
  hook has injected STATE: do NOT call `memory_get_state` again and do not
  compile a second stable block. Use targeted `memory_recall(query)` for
  details.
- Otherwise call `memory_get_state(agent)` exactly once at the start, or
  compile once with `compile_context` if you also need recall in the same
  payload. Never append repeated stable context.

## The two artifacts

- `stable`: protocol + lessons + facts + working state. Depends only on the
  agent and the database, never on the task text: byte-identical while the
  memory does not change (verify with `stable_hash`). Keys of tasks
  (`task:<id>:*`) are collapsed into one pointer line here; the current
  task's keys appear in the volatile task section when you pass `task_id`.
- `volatile`: task frame + task facts (entities named in task and query) +
  retrieved episodes + recent turns + a final task recitation. Append per
  call AFTER the stable block. Never edit the stable block mid-session.

## Budget: measured, not promised

- `total_tokens` is the count of the rendered text (`stable` + separator +
  `volatile`). `token_counter` says how it was counted: `tiktoken:o200k_base`
  is exact for OpenAI-style tokenizers; `heuristic:utf8-bytes` is an upper
  bound (bytes, never chars/4). With the heuristic the real token count is
  lower, never higher.
- 15000 is a default, not a guarantee that the block fits a given host:
  whether a stable prefix can be placed where the host caches it depends on
  the host. Check `total_tokens` against the window you actually have.
- If the budget cannot hold even the minimal artifact, the call returns an
  error instead of an over-budget context. Raise the budget or shorten the
  agent protocol.
- `sources` lists the episode ids (`ep`), fact ids and lesson ids rendered
  per section; `omitted` lists what was dropped for budget. Follow the
  pointer lines (`(+12 more: memory_recall("..."))`) on demand instead of
  raising the budget.

## Identity

- Pass an explicit `agent` unless the server namespace has been verified
  for this consumer (`memory_health()` counts writes from unknown agents).
- Namespaces and `agent` labels are ATTRIBUTION, not an ACL or a project
  id: the store is shared by design. Filters restrict what you retrieve,
  they do not restrict what others can read.

## How to use

1. Starting a task: `compile_context(agent="codex", task="<goal, constraints,
   done condition>", query="<keywords about the entities involved>")`.
2. Briefing a sub-agent: put `stable` at the top of its prompt, `volatile`
   after it, then your instructions. Lower `budget` (>= 500) for
   cheap-model sub-agents and read `token_counter` before trusting the fit.
3. Resuming after restart: if `<vivamem-state>` is present, start from it;
   call `compile_context` only when you need recall too.
