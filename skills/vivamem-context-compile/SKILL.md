---
name: vivamem-context-compile
description: Build a deterministic, token-budgeted context from VivaMem with compile_context. Use when starting work on a task that needs memory context, when briefing a sub-agent, or when a session restarts and needs to resume cheaply.
---

# VivaMem: compiling context

Context is a COMPILED ARTIFACT, not preserved history. `compile_context`
returns a deterministic context under a fixed token budget (default 15K).

```
compile_context(agent, task, query, turns_json, budget)
-> { stable, volatile, total_tokens, stable_hash, sections[] }
```

## The two artifacts

- `stable`: protocol + lessons + facts + working state. Byte-identical
  while the underlying memory does not change (verify with `stable_hash`).
  Place it ONCE at the very start of a session or sub-agent prompt: it is
  prompt-cache friendly (no timestamps, immutable sort keys).
- `volatile`: task frame + retrieved episodes + recent turns + a final
  task recitation. Append per call AFTER the stable block. Never edit the
  stable block mid-session: that would invalidate the cache prefix.

## How to use

1. Starting a task: `compile_context(agent='', task='<goal, constraints,
   done condition>', query='<keywords about the entities involved>')`.
2. Briefing a sub-agent: put `stable` at the top of its prompt, `volatile`
   after it, then your instructions. The budget guarantees it fits.
3. Resuming after restart: the session hook already injects STATE; call
   compile_context only when you need recall too.
4. Sections show fill state like `[s5 recall 3210/5000]`. Items dropped
   for budget leave a pointer line, e.g. `(+12 more: memory_recall(...))`:
   follow it on demand instead of raising the budget.
5. Budget: keep 15K default. Lower it (>= 2000) for cheap-model sub-agents.
