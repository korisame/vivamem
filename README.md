# VivaMem 2.0 — Stateless Agent Memory Ecosystem

Shared, self-improving memory for AI agents (Claude Code, Codex CLI,
Claude Desktop, n8n, any MCP client) on a single SQLite file. Replaces
context-window compaction with a lossless archive plus a deterministic,
token-budgeted context compiler.

**Core principle: context is a COMPILED ARTIFACT, not preserved history.**
Every model call receives a deterministically built context under a fixed
token budget. Raw history lives on disk and is never summarized
destructively.

## Components

| # | Component | What it does |
|---|---|---|
| 1 | Context Compiler (`compiler.py`) | Pure function over the DB: stable block (protocol, lessons, facts, working state; byte-deterministic, prompt-cache friendly) + volatile tail (task, RRF recall, turns, recitation), hard token budget with item-boundary truncation and restorable pointers |
| 2 | Temporal Knowledge Graph (`graph.py`) | Typed entities + bi-temporal edges on pure SQLite. Deterministic 5-tier entity resolution (strong keys, aliases, normalized names, fuzzy with numeric guard), gray-zone merge queue, recursive-CTE neighborhoods, point-in-time queries |
| 3 | 4-Type Memory (`core.py`) | Episodic (append-only, FTS5), semantic (the graph), procedural (lessons), working state (per-agent key-value, in-place, stale markers) |
| 4 | Sleep Cycle (`sleep.py`) | Nightly two-phase consolidation: deterministic maintenance + cheap-model extraction (episodic to semantic) with strict JSON validation, capped confidence, full provenance, carry-over cursor |
| 5 | Model Router (`router.py`) | Task-kind policy across SUBSCRIPTION CLIs (claude, codex): cheap tier for background jobs, frontier never hit by automation; failover with health cache, JSONL telemetry |
| 6 | MCP Server (`server.py`) | One FastMCP server, stdio or streamable HTTP. Tools: memory_remember, memory_recall, memory_get_episode, memory_assert_fact, memory_get_facts, memory_add_lesson, memory_get_lessons, memory_get_state, update_state, memory_consolidate, compile_context, graph_query, memory_stats. Per-consumer namespaces via VIVAMEM_NAMESPACE |

Zero external infrastructure: Python 3.11+, SQLite WAL, FastMCP, optional
tiktoken. No paid APIs anywhere: LLM-assisted steps run on subscription
CLIs and degrade gracefully when absent.

## Install

Requirements: macOS, Python 3.11+, and at least one subscription CLI
(Claude Code and/or Codex CLI). No paid API keys.

```bash
git clone https://github.com/korisame/vivamem.git ~/vivamem
cd ~/vivamem && ./install.sh          # add --dry-run to preview first
```

`install.sh` is idempotent: it creates a local venv, installs deps
(`mcp`, `tiktoken`), initializes the SQLite DB under `~/.vivamem` (never
destructive), syncs the `vivamem-*` skills into `~/.claude/skills` and
`~/.codex/skills`, and registers a nightly launchd job. It then prints
the exact MCP-registration snippet for each client.

### Install with Claude Code

Open Claude Code in the cloned folder and ask it to install VivaMem. It
will read `install.sh`, `INTEGRATION.md`, and `RUNBOOK.md` and drive the
whole setup (venv, MCP registration, hooks) for you:

```
claude
> Install VivaMem in this repo following install.sh and INTEGRATION.md,
> then register the MCP server for Claude Code.
```

Then register the MCP server in your clients: see INTEGRATION.md
(Claude Code, Codex CLI, Claude Desktop, n8n/HTTP),
including session hooks that inject per-agent state at session start,
guard the context window, and checkpoint raw transcripts before
compaction. Operations: RUNBOOK.md.

## Tests

```bash
cd ~/vivamem
for t in test_vivamem test_compiler test_graph test_state test_sleep \
         test_router test_namespace; do .venv/bin/python $t.py | tail -1; done
```

All suites use throwaway DBs and mock LLM runners; production data is
never touched.

## Measured (Apple Silicon, real data)

- compile_context: ~0.2 ms; 15K hard cap vs 60-120K tokens of naive
  full-history at 40 turns; stable block cacheable (0.1x input price)
- recall (BM25 + RRF): < 1 ms p95 at thousands of episodes
- graph: assert_edge ~3 ms (with entity resolution), 2-hop neighborhood
  ~0.5 ms at hundreds of entities
- sleep cycle phase 2: ~10K input tokens/night on a cheap model
