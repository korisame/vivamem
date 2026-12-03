# VivaMem 2.0 — Integration guide

One MCP server, every agent. Paths below assume the repo at `~/vivamem`
and data at `~/.vivamem` (override with `VIVAMEM_HOME`, `VIVAMEM_DB`,
`VIVAMEM_STATE`).

Env knobs (all consumers): `VIVAMEM_NAMESPACE` (default agent identity for
writes, D16), `VIVAMEM_DB`, `VIVAMEM_STATE`, `VIVAMEM_EMBED_ENCODE` (opt-in
of THAT process to the semantic branch: it loads the embedding model,
about 1 GiB resident per process; default off, `memory_health()` and
`memory_recall` never load it otherwise. Set it in at most one server
registration, after the index exists; never in hooks. RUNBOOK, "Ramo
semantico").

## Claude Code

```bash
claude mcp add vivamem -- ~/vivamem/.venv/bin/python ~/vivamem/server.py
```

Hooks in `~/.claude/settings.json` (SessionStart injects per-agent STATE,
PreCompact/SessionEnd dump raw before any compaction):

```json
"SessionStart":      [{"hooks": [{"type": "command", "command": "VIVAMEM_AGENT=claude-code python3 ~/vivamem/hooks/session_start.py", "timeout": 10}]}],
"PreCompact":        [{"hooks": [{"type": "command", "command": "python3 ~/vivamem/hooks/session_dump.py", "timeout": 15}]}],
"SessionEnd":        [{"hooks": [{"type": "command", "command": "python3 ~/vivamem/hooks/session_dump.py", "timeout": 15}]}]
```

Optional: `hooks/context_guard.py` on UserPromptSubmit asks the agent to run
`memory_task_checkpoint(reason="compaction")` and restart when the context
estimate passes 70%. NOT recommended with auto-compact enabled: its
byte-based estimate badly overshoots on tool-heavy transcripts, and the
PreCompact dump already captures the transcript delta. Retired from the
default setup on 2026-06-12.

## Codex CLI

For the shared authenticated local HTTP service, follow
[LOCAL_HTTP.md](LOCAL_HTTP.md). The stdio registration below remains an
alternative; register only one transport under the `vivamem` name.

`~/.codex/config.toml`:

```toml
[mcp_servers.vivamem]
command = "/Users/<you>/vivamem/.venv/bin/python"
args = ["/Users/<you>/vivamem/server.py"]
startup_timeout_sec = 60
# optional: [mcp_servers.vivamem.env]  VIVAMEM_NAMESPACE = "codex"
```

`~/.codex/hooks.json` (SessionStart, JSON additionalContext is handled
automatically by the hook via CODEX_HOME detection):

```json
{"hooks": {"SessionStart": [{"matcher": "startup|resume", "hooks": [
  {"type": "command", "command": "VIVAMEM_AGENT=codex /Users/<you>/vivamem/.venv/bin/python /Users/<you>/vivamem/hooks/session_start.py", "timeout": 15}]}]}}
```

Note: editing hooks.json changes its trust hash; Codex may ask to
re-approve hooks on next start.

## Claude Desktop / Cowork

`claude_desktop_config.json` > `mcpServers`:

```json
"vivamem": {"command": "/Users/<you>/vivamem/.venv/bin/python",
            "args": ["/Users/<you>/vivamem/server.py"],
            "env": {"VIVAMEM_NAMESPACE": "cowork"}}
```

## OpenClaw

```bash
openclaw mcp add vivamem -- ~/vivamem/.venv/bin/python ~/vivamem/server.py
```

Plus the operating protocol in the workspace AGENTS.md (start with
memory_get_state, remember decisions, assert facts on business changes).

## n8n / remote agents (HTTP transport)

Not installed by default (no consumer yet). When needed:

```bash
~/vivamem/.venv/bin/python ~/vivamem/server.py --http --port 8765
```

Streamable-HTTP MCP endpoint on `http://127.0.0.1:8765/mcp`. In n8n use
the MCP Client node pointed at that URL. Keep it bound to localhost; put
an auth proxy in front before ever exposing it beyond the machine. For an
always-on service, wrap the command in a launchd plist with
`VIVAMEM_NAMESPACE=n8n` in `EnvironmentVariables` (template: copy
com.vivamem.consolidate.plist and swap ProgramArguments).

## Per-agent namespaces (D16)

Data is agent-labelled (episodes, lessons, working state); the knowledge
graph is deliberately SHARED (one world model). `VIVAMEM_NAMESPACE` in a
consumer's MCP env makes every write default to that identity, and
`memory_recall(agent="codex")` restricts reads on demand: the filter applies
to every retrieval branch and to context neighbours. Explicit `agent`
params always win over the namespace. Labels are ATTRIBUTION, not access
control: any consumer can read any agent's data. Writes from names outside
`KNOWN_AGENTS` (server.py) get a `warning` and are counted in
`memory_health()`; `VIVAMEM_STRICT_AGENTS=1` rejects them.

## Transcript capture

`hooks/session_dump.py` (PreCompact, SessionEnd) reads the transcript from
the last ingested byte offset, appends the complete new delta to
`~/.vivamem/transcripts/<agent>-<sid12>-<hash8>.log` (original text,
unredacted, file mode 0600, directory 0700, kept indefinitely) and stores
redacted 4000-char chunks as `bulk` episodes searchable with
`memory_search_transcripts(query, session_id)`. Running the hook twice
without new lines writes nothing. The archive is written first (framed
segment, fsync) and the DB transaction second; on start the hook
reconciles file and ledger under a per-archive `flock`, so a crash between
the two is repaired on the next run without duplicates or holes. A missing
or truncated archive is reported by `memory_health()` (`transcripts.archives`)
and repaired only by an explicit `hooks/session_dump.py --repair <archive>`.
Only hosts that pass `transcript_path` get this (Claude Code); Codex and
Hermes are index-only. Hook errors are recorded in `memory_health()` under
`hooks`.

## Skills

`install.sh` syncs `skills/vivamem-*` into `~/.claude/skills` and
`~/.codex/skills`: memory-write (when/how to write, checkpoint vs
completion, capture contract), context-compile (stable/volatile artifacts,
measured budget, one startup owner), sleep-cycle (nightly ops, proposals,
candidate lessons), graph-query (entities, neighborhoods, valid-time and
known-at). `test_skills_contract.py` checks offline that every
`tool(param=...)` they mention exists in `server.py`.
