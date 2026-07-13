# VivaMem 2.0 — Integration guide

One MCP server, every agent. Paths below assume the repo at `~/vivamem`
and data at `~/.vivamem` (override with `VIVAMEM_HOME`, `VIVAMEM_DB`,
`VIVAMEM_STATE`).

Env knobs (all consumers): `VIVAMEM_NAMESPACE` (default agent identity for
writes, D16), `VIVAMEM_DB`, `VIVAMEM_STATE`.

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

Optional: `hooks/context_guard.py` on UserPromptSubmit nags to checkpoint
and restart when the context estimate passes 70%. NOT recommended with
auto-compact enabled: its byte-based estimate badly overshoots on
tool-heavy transcripts, and the PreCompact dump already makes compaction
lossless. Disabled by default.

## Codex CLI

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

## Claude Desktop

`claude_desktop_config.json` > `mcpServers`:

```json
"vivamem": {"command": "/Users/<you>/vivamem/.venv/bin/python",
            "args": ["/Users/<you>/vivamem/server.py"],
            "env": {"VIVAMEM_NAMESPACE": "desktop"}}
```

## Any other MCP client

Point the client at the same command (`.venv/bin/python server.py` over
stdio, or `--http` for a URL). Give each consumer its own
`VIVAMEM_NAMESPACE` and, if it supports a system prompt, the operating
protocol: start with memory_get_state, remember decisions, assert facts
on state changes.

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

Data is agent-scoped (episodes, lessons, working state); the knowledge
graph is deliberately SHARED (one world model). `VIVAMEM_NAMESPACE` in a
consumer's MCP env makes every write default to that identity, and
`memory_recall(only_namespace=true)` scopes reads on demand. Explicit
`agent` params always win over the namespace.

## Skills

`install.sh` syncs `skills/vivamem-*` into `~/.claude/skills` and
`~/.codex/skills`: memory-write (when/how to write), context-compile
(stable/volatile artifacts + caching), sleep-cycle (nightly ops),
graph-query (entities, neighborhoods, point-in-time).
