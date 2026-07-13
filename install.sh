#!/bin/zsh
# VivaMem 2.0 installer (macOS). Idempotent. Run from the repo directory.
#   ./install.sh            # venv, deps, DB init, skills, cron
#   ./install.sh --dry-run  # show what would happen
set -e
HERE="$(cd "$(dirname "$0")" && pwd)"
DATA="${VIVAMEM_HOME:-$HOME/.vivamem}"
DRYRUN="" ; [[ "$1" == "--dry-run" ]] && DRYRUN=1
run() { if [[ -n "$DRYRUN" ]]; then echo "[dry-run] $*"; else "$@"; fi }

echo "== VivaMem 2.0 install (repo: $HERE, data: $DATA)"

# 1. venv + deps
if [[ ! -d "$HERE/.venv" ]]; then
  run python3 -m venv "$HERE/.venv"
fi
run "$HERE/.venv/bin/pip" install -q "mcp>=1.2" tiktoken

# 2. data dir + DB init (schema is created on first open; never destructive)
run mkdir -p "$DATA/state" "$HERE/backups"
run "$HERE/.venv/bin/python" -c "import sys; sys.path.insert(0,'$HERE'); \
from core import VivaMem; print(VivaMem().stats())"

# 3. skills -> Claude Code + Codex (kept in sync)
for dst in "$HOME/.claude/skills" "$HOME/.codex/skills"; do
  if [[ -d "$(dirname "$dst")" ]]; then
    run mkdir -p "$dst"
    for s in "$HERE"/skills/vivamem-*; do
      run rsync -a --delete "$s" "$dst/"
    done
    echo "   skills -> $dst"
  fi
done

# 4. nightly sleep cycle (launchd)
PLIST="$HOME/Library/LaunchAgents/com.vivamem.consolidate.plist"
if [[ ! -f "$PLIST" && -z "$DRYRUN" ]]; then
  cat > "$PLIST" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>
  <key>Label</key><string>com.vivamem.consolidate</string>
  <key>ProgramArguments</key><array><string>$HERE/consolidate_cron.sh</string></array>
  <key>StartCalendarInterval</key><dict><key>Hour</key><integer>3</integer><key>Minute</key><integer>30</integer></dict>
  <key>StandardErrorPath</key><string>$HERE/consolidate.launchd.log</string>
</dict></plist>
EOF
  launchctl load "$PLIST"
  echo "   launchd com.vivamem.consolidate loaded (03:30)"
else
  echo "   launchd plist already present (or dry-run), skipped"
fi

# 5. MCP registration snippets (copy-paste, per consumer)
cat <<EOF

== Register the MCP server in your clients (see INTEGRATION.md for all):
Claude Code:
  claude mcp add vivamem -- "$HERE/.venv/bin/python" "$HERE/server.py"
Codex CLI (~/.codex/config.toml):
  [mcp_servers.vivamem]
  command = "$HERE/.venv/bin/python"
  args = ["$HERE/server.py"]
Optional per-consumer namespace: add env VIVAMEM_NAMESPACE=<name>.
Session hooks (recommended): see INTEGRATION.md section "Hooks".
EOF
echo "== done"
