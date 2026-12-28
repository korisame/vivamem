#!/bin/zsh
# VivaMem 2.0 installer (macOS). Idempotent. Run from the repo directory.
#   ./install.sh            # venv, deps, DB init, skills, cron
#   ./install.sh --dry-run  # show what would happen
set -e
umask 077
HERE="$(cd "$(dirname "$0")" && pwd)"
DATA="${VIVAMEM_HOME:-$HOME/.vivamem}"
VENV="$HERE/.venv"          # PKG-01: definito PRIMA di ogni uso (era indefinito)
DRYRUN="" ; [[ "$1" == "--dry-run" ]] && DRYRUN=1
run() { if [[ -n "$DRYRUN" ]]; then echo "[dry-run] $*"; else "$@"; fi }

echo "== VivaMem 3.2 install (repo: $HERE, data: $DATA, venv: $VENV)"

# 1. venv + deps, dal LOCKFILE (riproducibile). requirements.lock e' il pip
#    freeze della venv verificata; pyproject.toml dichiara i vincoli minimi.
if [[ ! -d "$VENV" ]]; then
  run python3 -m venv "$VENV"
fi
if [[ -f "$HERE/requirements.lock" ]]; then
  run "$VENV/bin/pip" install -q -r "$HERE/requirements.lock"
else
  echo "   requirements.lock assente: installo i vincoli minimi da pyproject"
  run "$VENV/bin/pip" install -q "mcp>=1.2" tiktoken
fi

# 2. data dir + DB init (schema is created on first open; never destructive)
run mkdir -p "$DATA/state" "$HERE/backups"
[[ ! -L "$DATA" ]] && run chmod 700 "$DATA"
[[ ! -L "$DATA/state" ]] && run chmod 700 "$DATA/state"
[[ ! -L "$HERE/backups" ]] && run chmod 700 "$HERE/backups"
run "$VENV/bin/python" -c 'import sys; sys.path.insert(0, sys.argv[1]); from core import VivaMem; print(VivaMem().stats())' "$HERE"
for dbf in "$DATA/memory.db" "$DATA/bulk_archive.db" "$DATA/STATE.md"; do
  [[ -f "$dbf" && ! -L "$dbf" ]] && run chmod 600 "$dbf"
done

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
  mkdir -p "$HOME/Library/Logs/VivaMem"
  cat > "$PLIST" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>
  <key>Label</key><string>com.vivamem.consolidate</string>
  <key>ProgramArguments</key><array><string>$HERE/consolidate_cron.sh</string></array>
  <key>StartCalendarInterval</key><dict><key>Hour</key><integer>3</integer><key>Minute</key><integer>30</integer></dict>
  <key>StandardOutPath</key><string>$HOME/Library/Logs/VivaMem/vivamem-consolidate.log</string>
  <key>StandardErrorPath</key><string>$HOME/Library/Logs/VivaMem/vivamem-consolidate.log</string>
</dict></plist>
EOF
  chmod 600 "$PLIST"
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

# --- VivaMem 3: ramo semantico opzionale ------------------------------------
# Senza queste dipendenze VivaMem funziona identico, solo senza il quarto ramo
# del retrieval. La misura storica (+4 punti di hit rate, astensione da 0,60 a
# 0,80) e' del golden set privato del 2026-07-31 e non e' riproducibile qui.
# Il modello va in cache huggingface (HF_HOME) con una procedura SEPARATA e
# online (RUNBOOK.md, "Ramo semantico"): questo installer NON scarica modelli
# e non indicizza. La prontezza si verifica con `embed.py --readiness`.
# Nota pinning dipendenze opzionali: mantenere model2vec e numpy allineati a
# requirements.lock (es. model2vec==0.8.2, numpy==2.5.1, sqlite-vec==0.1.9) o
# verificare gli hash nel lockfile prima di aggiornare.
echo "Installo le dipendenze del ramo semantico opzionale (sqlite-vec, model2vec, numpy)..."
run "$VENV/bin/pip" install --quiet "sqlite-vec==0.1.9" model2vec numpy || \
  echo "  (saltato: VivaMem funziona lo stesso, ramo semantico spento)"
run "$VENV/bin/python" embed.py --readiness || \
  echo "  ramo semantico NON pronto: vedi RUNBOOK.md, sezione 'Ramo semantico'"

# --- Identita' obbligatoria dei consumatori ---------------------------------
# Da v3 una scrittura senza VIVAMEM_NAMESPACE viene RIFIUTATA: in un archivio
# condiviso da cinque agenti una scrittura non attribuita non e' recuperabile.
cat <<'NOTE'

IMPORTANTE: ogni consumatore MCP deve dichiarare chi e'.
  Claude Code   ~/.claude.json        env: {"VIVAMEM_NAMESPACE": "claude-code"}
  Codex         ~/.codex/config.toml  env = { VIVAMEM_NAMESPACE = "codex" }
  Hermes        ~/.hermes/config.yaml env: {VIVAMEM_NAMESPACE: hermes}
E il backup notturno:
  crontab -l | { cat; echo "20 3 * * * $PWD/backup_cron.sh"; } | crontab -
NOTE
