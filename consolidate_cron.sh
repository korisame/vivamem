#!/bin/zsh
# VivaMem sleep cycle notturno (fase 1 deterministica + fase 2 LLM su CLI
# abbonamento). Non tocca mai gli episodi raw.
export PATH="/Applications/ChatGPT.app/Contents/Resources/codex-cli/bin:${HOME}/.local/bin:${HOME}/.npm-global/bin:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin"
if [ -S "$HOME/.vivamem/embed.sock" ]; then
  export VIVAMEM_EMBED_SOCKET="$HOME/.vivamem/embed.sock"
fi
BASE="${VIVAMEM_HOME:-$HOME/vivamem}"
LOG="$BASE/consolidate.log"
if [ -f "$LOG" ] && [ "$(($(wc -c < "$LOG")))" -gt 1048576 ]; then
  mv -f "$LOG" "$LOG.1"
fi
ts="$(date '+%Y-%m-%d %H:%M:%S')"
out="$(cd "$BASE" && ./.venv/bin/python sleep.py --nightly 2>&1)"
echo "[$ts] $out" >> "$LOG"
dist="$(cd "$BASE" && ./.venv/bin/python sleep.py --distill-bulk 2>&1)"
echo "[$ts] distill-bulk: $dist" >> "$LOG"
arch="$(cd "$BASE" && ./.venv/bin/python sleep.py --archive-bulk 7 2>&1)"
echo "[$ts] archive-bulk: $arch" >> "$LOG"
