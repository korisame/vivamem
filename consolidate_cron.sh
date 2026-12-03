#!/bin/zsh
# VivaMem sleep cycle notturno (fase 1 deterministica + fase 2 LLM su CLI
# abbonamento). Non tocca mai gli episodi raw. Vedi DESIGN_4.md.
export PATH="/Applications/ChatGPT.app/Contents/Resources/codex-cli/bin:${HOME}/.local/bin:${HOME}/.npm-global/bin:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin"
ts="$(date '+%Y-%m-%d %H:%M:%S')"
BASE="${VIVAMEM_HOME:-$HOME/vivamem}"
out="$(cd "$BASE" && ./.venv/bin/python sleep.py --nightly 2>&1)"
echo "[$ts] $out" >> "$BASE/consolidate.log"
