#!/bin/zsh
# VivaMem nightly sleep cycle (deterministic phase 1 + optional LLM phase 2 on
# a subscription CLI). Never touches raw episodes. Paths are derived from the
# script location so it works wherever you cloned the repo.
HERE="$(cd "$(dirname "$0")" && pwd)"
DATA="${VIVAMEM_HOME:-$HOME/.vivamem}"
export PATH="$HOME/.local/bin:$HOME/.npm-global/bin:/usr/local/bin:/usr/bin:/bin"
ts="$(date '+%Y-%m-%d %H:%M:%S')"
out="$(cd "$HERE" && ./.venv/bin/python sleep.py --nightly 2>&1)"
echo "[$ts] $out" >> "$HERE/consolidate.log"
