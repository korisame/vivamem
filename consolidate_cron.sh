#!/bin/zsh
# VivaMem sleep cycle notturno (fase 1 deterministica + fase 2 LLM su CLI
# abbonamento). Non tocca mai gli episodi raw.
set -euo pipefail
umask 077
export PATH="/Applications/ChatGPT.app/Contents/Resources/codex-cli/bin:$HOME/.local/bin:$HOME/.npm-global/bin:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin"
if [ -S "$HOME/.vivamem/embed.sock" ]; then
  export VIVAMEM_EMBED_SOCKET="$HOME/.vivamem/embed.sock"
fi

SCRIPT_DIR="${0:A:h}"
BASE="${VIVAMEM_HOME:-$SCRIPT_DIR}"
LOG="${VIVAMEM_CONSOLIDATE_LOG:-${VIVAMEM_HOME:-${HOME}/vivamem}/consolidate.log}"
DEFAULT_LOCK="$HOME/.vivamem/state/consolidate.lock"
LOCK_FILE="${VIVAMEM_CONSOLIDATE_LOCK:-$DEFAULT_LOCK}"
if [ -n "${VIVAMEM_MAINTENANCE_LOCK:-}" ]; then
  MAINTENANCE_LOCK="$VIVAMEM_MAINTENANCE_LOCK"
elif [ -n "${VIVAMEM_CONSOLIDATE_LOCK:-}" ] && [ "${VIVAMEM_CONSOLIDATE_LOCK:A}" != "${DEFAULT_LOCK:A}" ]; then
  MAINTENANCE_LOCK="$(dirname "$LOCK_FILE")/maintenance.lock"
else
  MAINTENANCE_LOCK="$HOME/.vivamem/state/maintenance.lock"
fi
MAINT_TIMEOUT="${VIVAMEM_MAINTENANCE_LOCK_TIMEOUT:-600}"
STEP_TIMEOUT="${VIVAMEM_CONSOLIDATE_STEP_TIMEOUT:-1800}"
VENV_PY="${VIVAMEM_PYTHON:-$BASE/.venv/bin/python}"

if [ -x "$VENV_PY" ]; then
  PY="$VENV_PY"
elif command -v python3 >/dev/null 2>&1; then
  PY="$(command -v python3)"
else
  echo "[$(date '+%Y-%m-%d %H:%M:%S')] ERROR python3 non trovato" >&2
  exit 1
fi

source "$SCRIPT_DIR/scripts/lib_lock.zsh"

# Acquire consolidate.lock first (fail fast if already running), then shared
# maintenance.lock (wait up to 600s for backup_cron.sh started at 03:20).
if [ "${_VIVAMEM_CONSOLIDATE_LOCKED:-0}" != "1" ]; then
  export _VIVAMEM_CONSOLIDATE_LOCKED=1
  vm_with_lock --exec --py "$PY" --log "$LOG" --ts "$(date '+%Y-%m-%d %H:%M:%S')" \
    --lock "$LOCK_FILE" 0 \
    --lock "$MAINTENANCE_LOCK" "$MAINT_TIMEOUT" \
    -- /bin/zsh "${0:A}" "$@"
fi

# From here both flock locks are held by the kernel.
mkdir -p "$(dirname "$LOG")"
if [ -L "$LOG" ]; then
  echo "[$(date '+%Y-%m-%d %H:%M:%S')] ERROR log path e symlink, rifiutato: $LOG" >&2
  exit 1
fi
if [ -f "$LOG" ] && [ "$(($(wc -c < "$LOG")))" -gt 1048576 ]; then
  mv -f "$LOG" "$LOG.1"
  chmod 600 "$LOG.1"
fi
touch "$LOG"
chmod 600 "$LOG"

cleanup() {
  if [ -n "${_VM_ACTIVE_PID:-}" ]; then
    kill -TERM "$_VM_ACTIVE_PID" 2>/dev/null || true
    wait "$_VM_ACTIVE_PID" 2>/dev/null || true
    _VM_ACTIVE_PID=""
  fi
}
trap cleanup EXIT
trap 'exit 143' TERM
trap 'exit 130' INT
trap 'exit 129' HUP

overall_rc=0
run_step() {
  local label="$1"
  shift
  local step_ts rc=0
  step_ts="$(date '+%Y-%m-%d %H:%M:%S')"
  echo "[$step_ts] START ${label}" >> "$LOG"
  local prev_pwd="$PWD"
  cd "$BASE" || {
    echo "[$step_ts] ERROR cd $BASE fallito" >> "$LOG"
    overall_rc=1
    return 0
  }
  unset _VIVAMEM_CONSOLIDATE_LOCKED
  vm_run_with_timeout "$STEP_TIMEOUT" "$@" >> "$LOG" 2>&1 || rc=$?
  export _VIVAMEM_CONSOLIDATE_LOCKED=1
  cd "$prev_pwd" >/dev/null 2>&1 || true
  step_ts="$(date '+%Y-%m-%d %H:%M:%S')"
  echo "[$step_ts] END ${label} (rc=$rc)" >> "$LOG"
  if [ "$rc" -ne 0 ]; then
    echo "[$step_ts] ERROR ${label} fallito (rc=$rc)" >> "$LOG"
    overall_rc=1
  fi
}

run_step "nightly" "$PY" sleep.py --nightly
run_step "distill-bulk" "$PY" sleep.py --distill-bulk
run_step "archive-bulk" "$PY" sleep.py --archive-bulk 7

exit "$overall_rc"
