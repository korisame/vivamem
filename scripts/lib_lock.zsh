# VivaMem shared locking, timeout, free-space, and durability helpers for zsh.
# Requires a Python 3 interpreter (uses fcntl.flock, os.O_NOFOLLOW, statvfs).
# No PID files, no .reclaim directories: locks are released by the kernel on exit or SIGKILL.

_VM_LOCK_LIB_DIR="${0:A:h}"
_VM_ACTIVE_PID=""

_vm_default_py() {
  if [ -n "${VM_LOCK_PY:-}" ] && [ -x "${VM_LOCK_PY}" ]; then
    printf '%s\n' "$VM_LOCK_PY"
  elif [ -n "${PY:-}" ] && [ -x "${PY}" ]; then
    printf '%s\n' "$PY"
  elif [ -x "$HOME/vivamem/.venv/bin/python" ]; then
    printf '%s\n' "$HOME/vivamem/.venv/bin/python"
  elif command -v python3 >/dev/null 2>&1; then
    command -v python3
  else
    return 1
  fi
}

# Acquire one or more exclusive flock locks (in exact given order) and run cmd.
# Usage:
#   vm_with_lock [--exec] [--py <python>] [--log <path>] [--ts <ts>] [--fail-rc <n>]
#                --lock <lock_file> <timeout_s> [--lock <lock_file2> <timeout_s2> ...]
#                -- <cmd...>
vm_with_lock() {
  local do_exec=0 py_bin="" log_file="" ts_str="" fail_rc=1
  local -a lock_specs=()
  while [ $# -gt 0 ]; do
    case "$1" in
      --exec)
        do_exec=1
        shift
        ;;
      --py)
        py_bin="${2:-}"
        shift 2
        ;;
      --log)
        log_file="${2:-}"
        shift 2
        ;;
      --ts)
        ts_str="${2:-}"
        shift 2
        ;;
      --fail-rc)
        fail_rc="${2:-1}"
        shift 2
        ;;
      --lock)
        if [ $# -lt 3 ]; then
          echo "ERRORE: vm_with_lock --lock richiede <path> <timeout_s>" >&2
          return 2
        fi
        lock_specs+=("$2" "$3")
        shift 3
        ;;
      --)
        shift
        break
        ;;
      *)
        echo "ERRORE: vm_with_lock opzione sconosciuta: $1" >&2
        return 2
        ;;
    esac
  done

  if [ ${#lock_specs[@]} -lt 2 ] || [ $# -lt 1 ]; then
    echo "ERRORE: uso vm_with_lock --lock <path> <timeout_s> -- <cmd...>" >&2
    return 2
  fi

  if [ -z "$py_bin" ]; then
    py_bin="$(_vm_default_py)" || {
      echo "ERRORE: python3 non trovato per vm_with_lock" >&2
      return 1
    }
  fi

  local py_code='
import errno, fcntl, os, signal, stat, subprocess, sys, time

os.umask(0o077)
log_file = sys.argv[1]
ts_str = sys.argv[2]
fail_rc = int(sys.argv[3])
n_locks = int(sys.argv[4])
idx = 5
locks = []
for _ in range(n_locks):
    locks.append((sys.argv[idx], float(sys.argv[idx + 1])))
    idx += 2
cmd = sys.argv[idx:]

def write_err(msg: str) -> None:
    cur_ts = ts_str or time.strftime("%Y-%m-%d %H:%M:%S")
    line = f"[{cur_ts}] {msg}\n"
    sys.stderr.write(f"{msg}\n")
    sys.stderr.flush()
    if log_file:
        try:
            parent = os.path.dirname(log_file)
            if parent:
                os.makedirs(parent, mode=0o700, exist_ok=True)
            if not os.path.islink(log_file):
                lfd = os.open(log_file, os.O_CREAT | os.O_WRONLY | os.O_APPEND | os.O_NOFOLLOW, 0o600)
                try:
                    os.fchmod(lfd, 0o600)
                    os.write(lfd, line.encode("utf-8", errors="replace"))
                finally:
                    os.close(lfd)
        except OSError:
            pass

fds = []
try:
    for lock_path, timeout_s in locks:
        parent = os.path.dirname(lock_path)
        if parent:
            os.makedirs(parent, mode=0o700, exist_ok=True)
        if os.path.islink(lock_path):
            write_err(f"ERRORE: lock path e symlink, rifiutato: {lock_path}")
            sys.exit(fail_rc)
        flags = os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW
        try:
            fd = os.open(lock_path, flags, 0o600)
        except OSError as exc:
            write_err(f"ERRORE: apertura lock fallita ({lock_path}): {exc}")
            sys.exit(fail_rc)
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            os.close(fd)
            write_err(f"ERRORE: lock path non regolare, rifiutato: {lock_path}")
            sys.exit(fail_rc)
        try:
            os.fchmod(fd, 0o600)
        except OSError:
            pass
        deadline = time.monotonic() + max(0.0, timeout_s)
        acquired = False
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                acquired = True
                break
            except OSError as exc:
                if exc.errno not in (errno.EAGAIN, errno.EACCES, errno.EWOULDBLOCK):
                    os.close(fd)
                    write_err(f"ERRORE: flock fallito ({lock_path}): {exc}")
                    sys.exit(fail_rc)
            if timeout_s <= 0.0 or time.monotonic() >= deadline:
                break
            time.sleep(0.1)
        if not acquired:
            os.close(fd)
            write_err(f"ERRORE: lock gia attivo in {lock_path}")
            sys.exit(fail_rc)
        os.set_inheritable(fd, True)
        fds.append(fd)

    # pass_fds keeps the flock held even if this wrapper receives SIGKILL.
    proc = subprocess.Popen(cmd, pass_fds=tuple(fds), close_fds=True)

    def _fwd(signum, _frame):
        try:
            proc.send_signal(signum)
        except ProcessLookupError:
            pass

    for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
        signal.signal(sig, _fwd)

    while True:
        try:
            rc = proc.wait()
            break
        except InterruptedError:
            continue
    sys.exit(rc)
finally:
    for fd in fds:
        try:
            os.close(fd)
        except OSError:
            pass
'
  local n_locks=$(( ${#lock_specs[@]} / 2 ))
  if [ "$do_exec" = "1" ]; then
    exec "$py_bin" -c "$py_code" "$log_file" "$ts_str" "$fail_rc" "$n_locks" "${lock_specs[@]}" "$@"
  else
    setopt localtraps
    local cpid rc=0
    "$py_bin" -c "$py_code" "$log_file" "$ts_str" "$fail_rc" "$n_locks" "${lock_specs[@]}" "$@" &
    cpid=$!
    trap 'if [ -n "$cpid" ]; then kill -TERM "$cpid" 2>/dev/null || true; wait "$cpid" 2>/dev/null || true; fi; exit 143' TERM
    trap 'if [ -n "$cpid" ]; then kill -INT "$cpid" 2>/dev/null || true; wait "$cpid" 2>/dev/null || true; fi; exit 130' INT
    trap 'if [ -n "$cpid" ]; then kill -HUP "$cpid" 2>/dev/null || true; wait "$cpid" 2>/dev/null || true; fi; exit 129' HUP
    wait "$cpid" || rc=$?
    return "$rc"
  fi
}

# Persistent single-shell lock holder using a Python coprocess pipe + flock.
# Closing the pipe (via vm_release_lock, EXIT, or SIGKILL) releases the lock automatically.
_VM_LOCK_COPROC_PID=""
_VM_LOCK_CTRL_FD=""

vm_acquire_lock() {
  local lock_file="${1:-}"
  local timeout_s="${2:-0}"
  if [ -z "$lock_file" ]; then
    echo "ERRORE: vm_acquire_lock richiede <lock_file> [timeout_s]" >&2
    return 2
  fi
  local py_bin
  py_bin="$(_vm_default_py)" || {
    echo "ERRORE: python3 non trovato per vm_acquire_lock" >&2
    return 1
  }

  local fifo_dir fifo_in fifo_out lock_status=""
  fifo_dir="$(mktemp -d "${TMPDIR:-/tmp}/vivamem-lockctl.XXXXXX")" || return 1
  fifo_in="$fifo_dir/in"
  fifo_out="$fifo_dir/out"
  mkfifo -m 600 "$fifo_in" "$fifo_out" || { rm -rf "$fifo_dir"; return 1; }

  "$py_bin" -c '
import errno, fcntl, os, stat, sys, time

os.umask(0o077)
lock_path, timeout_s, in_p, out_p = sys.argv[1], float(sys.argv[2]), sys.argv[3], sys.argv[4]
fd = -1
try:
    parent = os.path.dirname(lock_path)
    if parent:
        os.makedirs(parent, mode=0o700, exist_ok=True)
    if os.path.islink(lock_path):
        with open(out_p, "w", encoding="utf-8") as oh:
            oh.write("ERR:symlink\n")
        sys.exit(1)
    fd = os.open(lock_path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    st = os.fstat(fd)
    if not stat.S_ISREG(st.st_mode):
        with open(out_p, "w", encoding="utf-8") as oh:
            oh.write("ERR:not_regular\n")
        sys.exit(1)
    os.fchmod(fd, 0o600)
    deadline = time.monotonic() + max(0.0, timeout_s)
    acquired = False
    while True:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            acquired = True
            break
        except OSError as exc:
            if exc.errno not in (errno.EAGAIN, errno.EACCES, errno.EWOULDBLOCK):
                with open(out_p, "w", encoding="utf-8") as oh:
                    oh.write(f"ERR:{exc}\n")
                sys.exit(1)
        if timeout_s <= 0.0 or time.monotonic() >= deadline:
            break
        time.sleep(0.1)
    if not acquired:
        with open(out_p, "w", encoding="utf-8") as oh:
            oh.write("BUSY\n")
        sys.exit(1)
    with open(out_p, "w", encoding="utf-8") as oh:
        oh.write("OK\n")
        oh.flush()
    with open(in_p, "rb") as ih:
        ih.read(1)
finally:
    if fd >= 0:
        try:
            os.close(fd)
        except OSError:
            pass
' "$lock_file" "$timeout_s" "$fifo_in" "$fifo_out" </dev/null >/dev/null 2>&1 &
  local holder_pid=$!

  if ! IFS= read -r lock_status < "$fifo_out"; then
    lock_status="ERR:eof"
  fi
  if [ "$lock_status" != "OK" ]; then
    rm -rf "$fifo_dir" 2>/dev/null || true
    wait "$holder_pid" 2>/dev/null || true
    echo "ERRORE: impossibile acquisire lock $lock_file ($lock_status)" >&2
    return 1
  fi
  local ctrl_fd=""
  exec {ctrl_fd}>"$fifo_in"
  rm -rf "$fifo_dir" 2>/dev/null || true
  _VM_LOCK_CTRL_FD="$ctrl_fd"
  _VM_LOCK_COPROC_PID="$holder_pid"
  return 0
}

vm_release_lock() {
  if [ -n "${_VM_LOCK_CTRL_FD:-}" ]; then
    exec {_VM_LOCK_CTRL_FD}>&- 2>/dev/null || true
    _VM_LOCK_CTRL_FD=""
  fi
  if [ -n "${_VM_LOCK_COPROC_PID:-}" ]; then
    wait "$_VM_LOCK_COPROC_PID" 2>/dev/null || true
    _VM_LOCK_COPROC_PID=""
  fi
  return 0
}

# Run a command in a new process group with a hard wall-clock timeout and signal forwarding.
# Returns 124 on timeout, 128+sig on signal, or child exit code.
vm_run_with_timeout() {
  setopt localtraps
  local secs="${1:-}"
  shift
  if [ -z "$secs" ] || [ $# -lt 1 ]; then
    echo "ERRORE: uso vm_run_with_timeout <secs> <cmd...>" >&2
    return 2
  fi
  local py_bin
  py_bin="$(_vm_default_py)" || {
    echo "ERRORE: python3 non trovato per vm_run_with_timeout" >&2
    return 1
  }

  local py_code='
import os, signal, subprocess, sys

timeout_s = float(sys.argv[1])
cmd = sys.argv[2:]
proc = subprocess.Popen(cmd, start_new_session=True)

def _kill_group(sig):
    try:
        os.killpg(proc.pid, sig)
    except ProcessLookupError:
        pass

def _on_signal(signum, _frame):
    _kill_group(signum)
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        _kill_group(signal.SIGKILL)
        try:
            proc.wait(timeout=2)
        except Exception:
            pass
    sys.exit(128 + signum)

for s in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
    signal.signal(s, _on_signal)

try:
    rc = proc.wait(timeout=timeout_s)
    sys.exit(rc)
except subprocess.TimeoutExpired:
    _kill_group(signal.SIGTERM)
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        _kill_group(signal.SIGKILL)
        try:
            proc.wait(timeout=2)
        except Exception:
            pass
    sys.exit(124)
'
  local cpid rc=0
  "$py_bin" -c "$py_code" "$secs" "$@" &
  cpid=$!
  _VM_ACTIVE_PID="$cpid"
  trap 'if [ -n "$cpid" ]; then kill -TERM "$cpid" 2>/dev/null || true; wait "$cpid" 2>/dev/null || true; fi; _VM_ACTIVE_PID=""; exit 143' TERM
  trap 'if [ -n "$cpid" ]; then kill -INT "$cpid" 2>/dev/null || true; wait "$cpid" 2>/dev/null || true; fi; _VM_ACTIVE_PID=""; exit 130' INT
  trap 'if [ -n "$cpid" ]; then kill -HUP "$cpid" 2>/dev/null || true; wait "$cpid" 2>/dev/null || true; fi; _VM_ACTIVE_PID=""; exit 129' HUP
  wait "$cpid" || rc=$?
  _VM_ACTIVE_PID=""
  return "$rc"
}

# Check free disk space via statvfs (same syscall as df) on nearest existing parent of path.
# Prints error to stderr and returns 1 if free bytes < required bytes.
vm_check_free_space() {
  local target_path="${1:-}"
  local required_bytes="${2:-0}"
  local label="${3:-$target_path}"
  local py_bin
  py_bin="$(_vm_default_py)" || return 1
  "$py_bin" - "$target_path" "$required_bytes" "$label" <<'PYEOF'
import os, shutil, sys
target, req_s, label = sys.argv[1], sys.argv[2], sys.argv[3]
req = max(0, int(req_s))
probe = os.path.abspath(target)
while not os.path.exists(probe):
    parent = os.path.dirname(probe)
    if parent == probe:
        break
    probe = parent
free_b = shutil.disk_usage(probe).free
if free_b < req:
    print(f"Spazio libero insufficiente su {label} ({probe}): disponibili={free_b} richiesti={req}", file=sys.stderr)
    sys.exit(1)
PYEOF
}
