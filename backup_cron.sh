#!/bin/zsh
# VivaMem - snapshot notturno con strip FTS5 su staging e delta zstd (--patch-from --long=29).
#
# Strategia:
#   1. VACUUM INTO parametrizzato su staging temporaneo (mai sul DB vivo) + integrity_check.
#   2. Salva DDL esatto di tabelle virtuali FTS5 e trigger collegati, li rimuove
#      solo dalla copia di staging (mantenendo episode_chunk_vec vec0 intatto)
#      e esegue VACUUM.
#   3. Calcola schema_hash canonico, conteggi righe e checksum per tabella.
#   4. Mantiene una baseline no-FTS ogni 30 giorni (o se manca, se la catena ha
#      >= 30 patch, o se cambia schema_hash):
#        memory-base-YYYYMMDD.db.zst  (zstd -19 --long=29)
#        memory-patch-YYYYMMDD-from-BASE.zst (zstd --patch-from --long=29 -3)
#        bulk-base-YYYYMMDD.db.zst
#        bulk-patch-YYYYMMDD-from-BASE.zst
#   5. Auto-verifica immediata: decomprime base/patch, controlla SHA-256 == staging no-FTS.
#   6. fsync file temp -> rename atomico -> append+fsync manifest.jsonl -> fsync dir.
#   7. Retention sicura (KEEP_DAYS=30): mai tocca *pre-migration*, *pre-v3*, *pre-arch*;
#      ruota le vecchie catene base+patch solo quando una base verificata piu' nuova
#      copre l'intera finestra di retention.
#   8. Esegue session_dump.py --compress-cold solo se il flag esiste nel file.
#
# Nota audit 2026-09-06 (RAW-11): nessuna cancellazione automatica su
# ~/.vivamem/transcripts/*.log (retention indefinita).
#
# Installazione (una volta):
#   crontab -l | { cat; echo "20 3 * * * $HOME/vivamem/backup_cron.sh"; } | crontab -

set -euo pipefail
umask 077
export PATH="/opt/homebrew/bin:/usr/local/bin:/usr/sbin:$PATH"

SCRIPT_DIR="${0:A:h}"
DEFAULT_DEST="$HOME/.vivamem/backups"
DB="${VIVAMEM_DB:-$HOME/.vivamem/memory.db}"
BULK_DB="${VIVAMEM_BULK_DB:-$(dirname "$DB")/bulk_archive.db}"
DEST="${VIVAMEM_BACKUP_DIR:-$DEFAULT_DEST}"
LOG="${VIVAMEM_BACKUP_LOG:-$(dirname "$DB")/backup.log}"
VERIFY_STAMP="${VIVAMEM_VERIFY_STAMP:-$DEST/.restore-verify-stamp}"
KEEP_DAYS="${VIVAMEM_KEEP_DAYS:-30}"
MAX_PATCH_CHAIN="${VIVAMEM_MAX_PATCH_CHAIN:-30}"
TODAY="${VIVAMEM_BACKUP_DATE:-$(date '+%Y%m%d')}"
TS="${VIVAMEM_BACKUP_TS:-$(date '+%Y%m%d-%H%M%S')}"
VENV_PY="${VIVAMEM_PYTHON:-$HOME/vivamem/.venv/bin/python}"
SESSION_DUMP="${VIVAMEM_SESSION_DUMP:-$SCRIPT_DIR/hooks/session_dump.py}"
RESTORE_SCRIPT="${VIVAMEM_RESTORE_SCRIPT:-$SCRIPT_DIR/restore_backup.sh}"
LSOF_BIN="/usr/sbin/lsof"

SQL_TIMEOUT="${VIVAMEM_SQL_TIMEOUT:-300}"
ZSTD_TIMEOUT="${VIVAMEM_ZSTD_TIMEOUT:-600}"
SESSION_DUMP_TIMEOUT="${VIVAMEM_SESSION_DUMP_TIMEOUT:-600}"
WEEKLY_VERIFY_TIMEOUT="${VIVAMEM_WEEKLY_VERIFY_TIMEOUT:-900}"
MAINT_TIMEOUT="${VIVAMEM_MAINTENANCE_LOCK_TIMEOUT:-600}"

LOCK_FILE="${VIVAMEM_BACKUP_LOCK:-$DEST/.backup.lock}"
if [ -n "${VIVAMEM_MAINTENANCE_LOCK:-}" ]; then
  MAINTENANCE_LOCK="$VIVAMEM_MAINTENANCE_LOCK"
elif [ -n "${VIVAMEM_BACKUP_DIR:-}" ] && [ "${VIVAMEM_BACKUP_DIR:A}" != "${DEFAULT_DEST:A}" ]; then
  MAINTENANCE_LOCK="$DEST/.maintenance.lock"
else
  MAINTENANCE_LOCK="$HOME/.vivamem/state/maintenance.lock"
fi

if [ -x "$VENV_PY" ]; then
  PY="$VENV_PY"
elif command -v python3 >/dev/null 2>&1; then
  PY="$(command -v python3)"
else
  echo "[$TS] ERRORE: python3 non trovato" >&2
  exit 1
fi

if ! "$PY" -c 'from compression import zstd' >/dev/null 2>&1; then
  err_msg="ERRORE: $PY non supporta 'from compression import zstd' (richiesto Python 3.14+)"
  echo "[$TS] $err_msg" >&2
  exit 1
fi

for tool in sqlite3 zstd; do
  if ! command -v "$tool" >/dev/null 2>&1; then
    echo "[$TS] ERRORE: tool richiesto mancante: $tool" >&2
    exit 1
  fi
done

if ! [[ "$TODAY" =~ ^[0-9]{8}$ ]]; then
  echo "[$TS] ERRORE: VIVAMEM_BACKUP_DATE non valida: $TODAY" >&2
  exit 1
fi

if [ ! -f "$SCRIPT_DIR/scripts/lib_lock.zsh" ]; then
  echo "[$TS] ERRORE: helper mancante: $SCRIPT_DIR/scripts/lib_lock.zsh" >&2
  exit 1
fi
source "$SCRIPT_DIR/scripts/lib_lock.zsh"

# Acquire backup.lock first (fail fast if already running), then shared
# maintenance.lock so backup (03:20) and consolidate (03:30) never overlap.
if [ "${_VIVAMEM_BACKUP_LOCKED:-0}" != "1" ]; then
  export _VIVAMEM_BACKUP_LOCKED=1
  vm_with_lock --exec --py "$PY" --log "$LOG" --ts "$TS" \
    --lock "$LOCK_FILE" 0 \
    --lock "$MAINTENANCE_LOCK" "$MAINT_TIMEOUT" \
    -- /bin/zsh "${0:A}" "$@"
fi

# From here both flock locks are held by the kernel; safe to touch dirs and rotate log.
if [ -L "$DEST" ]; then
  echo "[$TS] ERRORE: DEST e' symlink, rifiutato: $DEST" >&2
  exit 1
fi
if [ -L "$LOG" ]; then
  echo "[$TS] ERRORE: LOG e' symlink, rifiutato: $LOG" >&2
  exit 1
fi
mkdir -p "$DEST" "$(dirname "$LOG")"
chmod 700 "$DEST" 2>/dev/null || true

if [ -f "$LOG" ] && [ "$(($(wc -c < "$LOG")))" -gt 1048576 ]; then
  mv -f "$LOG" "$LOG.1"
  chmod 600 "$LOG.1"
fi
touch "$LOG"
chmod 600 "$LOG"

log_msg() {
  echo "[$TS] $1" >> "$LOG"
}

redact_file_snippet() {
  local fpath="$1"
  local limit="${2:-240}"
  [ -s "$fpath" ] || return 0
  "$PY" - "$fpath" "$limit" <<'PYEOF'
import re, sys
from pathlib import Path

p, lim_s = sys.argv[1], sys.argv[2]
lim = int(lim_s)
raw = Path(p).read_text(encoding="utf-8", errors="replace")
patterns = [
    re.compile(r"\bBearer\s+[A-Za-z0-9._~+/=-]{8,}", re.IGNORECASE),
    re.compile(r"\bsk-[A-Za-z0-9_-]{12,}"),
    re.compile(r"\bgh[pousr]_[A-Za-z0-9]{12,}"),
    re.compile(r"\bAIza[0-9A-Za-z_-]{20,}"),
    re.compile(r"\bxox[baprs]-[A-Za-z0-9-]{10,}"),
    re.compile(r"\bAKIA[0-9A-Z]{16}\b"),
    re.compile(r"(?i)\b(api[_-]?key|token|secret|password)\s*([:=])\s*[^\s,;\"']+"),
]
def redact(text: str) -> str:
    text = text.replace("\r", " ").replace("\n", " ")
    for i, pat in enumerate(patterns):
        if i == len(patterns) - 1:
            text = pat.sub(r"\1\2[REDACTED]", text)
        elif i == 0:
            text = pat.sub("Bearer [REDACTED]", text)
        else:
            text = pat.sub("[REDACTED]", text)
    return " ".join(text.split())[:lim]

print(redact(raw))
PYEOF
}

redact_string() {
  local text="$1"
  local limit="${2:-240}"
  printf '%s' "$text" | "$PY" - "$limit" <<'PYEOF'
import re, sys

lim = int(sys.argv[1])
raw = sys.stdin.read()
patterns = [
    re.compile(r"\bBearer\s+[A-Za-z0-9._~+/=-]{8,}", re.IGNORECASE),
    re.compile(r"\bsk-[A-Za-z0-9_-]{12,}"),
    re.compile(r"\bgh[pousr]_[A-Za-z0-9]{12,}"),
    re.compile(r"\bAIza[0-9A-Za-z_-]{20,}"),
    re.compile(r"\bxox[baprs]-[A-Za-z0-9-]{10,}"),
    re.compile(r"\bAKIA[0-9A-Z]{16}\b"),
    re.compile(r"(?i)\b(api[_-]?key|token|secret|password)\s*([:=])\s*[^\s,;\"']+"),
]
text = raw.replace("\r", " ").replace("\n", " ")
for i, pat in enumerate(patterns):
    if i == len(patterns) - 1:
        text = pat.sub(r"\1\2[REDACTED]", text)
    elif i == 0:
        text = pat.sub("Bearer [REDACTED]", text)
    else:
        text = pat.sub("[REDACTED]", text)
print(" ".join(text.split())[:lim])
PYEOF
}

WORK="$(mktemp -d "${TMPDIR:-/tmp}/vivamem-backup.XXXXXX")"
VERIFY_WORK=""
TMP_TARGETS=()
cleanup() {
  local f
  if [ -n "${_VM_ACTIVE_PID:-}" ]; then
    kill -TERM "$_VM_ACTIVE_PID" 2>/dev/null || true
    wait "$_VM_ACTIVE_PID" 2>/dev/null || true
    _VM_ACTIVE_PID=""
  fi
  for f in "${TMP_TARGETS[@]:-}"; do
    [ -n "$f" ] && rm -f "$f" 2>/dev/null || true
  done
  [ -n "$VERIFY_WORK" ] && rm -rf "$VERIFY_WORK" 2>/dev/null || true
  rm -rf "$WORK" 2>/dev/null || true
}
trap cleanup EXIT
trap 'exit 143' TERM
trap 'exit 130' INT
trap 'exit 129' HUP

log_err_file() {
  local label="$1"
  local err_file="$2"
  local snip=""
  if [ -s "$err_file" ]; then
    snip="$(redact_file_snippet "$err_file" 240)"
  fi
  if [ -n "$snip" ]; then
    log_msg "ERRORE: ${label}: ${snip}"
  else
    log_msg "ERRORE: ${label}"
  fi
}

backup_one() {
  local prefix="$1"   # memory | bulk
  local src_db="$2"
  local fts_csv="$3"

  if [ ! -f "$src_db" ]; then
    log_msg "SKIP $prefix: DB assente ($src_db)"
    return 0
  fi

  local src_bytes req_bytes err_f
  src_bytes="$("$PY" -c '
import os, sys
p = sys.argv[1]
tot = os.path.getsize(p)
wal = p + "-wal"
if os.path.exists(wal):
    tot += os.path.getsize(wal)
print(tot)
' "$src_db")"
  req_bytes=$(( src_bytes * 4 ))
  err_f="$WORK/${prefix}-cmd.err"
  : > "$err_f"

  if ! vm_check_free_space "$WORK" "$req_bytes" "WORK ($WORK)" 2>"$err_f"; then
    log_err_file "spazio insufficiente per staging $prefix" "$err_f"
    return 1
  fi
  if ! vm_check_free_space "$DEST" "$req_bytes" "DEST ($DEST)" 2>"$err_f"; then
    log_err_file "spazio insufficiente su DEST per $prefix" "$err_f"
    return 1
  fi

  local stage_full="$WORK/${prefix}-full.db"
  local stage_nofts="$WORK/${prefix}-nofts.db"
  local stage_meta="$WORK/${prefix}-stage.json"
  local base_raw="$WORK/${prefix}-base-raw.db"
  local check_raw="$WORK/${prefix}-check.db"
  local out_tmp="$WORK/${prefix}-out.zst"
  rm -f "$stage_full" "$stage_nofts" "$stage_meta" "$base_raw" "$check_raw" "$out_tmp"

  # Parametrized VACUUM INTO avoids SQL injection for paths containing quotes.
  if ! vm_run_with_timeout "$SQL_TIMEOUT" "$PY" - "$src_db" "$stage_full" <<'PYEOF' 2>"$err_f"
import sqlite3, sys
src_db, stage_full = sys.argv[1], sys.argv[2]
con = sqlite3.connect(src_db, timeout=30, isolation_level=None)
try:
    con.execute("PRAGMA busy_timeout=30000")
    con.execute("VACUUM INTO ?", (stage_full,))
finally:
    con.close()
PYEOF
  then
    log_err_file "VACUUM INTO fallito su $src_db" "$err_f"
    return 1
  fi

  local ic_full=""
  if ! ic_full="$(vm_run_with_timeout "$SQL_TIMEOUT" "$PY" - "$stage_full" <<'PYEOF' 2>"$err_f"
import pathlib, sqlite3, sys
uri = pathlib.Path(sys.argv[1]).resolve().as_uri() + "?mode=ro"
con = sqlite3.connect(uri, uri=True, timeout=30)
try:
    print(con.execute("PRAGMA integrity_check").fetchone()[0])
finally:
    con.close()
PYEOF
  )"; then
    log_err_file "integrity_check pre-strip comando fallito su $prefix" "$err_f"
    return 1
  fi
  if [ "$ic_full" != "ok" ]; then
    local ic_safe
    ic_safe="$(redact_string "$ic_full" 200)"
    log_msg "ERRORE: integrity_check pre-strip fallito su $prefix ($ic_safe)"
    return 1
  fi

  cp -f "$stage_full" "$stage_nofts"

  # Cattura DDL FTS5 + trigger collegati, rimuove FTS solo su staging, VACUUM,
  # poi calcola schema_hash canonico, conteggi righe, checksum e sceglie base vs patch.
  if ! vm_run_with_timeout "$((SQL_TIMEOUT + ZSTD_TIMEOUT))" "$PY" - "$prefix" "$stage_full" "$stage_nofts" "$fts_csv" "$DEST" "$TODAY" "$KEEP_DAYS" "$MAX_PATCH_CHAIN" "$stage_meta" "$ZSTD_TIMEOUT" <<'PYEOF' 2>"$err_f"
import datetime
import hashlib
import json
import os
import re
import sqlite3
import subprocess
import sys
from pathlib import Path

prefix, stage_full, stage_nofts, fts_csv, dest_str, today_str, keep_days_s, max_chain_s, meta_out, zstd_to_s = sys.argv[1:11]
target_fts = [t.strip() for t in fts_csv.split(",") if t.strip()]
dest = Path(dest_str)
today = datetime.date(int(today_str[:4]), int(today_str[4:6]), int(today_str[6:8]))
keep_days = int(keep_days_s)
max_chain = int(max_chain_s)
zstd_timeout = int(zstd_to_s)

def file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while True:
            chunk = fh.read(1024 * 1024)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()

def parse_date(s: str) -> datetime.date:
    return datetime.date(int(s[:4]), int(s[4:6]), int(s[6:8]))

def hash_val(h, v) -> None:
    if v is None:
        h.update(b"N;")
    elif isinstance(v, bool):
        h.update(b"B1;" if v else b"B0;")
    elif isinstance(v, int):
        b = str(v).encode("ascii")
        h.update(f"I{len(b)}:".encode("ascii") + b + b";")
    elif isinstance(v, float):
        b = repr(v).encode("ascii")
        h.update(f"F{len(b)}:".encode("ascii") + b + b";")
    elif isinstance(v, bytes):
        h.update(f"X{len(v)}:".encode("ascii") + v + b";")
    else:
        b = str(v).encode("utf-8", errors="surrogatepass")
        h.update(f"S{len(b)}:".encode("ascii") + b + b";")

con = sqlite3.connect(stage_nofts, timeout=30)
con.isolation_level = None
try:
    rows = con.execute(
        "SELECT type, name, tbl_name, sql FROM sqlite_master WHERE sql IS NOT NULL ORDER BY type, name"
    ).fetchall()

    bulk_layout = None
    if prefix == "bulk":
        r = con.execute(
            "SELECT type FROM sqlite_master WHERE name='bulk_episodes'"
        ).fetchone()
        bulk_layout = r[0] if r else "none"

    present_fts = []
    fts_tables_ddl = []
    for t, n, tbl, sql in rows:
        if t == "table" and n in target_fts:
            present_fts.append(n)
            fts_tables_ddl.append({"name": n, "tbl_name": tbl, "sql": sql})

    fts_triggers_ddl = []
    if present_fts:
        pat = re.compile(r"\b(" + "|".join(re.escape(x) for x in present_fts) + r")\b", re.IGNORECASE)
        for t, n, tbl, sql in rows:
            if t == "trigger" and pat.search(sql):
                fts_triggers_ddl.append({"name": n, "tbl_name": tbl, "sql": sql})

    for trig in fts_triggers_ddl:
        qname = trig["name"].replace('"', '""')
        con.execute(f'DROP TRIGGER IF EXISTS "{qname}"')
    for tbl in fts_tables_ddl:
        qname = tbl["name"].replace('"', '""')
        con.execute(f'DROP TABLE IF EXISTS "{qname}"')

    con.execute("VACUUM")
    ic = con.execute("PRAGMA integrity_check").fetchone()[0]
    if ic != "ok":
        raise RuntimeError(f"integrity_check post-strip fallito: {ic}")

    schema_rows = con.execute(
        "SELECT type, name, tbl_name, sql FROM sqlite_master "
        "WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite_%' "
        "ORDER BY type, name"
    ).fetchall()
    schema_canon = json.dumps(schema_rows, ensure_ascii=False, separators=(",", ":"))
    schema_hash = hashlib.sha256(schema_canon.encode("utf-8")).hexdigest()

    vtab_names = {
        n for (n, sql) in con.execute(
            "SELECT name, sql FROM sqlite_master WHERE type='table' AND sql IS NOT NULL"
        ).fetchall()
        if "USING " in sql.upper() and "CREATE VIRTUAL TABLE" in sql.upper()
    }
    tbl_rows = con.execute(
        "SELECT name, sql FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
    ).fetchall()
    row_counts = {}
    table_checksums = {}
    for name, sql in tbl_rows:
        if name in vtab_names:
            continue
        qn = name.replace('"', '""')
        row_counts[name] = con.execute(f'SELECT COUNT(*) FROM "{qn}"').fetchone()[0]
        is_without_rowid = bool(sql and "WITHOUT ROWID" in sql.upper())
        h = hashlib.sha256()
        if is_without_rowid:
            cur = con.execute(f'SELECT * FROM "{qn}"')
            all_rows = sorted(
                cur.fetchall(),
                key=lambda r: tuple("" if x is None else str(x) for x in r),
            )
            for row in all_rows:
                for val in row:
                    hash_val(h, val)
                h.update(b"\n")
        else:
            for row in con.execute(f'SELECT rowid, * FROM "{qn}" ORDER BY rowid'):
                for val in row:
                    hash_val(h, val)
                h.update(b"\n")
        table_checksums[name] = h.hexdigest()

    if prefix == "bulk" and bulk_layout == "view":
        try:
            row_counts["bulk_episodes"] = con.execute("SELECT COUNT(*) FROM bulk_episodes").fetchone()[0]
        except sqlite3.OperationalError:
            pass
finally:
    con.close()

raw_path = Path(stage_nofts)
full_path = Path(stage_full)
raw_sha = file_sha256(raw_path)
raw_bytes = raw_path.stat().st_size
full_bytes = full_path.stat().st_size

base_re = re.compile(rf"^{re.escape(prefix)}-base-(\d{{8}})\.db\.zst$")
bases = []
for p in dest.iterdir():
    m = base_re.match(p.name)
    if not m:
        continue
    bdate = m.group(1)
    mp = dest / f"{prefix}-base-{bdate}.meta.json"
    if not mp.exists():
        continue
    try:
        meta = json.loads(mp.read_text(encoding="utf-8"))
        if not isinstance(meta, dict):
            continue
    except Exception:
        continue
    bases.append((bdate, p, mp, meta))
bases.sort(key=lambda x: x[0], reverse=True)

mode = "base"
chosen_base = None
reason = "no_existing_base"

for bdate, bp, bmp, bmeta in bases:
    try:
        chk = subprocess.run(["zstd", "-tq", "--long=29", str(bp)], capture_output=True, timeout=zstd_timeout)
    except subprocess.TimeoutExpired:
        continue
    if chk.returncode != 0:
        continue
    chosen_base = (bdate, bp, bmp, bmeta)
    break

if chosen_base is not None:
    bdate, bp, bmp, bmeta = chosen_base
    b_dt = parse_date(bdate)
    age = (today - b_dt).days
    patch_re = re.compile(rf"^{re.escape(prefix)}-patch-(\d{{8}})-from-{re.escape(bdate)}\.zst$")
    patch_dates = sorted({
        m.group(1) for p in dest.iterdir()
        if (m := patch_re.match(p.name)) is not None and m.group(1) != today_str
    })
    if bmeta.get("schema_hash") != schema_hash:
        mode = "base"
        reason = f"schema_changed_from_{bdate}"
    elif age >= keep_days:
        mode = "base"
        reason = f"base_age_{age}d_ge_{keep_days}d"
    elif len(patch_dates) >= max_chain:
        mode = "base"
        reason = f"chain_len_{len(patch_dates)}_ge_{max_chain}"
    elif bdate == today_str:
        existing_deps = [
            p for p in dest.iterdir()
            if re.match(rf"^{re.escape(prefix)}-patch-\d{{8}}-from-{re.escape(bdate)}\.zst$", p.name)
        ]
        if existing_deps:
            mode = "patch"
            reason = f"same_day_base_has_deps_{bdate}"
        elif bmeta.get("raw_sha256") == raw_sha:
            mode = "noop"
            reason = f"unchanged_same_day_base_{bdate}"
        else:
            mode = "base"
            reason = f"refresh_same_day_base_{bdate}"
    elif bdate > today_str:
        mode = "base"
        reason = f"existing_base_in_future_{bdate}"
    else:
        mode = "patch"
        reason = f"delta_from_{bdate}_age_{age}d_chain_{len(patch_dates)}"

info = {
    "mode": mode,
    "reason": reason,
    "prefix": prefix,
    "date": today_str,
    "base_date": today_str if mode in ("base", "noop") else chosen_base[0],
    "base_file": (
        f"{prefix}-base-{today_str}.db.zst" if mode in ("base", "noop")
        else chosen_base[1].name
    ),
    "base_raw_sha256": (
        raw_sha if mode in ("base", "noop")
        else chosen_base[3].get("raw_sha256", "")
    ),
    "target_file": (
        f"{prefix}-base-{today_str}.db.zst" if mode in ("base", "noop")
        else f"{prefix}-patch-{today_str}-from-{chosen_base[0]}.zst"
    ),
    "target_meta": (
        f"{prefix}-base-{today_str}.meta.json" if mode in ("base", "noop")
        else f"{prefix}-patch-{today_str}-from-{chosen_base[0]}.meta.json"
    ),
    "schema_hash": schema_hash,
    "raw_sha256": raw_sha,
    "raw_bytes": raw_bytes,
    "full_pre_drop_bytes": full_bytes,
    "bulk_layout": bulk_layout,
    "dropped_fts_tables": present_fts,
    "fts_ddl": {
        "tables": fts_tables_ddl,
        "triggers": fts_triggers_ddl,
    },
    "row_counts": row_counts,
    "table_checksums": table_checksums,
}
Path(meta_out).write_text(json.dumps(info, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
PYEOF
  then
    log_err_file "preparazione staging/metadata fallita su $prefix" "$err_f"
    return 1
  fi

  local mode base_file base_raw_sha target_file target_meta raw_sha reason
  mode="$("$PY" -c 'import json,sys; print(json.load(open(sys.argv[1]))["mode"])' "$stage_meta")"
  base_file="$("$PY" -c 'import json,sys; print(json.load(open(sys.argv[1]))["base_file"])' "$stage_meta")"
  base_raw_sha="$("$PY" -c 'import json,sys; print(json.load(open(sys.argv[1]))["base_raw_sha256"])' "$stage_meta")"
  target_file="$("$PY" -c 'import json,sys; print(json.load(open(sys.argv[1]))["target_file"])' "$stage_meta")"
  target_meta="$("$PY" -c 'import json,sys; print(json.load(open(sys.argv[1]))["target_meta"])' "$stage_meta")"
  raw_sha="$("$PY" -c 'import json,sys; print(json.load(open(sys.argv[1]))["raw_sha256"])' "$stage_meta")"
  reason="$("$PY" -c 'import json,sys; print(json.load(open(sys.argv[1]))["reason"])' "$stage_meta")"

  if [ "$mode" = "noop" ]; then
    log_msg "OK $prefix noop ($target_file, $reason)"
    rm -f "$stage_full" "$stage_nofts"
    return 0
  fi

  if [ "$mode" = "patch" ]; then
    if ! vm_run_with_timeout "$ZSTD_TIMEOUT" zstd -d --long=29 -q -f "$DEST/$base_file" -o "$base_raw" 2>"$err_f"; then
      log_msg "WARN $prefix: decompressione base $base_file fallita, passo a nuova baseline"
      mode="base"
    else
      local actual_base_sha
      actual_base_sha="$(shasum -a 256 "$base_raw" | awk '{print $1}')"
      if [ -n "$base_raw_sha" ] && [ "$actual_base_sha" != "$base_raw_sha" ]; then
        log_msg "WARN $prefix: SHA-256 base $base_file non corrisponde, passo a nuova baseline"
        mode="base"
      fi
    fi
    if [ "$mode" = "base" ]; then
      base_file="${prefix}-base-${TODAY}.db.zst"
      target_file="$base_file"
      target_meta="${prefix}-base-${TODAY}.meta.json"
      reason="fallback_new_base_after_base_verify_failure"
      "$PY" - "$stage_meta" "$TODAY" "$base_file" "$target_file" "$target_meta" "$raw_sha" "$reason" <<'PYEOF'
import json, sys
p, d, bf, tf, tm, sha, rsn = sys.argv[1:8]
m = json.load(open(p, encoding="utf-8"))
m["mode"] = "base"
m["base_date"] = d
m["base_file"] = bf
m["base_raw_sha256"] = sha
m["target_file"] = tf
m["target_meta"] = tm
m["reason"] = rsn
open(p, "w", encoding="utf-8").write(json.dumps(m, ensure_ascii=False, indent=2) + "\n")
PYEOF
    fi
  fi

  if [ "$mode" = "base" ]; then
    if ! vm_run_with_timeout "$ZSTD_TIMEOUT" zstd -19 --long=29 -T0 -q -f "$stage_nofts" -o "$out_tmp" 2>"$err_f"; then
      log_err_file "zstd -19 --long=29 fallito su $prefix" "$err_f"
      return 1
    fi
    if ! vm_run_with_timeout "$ZSTD_TIMEOUT" zstd -tq --long=29 "$out_tmp" 2>"$err_f"; then
      log_err_file "zstd -tq fallito su baseline $prefix" "$err_f"
      return 1
    fi
    if ! vm_run_with_timeout "$ZSTD_TIMEOUT" zstd -d --long=29 -q -f "$out_tmp" -o "$check_raw" 2>"$err_f"; then
      log_err_file "decompressione di verifica baseline fallita su $prefix" "$err_f"
      return 1
    fi
  else
    if ! vm_run_with_timeout "$ZSTD_TIMEOUT" zstd --patch-from="$base_raw" --long=29 -3 -q -f "$stage_nofts" -o "$out_tmp" 2>"$err_f"; then
      log_err_file "zstd --patch-from fallito su $prefix ($target_file)" "$err_f"
      return 1
    fi
    if ! vm_run_with_timeout "$ZSTD_TIMEOUT" zstd -d --long=29 --patch-from="$base_raw" -q -f "$out_tmp" -o "$check_raw" 2>"$err_f"; then
      log_err_file "auto-verifica patch fallita in decompressione su $prefix ($target_file)" "$err_f"
      return 1
    fi
  fi

  local check_sha
  check_sha="$(shasum -a 256 "$check_raw" | awk '{print $1}')"
  if [ "$check_sha" != "$raw_sha" ]; then
    log_msg "ERRORE: SHA-256 verifica fallita su $prefix ($target_file): atteso=$raw_sha got=$check_sha"
    return 1
  fi

  local comp_bytes comp_sha
  comp_bytes="$(stat -f '%z' "$out_tmp")"
  comp_sha="$(shasum -a 256 "$out_tmp" | awk '{print $1}')"

  local dest_file="$DEST/$target_file"
  local dest_meta="$DEST/$target_meta"
  local dest_tmp="$DEST/.${target_file}.tmp.$$"
  local meta_tmp="$DEST/.${target_meta}.tmp.$$"
  TMP_TARGETS+=("$dest_tmp" "$meta_tmp")

  # Durable publish order:
  # fsync(dest_tmp) & fsync(meta_tmp) -> os.replace(dest_file) & os.replace(dest_meta)
  # -> append+fsync(manifest.jsonl) -> fsync(DEST dir).
  if ! "$PY" - "$out_tmp" "$dest_tmp" "$dest_file" "$stage_meta" "$meta_tmp" "$dest_meta" "$DEST/manifest.jsonl" "$TS" "$comp_bytes" "$comp_sha" "$DEST" <<'PYEOF' 2>"$err_f"
import json, os, sys

(
    out_tmp, dest_tmp, dest_file,
    stage_p, meta_tmp_p, dest_meta,
    manifest_p, ts, comp_bytes_s, comp_sha, dest_dir,
) = sys.argv[1:12]

def copy_and_fsync(src: str, dst: str, mode: int = 0o600) -> None:
    if os.path.lexists(dst):
        os.unlink(dst)
    sfd = os.open(src, os.O_RDONLY | os.O_NOFOLLOW)
    dfd = os.open(dst, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, mode)
    try:
        while True:
            buf = os.read(sfd, 1024 * 1024)
            if not buf:
                break
            view = memoryview(buf)
            off = 0
            while off < len(buf):
                off += os.write(dfd, view[off:])
        os.fchmod(dfd, mode)
        os.fsync(dfd)
    finally:
        os.close(sfd)
        os.close(dfd)

info = json.load(open(stage_p, encoding="utf-8"))
record = {
    "type": info["prefix"],
    "kind": info["mode"],
    "date": info["date"],
    "timestamp": ts,
    "base_date": info["base_date"],
    "base_file": info["base_file"],
    "file": info["target_file"],
    "reason": info["reason"],
    "schema_hash": info["schema_hash"],
    "raw_sha256": info["raw_sha256"],
    "raw_bytes": info["raw_bytes"],
    "full_pre_drop_bytes": info["full_pre_drop_bytes"],
    "compressed_bytes": int(comp_bytes_s),
    "compressed_sha256": comp_sha,
    "verified": True,
    "bulk_layout": info["bulk_layout"],
    "dropped_fts_tables": info["dropped_fts_tables"],
    "fts_ddl": info["fts_ddl"],
    "row_counts": info["row_counts"],
    "table_checksums": info["table_checksums"],
}

copy_and_fsync(out_tmp, dest_tmp, 0o600)

if os.path.lexists(meta_tmp_p):
    os.unlink(meta_tmp_p)
mfd = os.open(meta_tmp_p, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
try:
    payload = (json.dumps(record, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    view = memoryview(payload)
    off = 0
    while off < len(payload):
        off += os.write(mfd, view[off:])
    os.fchmod(mfd, 0o600)
    os.fsync(mfd)
finally:
    os.close(mfd)

if os.path.islink(dest_file) or os.path.islink(dest_meta):
    raise RuntimeError("dest_file o dest_meta e' un symlink")

os.replace(dest_tmp, dest_file)
os.replace(meta_tmp_p, dest_meta)

summary = {k: v for k, v in record.items() if k != "fts_ddl"}
line = (json.dumps(summary, ensure_ascii=False) + "\n").encode("utf-8")
if os.path.islink(manifest_p):
    raise RuntimeError("manifest.jsonl e' un symlink")
man_fd = os.open(manifest_p, os.O_CREAT | os.O_WRONLY | os.O_APPEND | os.O_NOFOLLOW, 0o600)
try:
    view = memoryview(line)
    off = 0
    while off < len(line):
        off += os.write(man_fd, view[off:])
    os.fchmod(man_fd, 0o600)
    os.fsync(man_fd)
finally:
    os.close(man_fd)

dir_fd = os.open(dest_dir, os.O_RDONLY)
try:
    os.fsync(dir_fd)
finally:
    os.close(dir_fd)
PYEOF
  then
    log_err_file "pubblicazione atomica fallita su $prefix ($target_file)" "$err_f"
    return 1
  fi

  rm -f "$stage_full" "$stage_nofts" "$stage_meta" "$base_raw" "$check_raw" "$out_tmp"
  local size_h
  size_h="$(du -h "$dest_file" | cut -f1)"
  log_msg "OK $prefix $mode $dest_file ($size_h, $reason)"
}

rotate_backups() {
  local err_f="$WORK/rotate.err"
  : > "$err_f"

  find "$DEST" \( -name 'memory-2*.db' -o -name 'memory-2*.db.zst' -o -name 'bulk_archive-2*.db' -o -name 'bulk_archive-2*.db.zst' \) \
       -type f -mtime "+$KEEP_DAYS" ! -name '*pre-migration*' ! -name '*pre-v3*' ! -name '*pre-arch*' -delete 2>/dev/null || true

  if ! vm_run_with_timeout "$ZSTD_TIMEOUT" "$PY" - "$DEST" "$TODAY" "$KEEP_DAYS" "$ZSTD_TIMEOUT" <<'PYEOF' 2>"$err_f"
import datetime
import re
import subprocess
import sys
from pathlib import Path

dest = Path(sys.argv[1])
today_s = sys.argv[2]
keep_days = int(sys.argv[3])
zstd_timeout = int(sys.argv[4])
today = datetime.date(int(today_s[:4]), int(today_s[4:6]), int(today_s[6:8]))
protected_tokens = ("pre-migration", "pre-v3", "pre-arch")

def is_protected(name: str) -> bool:
    return any(tok in name for tok in protected_tokens)

def parse_date(s: str) -> datetime.date:
    return datetime.date(int(s[:4]), int(s[4:6]), int(s[6:8]))

for prefix in ("memory", "bulk"):
    base_re = re.compile(rf"^{prefix}-base-(\d{{8}})\.db\.zst$")
    patch_re = re.compile(rf"^{prefix}-patch-(\d{{8}})-from-(\d{{8}})\.zst$")

    bases = {}
    for p in dest.iterdir():
        m = base_re.match(p.name)
        if m and not is_protected(p.name):
            bases[m.group(1)] = p

    if not bases:
        continue

    verified_bases = []
    for bdate, bp in sorted(bases.items(), reverse=True):
        mp = dest / f"{prefix}-base-{bdate}.meta.json"
        if mp.exists():
            try:
                chk = subprocess.run(["zstd", "-tq", "--long=29", str(bp)], capture_output=True, timeout=zstd_timeout)
            except subprocess.TimeoutExpired:
                continue
            if chk.returncode == 0:
                verified_bases.append(bdate)
    if not verified_bases:
        continue
    newest_verified_base = verified_bases[0]

    patches_by_base = {}
    for p in dest.iterdir():
        m = patch_re.match(p.name)
        if m and not is_protected(p.name):
            pdate, bdate = m.group(1), m.group(2)
            patches_by_base.setdefault(bdate, []).append((pdate, p))

    for bdate, bp in sorted(bases.items()):
        if bdate >= newest_verified_base:
            continue
        age_base = (today - parse_date(bdate)).days
        plist = patches_by_base.get(bdate, [])
        remaining = []
        for pdate, pp in plist:
            age_p = (today - parse_date(pdate)).days
            if age_p > keep_days:
                pp.unlink(missing_ok=True)
                (dest / f"{prefix}-patch-{pdate}-from-{bdate}.meta.json").unlink(missing_ok=True)
            else:
                remaining.append((pdate, pp))
        if age_base > keep_days and not remaining:
            bp.unlink(missing_ok=True)
            (dest / f"{prefix}-base-{bdate}.meta.json").unlink(missing_ok=True)
PYEOF
  then
    log_err_file "rotate_backups fallito" "$err_f"
    return 1
  fi
}

rotate_manifest() {
  local manifest="$DEST/manifest.jsonl"
  [ -f "$manifest" ] || return 0
  if [ -L "$manifest" ]; then
    log_msg "ERROR manifest_rotate: manifest.jsonl e' symlink"
    return 1
  fi
  local msize
  msize="$(stat -f '%z' "$manifest" 2>/dev/null || echo 0)"
  if [ "$msize" -le 524288 ]; then
    return 0
  fi
  local mtmp="$DEST/.manifest.jsonl.tmp.$$"
  TMP_TARGETS+=("$mtmp")
  if tail -n 200 "$manifest" > "$mtmp" && "$PY" - "$mtmp" "$manifest" "$DEST" <<'PYEOF'
import os, sys
mtmp, manifest, dest_dir = sys.argv[1:4]
fd = os.open(mtmp, os.O_RDONLY | os.O_NOFOLLOW)
try:
    os.fchmod(fd, 0o600)
    os.fsync(fd)
finally:
    os.close(fd)
os.replace(mtmp, manifest)
dfd = os.open(dest_dir, os.O_RDONLY)
try:
    os.fsync(dfd)
finally:
    os.close(dfd)
PYEOF
  then
    log_msg "OK manifest_rotate (bytes_before=$msize, kept=200)"
    return 0
  fi
  rm -f "$mtmp" 2>/dev/null || true
  log_msg "ERROR manifest_rotate fallito"
  return 1
}

rotate_launchagent_logs() {
  local log_dir=""
  if [ -n "${VIVAMEM_LAUNCHAGENT_LOG_DIR:-}" ]; then
    log_dir="$VIVAMEM_LAUNCHAGENT_LOG_DIR"
  elif [ -n "${VIVAMEM_BACKUP_DIR:-}" ] && [ "${VIVAMEM_BACKUP_DIR:A}" != "${DEFAULT_DEST:A}" ]; then
    return 0
  else
    log_dir="$HOME/Library/Logs/VivaMem"
  fi
  [ -d "$log_dir" ] || return 0

  # Note on copytruncate safety:
  # macOS launchd opens StandardOutPath/StandardErrorPath with O_APPEND (AP flag).
  # In-place truncation only stays hole-free if every active writer holds O_APPEND;
  # check lsof +fg first and skip truncating if any writer lacks AP (or lsof fails).
  local max_bytes=5242880
  local name log_f lsize ltmp append_ok
  for name in \
    vivamem-http.stderr.log \
    vivamem-http.stdout.log \
    vivamem-embed.stderr.log \
    vivamem-embed.stdout.log \
    vivamem-consolidate.log
  do
    log_f="$log_dir/$name"
    [ -f "$log_f" ] || continue
    [ -L "$log_f" ] && continue
    lsize="$(stat -f '%z' "$log_f" 2>/dev/null || echo 0)"
    if [ "$lsize" -le "$max_bytes" ]; then
      continue
    fi
    append_ok=0
    if "$PY" - "$LSOF_BIN" "$log_f" <<'PYEOF'
import subprocess, sys
lsof_bin, log_f = sys.argv[1], sys.argv[2]
try:
    proc = subprocess.run([lsof_bin, "+fg", "-n", "-P", "--", log_f], capture_output=True, text=True, timeout=15)
except Exception as exc:
    print(str(exc), file=sys.stderr)
    sys.exit(2)
if proc.returncode == 1 and not proc.stdout.strip():
    sys.exit(0)
if proc.returncode != 0:
    sys.exit(2)
lines = [ln for ln in proc.stdout.splitlines() if ln.strip()]
for ln in lines[1:]:
    cols = ln.split()
    if len(cols) < 6:
        continue
    fd_col = cols[3]
    flags_col = cols[5]
    # Check write/read-write descriptors (e.g. 1w, 2u).
    if fd_col.endswith(("w", "u")) and "AP" not in flags_col.replace(";", ",").split(","):
        print(f"writer_no_o_append:{cols[0]}:{cols[1]}:{fd_col}:{flags_col}", file=sys.stderr)
        sys.exit(3)
sys.exit(0)
PYEOF
    then
      append_ok=1
    else
      local chk_rc=$?
      if [ "$chk_rc" -eq 3 ]; then
        log_msg "WARN log_rotate skip $name (writer aperto senza O_APPEND)"
      else
        log_msg "WARN log_rotate skip $name (lsof +fg fallito, rc=$chk_rc)"
      fi
      continue
    fi
    if [ "$append_ok" -eq 1 ]; then
      ltmp="$log_dir/.${name}.1.tmp.$$"
      TMP_TARGETS+=("$ltmp")
      if cp "$log_f" "$ltmp" && chmod 600 "$ltmp" && "$PY" - "$ltmp" "$log_dir/${name}.1" "$log_dir" <<'PYEOF' && : > "$log_f" && chmod 600 "$log_f"; then
import os, sys
tmp_p, rot_p, d = sys.argv[1:4]
if os.path.islink(rot_p):
    raise RuntimeError(f"rotated log e' symlink: {rot_p}")
fd = os.open(tmp_p, os.O_RDONLY | os.O_NOFOLLOW)
try:
    os.fchmod(fd, 0o600)
    os.fsync(fd)
finally:
    os.close(fd)
os.replace(tmp_p, rot_p)
dfd = os.open(d, os.O_RDONLY)
try:
    os.fsync(dfd)
finally:
    os.close(dfd)
PYEOF
        log_msg "OK log_rotate $name (bytes_before=$lsize)"
      else
        rm -f "$ltmp" 2>/dev/null || true
        log_msg "ERROR log_rotate $name fallito"
        return 1
      fi
    fi
  done
  return 0
}

run_session_dump_compress_cold() {
  [ "${VIVAMEM_SKIP_SESSION_DUMP:-0}" = "1" ] && return 0
  [ -x "$PY" ] && [ -f "$SESSION_DUMP" ] || return 0
  grep -q -- '--compress-cold' "$SESSION_DUMP" || return 0

  local out_json="$WORK/session-dump-compress.json"
  local err_tmp="$WORK/session-dump-compress.err"
  local rc=0
  vm_run_with_timeout "$SESSION_DUMP_TIMEOUT" \
    env -u _VIVAMEM_BACKUP_LOCKED VIVAMEM_DB="$DB" VIVAMEM_BULK_DB="$BULK_DB" \
    "$PY" "$SESSION_DUMP" --compress-cold --days 7 --monthly-solid-days 30 \
    </dev/null >"$out_json" 2>"$err_tmp" || rc=$?

  if [ -s "$err_tmp" ]; then
    local err_snip
    err_snip="$(redact_file_snippet "$err_tmp" 240)"
    [ -n "$err_snip" ] && log_msg "WARN session_dump stderr: $err_snip"
  fi

  local check_msg="" check_rc=0
  check_msg="$("$PY" - "$out_json" "$err_tmp" "$rc" <<'PYEOF'
import json, os, re, sys
from pathlib import Path

out_p, err_p, rc_s = sys.argv[1:4]
rc = int(rc_s)

PATTERNS = [
    re.compile(r"\bBearer\s+[A-Za-z0-9._~+/=-]{8,}", re.IGNORECASE),
    re.compile(r"\bsk-[A-Za-z0-9_-]{12,}"),
    re.compile(r"\bgh[pousr]_[A-Za-z0-9]{12,}"),
    re.compile(r"\bAIza[0-9A-Za-z_-]{20,}"),
    re.compile(r"\bxox[baprs]-[A-Za-z0-9-]{10,}"),
    re.compile(r"\bAKIA[0-9A-Z]{16}\b"),
    re.compile(r"(?i)\b(api[_-]?key|token|secret|password)\s*([:=])\s*[^\s,;\"']+"),
]

def sanitize(s: str, limit: int = 240) -> str:
    text = str(s).replace("\r", " ").replace("\n", " ")
    for i, pat in enumerate(PATTERNS):
        if i == len(PATTERNS) - 1:
            text = pat.sub(r"\1\2[REDACTED]", text)
        elif i == 0:
            text = pat.sub("Bearer [REDACTED]", text)
        else:
            text = pat.sub("[REDACTED]", text)
    return " ".join(text.split())[:limit]

text = Path(out_p).read_text(encoding="utf-8", errors="replace").strip() if Path(out_p).exists() else ""
err_text = Path(err_p).read_text(encoding="utf-8", errors="replace").strip() if Path(err_p).exists() else ""

if rc != 0:
    print(f"rc={rc} detail={sanitize(err_text or text or 'nessun dettaglio')}")
    sys.exit(1)

if not text:
    print("rc=0 output JSON vuoto")
    sys.exit(1)

try:
    data = json.loads(text)
except Exception as exc:
    print(f"JSON invalido ({type(exc).__name__}): {sanitize(text)}")
    sys.exit(1)

errors = data.get("errors")
if errors:
    parts = []
    err_list = errors if isinstance(errors, list) else [errors]
    for item in err_list[:5]:
        if isinstance(item, dict):
            fname = os.path.basename(str(item.get("file", "")))
            emsg = sanitize(item.get("error", ""), 120)
            parts.append(f"{fname}:{emsg}")
        else:
            parts.append(sanitize(item, 120))
    print(f"errors_count={len(err_list)} " + "; ".join(parts))
    sys.exit(1)

warm_n = len(data.get("warm_compressed") or [])
cold_n = len(data.get("cold_packed") or [])
print(f"warm={warm_n} cold={cold_n} saved={data.get('bytes_saved', 0)}")
PYEOF
  )" || check_rc=$?

  if [ "$check_rc" -ne 0 ]; then
    log_msg "ERROR session_dump --compress-cold ($check_msg)"
    return 1
  fi
  log_msg "OK session_dump --compress-cold ($check_msg)"
  return 0
}

run_weekly_verify() {
  [ "${VIVAMEM_SKIP_WEEKLY_VERIFY:-0}" = "1" ] && return 0

  local now_epoch stamp_epoch=0 age raw_stamp
  now_epoch="$(date '+%s')"
  if [ -f "$VERIFY_STAMP" ]; then
    raw_stamp="$(tr -d '[:space:]' < "$VERIFY_STAMP" 2>/dev/null || true)"
    if [[ "$raw_stamp" =~ ^[0-9]+$ ]]; then
      stamp_epoch="$raw_stamp"
    else
      stamp_epoch="$(stat -f '%m' "$VERIFY_STAMP" 2>/dev/null || echo 0)"
    fi
    age=$((now_epoch - stamp_epoch))
    if [ "$stamp_epoch" -gt 0 ] && [ "$age" -lt 604800 ]; then
      return 0
    fi
  fi

  if [ ! -f "$RESTORE_SCRIPT" ]; then
    log_msg "ERROR weekly_verify (restore_backup.sh mancante: $RESTORE_SCRIPT)"
    return 1
  fi

  VERIFY_WORK="$(mktemp -d "${TMPDIR:-/tmp}/vivamem-weekly-verify.XXXXXX")"
  local ok=1 checked=0 t src_db f has_base out rc first_err
  local details=()

  for t in memory bulk; do
    src_db="$DB"
    [ "$t" = "bulk" ] && src_db="$BULK_DB"
    has_base=0
    for f in "$DEST"/${t}-base-*.db.zst(N); do
      has_base=1
      break
    done
    if [ "$has_base" -eq 0 ]; then
      if [ -f "$src_db" ]; then
        details+=("${t}:missing_backup")
        ok=0
      fi
      continue
    fi
    checked=$((checked + 1))
    rc=0
    out="$(vm_run_with_timeout "$WEEKLY_VERIFY_TIMEOUT" \
      env -u _VIVAMEM_BACKUP_LOCKED VIVAMEM_PYTHON="$PY" \
      /bin/zsh "$RESTORE_SCRIPT" --type "$t" --dest "$VERIFY_WORK/${t}.db" --backup-dir "$DEST" --force 2>&1)" || rc=$?
    if [ "$rc" -ne 0 ] || ! echo "$out" | grep -q 'integrity_check=ok' || ! echo "$out" | grep -q 'fts_rebuild=ok'; then
      first_err="$(redact_string "$(echo "$out" | tail -n 3)" 240)"
      details+=("${t}:rc=${rc}:${first_err}")
      ok=0
    else
      details+=("${t}:ok")
    fi
  done

  if [ "$checked" -eq 0 ]; then
    details+=("no_backups_found")
    ok=0
  fi

  if [ "$ok" -eq 1 ] && [ "${VIVAMEM_SKIP_SESSION_DUMP_VERIFY:-0}" != "1" ] && [ -f "$SESSION_DUMP" ] && grep -q -- '--verify' "$SESSION_DUMP"; then
    local v_json="$VERIFY_WORK/session-dump-verify.json"
    local v_err="$VERIFY_WORK/session-dump-verify.err"
    local v_rc=0 v_msg="" v_check_rc=0
    vm_run_with_timeout "$SESSION_DUMP_TIMEOUT" \
      env -u _VIVAMEM_BACKUP_LOCKED VIVAMEM_DB="$DB" VIVAMEM_BULK_DB="$BULK_DB" \
      "$PY" "$SESSION_DUMP" --verify </dev/null >"$v_json" 2>"$v_err" || v_rc=$?
    if [ -s "$v_err" ]; then
      local v_snip
      v_snip="$(redact_file_snippet "$v_err" 240)"
      [ -n "$v_snip" ] && log_msg "WARN session_dump --verify stderr: $v_snip"
    fi
    v_msg="$("$PY" - "$v_json" "$v_err" "$v_rc" <<'PYEOF'
import json, re, sys
from pathlib import Path

out_p, err_p, rc_s = sys.argv[1:4]
rc = int(rc_s)

PATTERNS = [
    re.compile(r"\bBearer\s+[A-Za-z0-9._~+/=-]{8,}", re.IGNORECASE),
    re.compile(r"\bsk-[A-Za-z0-9_-]{12,}"),
    re.compile(r"\bgh[pousr]_[A-Za-z0-9]{12,}"),
    re.compile(r"\bAIza[0-9A-Za-z_-]{20,}"),
    re.compile(r"\bxox[baprs]-[A-Za-z0-9-]{10,}"),
    re.compile(r"\bAKIA[0-9A-Z]{16}\b"),
    re.compile(r"(?i)\b(api[_-]?key|token|secret|password)\s*([:=])\s*[^\s,;\"']+"),
]

def sanitize(s: str, limit: int = 200) -> str:
    text = str(s).replace("\r", " ").replace("\n", " ")
    for i, pat in enumerate(PATTERNS):
        if i == len(PATTERNS) - 1:
            text = pat.sub(r"\1\2[REDACTED]", text)
        elif i == 0:
            text = pat.sub("Bearer [REDACTED]", text)
        else:
            text = pat.sub("[REDACTED]", text)
    return " ".join(text.split())[:limit]

text = Path(out_p).read_text(encoding="utf-8", errors="replace").strip() if Path(out_p).exists() else ""
err_text = Path(err_p).read_text(encoding="utf-8", errors="replace").strip() if Path(err_p).exists() else ""
if rc != 0:
    print(f"session_verify_rc={rc}:{sanitize(err_text or text)}")
    sys.exit(1)
if not text:
    print("session_verify_empty")
    sys.exit(1)
try:
    data = json.loads(text)
except Exception as exc:
    print(f"session_verify_bad_json:{type(exc).__name__}")
    sys.exit(1)
probs = data.get("problems") or []
counts = data.get("counts") or {}
if probs:
    states = ",".join(sorted({str(p.get("state", "unknown")) for p in probs if isinstance(p, dict)}))
    print(f"session_verify_problems={len(probs)}:states={states}")
    sys.exit(1)
print(f"session_verify:ok(checked={counts.get('checked', 0)})")
PYEOF
    )" || v_check_rc=$?
    details+=("$v_msg")
    if [ "$v_check_rc" -ne 0 ]; then
      ok=0
    fi
  fi

  rm -rf "$VERIFY_WORK" 2>/dev/null || true
  VERIFY_WORK=""

  if [ "$ok" -eq 1 ]; then
    local stamp_dir
    stamp_dir="$(dirname "$VERIFY_STAMP")"
    mkdir -p "$stamp_dir"
    local stmp="${VERIFY_STAMP}.tmp.$$"
    TMP_TARGETS+=("$stmp")
    "$PY" - "$stmp" "$VERIFY_STAMP" "$stamp_dir" "$now_epoch" <<'PYEOF'
import os, sys
stmp, final_p, sdir, epoch = sys.argv[1:5]
if os.path.islink(final_p):
    raise RuntimeError(f"VERIFY_STAMP e' symlink: {final_p}")
if os.path.lexists(stmp):
    os.unlink(stmp)
fd = os.open(stmp, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
try:
    data = (epoch + "\n").encode("ascii")
    os.write(fd, data)
    os.fchmod(fd, 0o600)
    os.fsync(fd)
finally:
    os.close(fd)
os.replace(stmp, final_p)
dfd = os.open(sdir, os.O_RDONLY)
try:
    os.fsync(dfd)
finally:
    os.close(dfd)
PYEOF
    log_msg "OK weekly_verify (${(j:, :)details})"
    return 0
  fi

  log_msg "ERROR weekly_verify (${(j:, :)details})"
  return 1
}

EXIT_RC=0
BACKUP_OK=1
backup_one "memory" "$DB" "episodes_fts,episodes_bulk_fts,lessons_fts,edges_fts" || { BACKUP_OK=0; EXIT_RC=1; }
backup_one "bulk" "$BULK_DB" "bulk_episodes_fts" || { BACKUP_OK=0; EXIT_RC=1; }
if [ "$BACKUP_OK" -eq 1 ]; then
  rotate_backups || EXIT_RC=1
fi
rotate_manifest || EXIT_RC=1
rotate_launchagent_logs || EXIT_RC=1

# Stream 2 integration (guarded): comprimi chunk freddi solo se il flag esiste.
run_session_dump_compress_cold || EXIT_RC=1

# Verifica settimanale restore end-to-end (memory + bulk + session_dump --verify).
run_weekly_verify || EXIT_RC=1

exit "$EXIT_RC"
