#!/bin/zsh
# VivaMem - ripristino verificato da backup base/patch no-FTS5.
#
# Uso:
#   restore_backup.sh --type memory|bulk --dest <path> [--date YYYYMMDD]
#                     [--backup-dir <dir>] [--rebuild-fts | --no-rebuild-fts]
#                     [--allow-unverified-meta] [--force]
#
# Comportamento:
#   - Senza --date sceglie la catena verificata piu' recente.
#   - Con --date YYYYMMDD ripristina esattamente quella data (patch o baseline).
#   - Rifiuta di default (fail-closed) backup con .meta.json mancante o JSON corrotto
#     salvo flag opt-in esplicito --allow-unverified-meta.
#   - Con --force verifica fail-closed con /usr/sbin/lsof che --dest, -wal e -shm
#     non abbiano handle aperti prima della sostituzione atomica.
#   - Decomprime con zstd --long=29 (+ --patch-from per le patch), verifica SHA-256
#     e PRAGMA integrity_check, poi (di default) ricrea FTS5 e trigger validati da
#     una allowlist stretta DDL.

set -euo pipefail
umask 077
export PATH="/opt/homebrew/bin:/usr/local/bin:/usr/sbin:$PATH"

SCRIPT_DIR="${0:A:h}"
TYPE=""
DEST_PATH=""
TARGET_DATE=""
BACKUP_DIR="${VIVAMEM_BACKUP_DIR:-$HOME/.vivamem/backups}"
REBUILD_FTS=1
FORCE=0
ALLOW_UNVERIFIED_META=0
VENV_PY="${VIVAMEM_PYTHON:-$HOME/vivamem/.venv/bin/python}"
RESTORE_TIMEOUT="${VIVAMEM_RESTORE_TIMEOUT:-600}"
FTS_TIMEOUT="${VIVAMEM_FTS_TIMEOUT:-900}"
LSOF_BIN="/usr/sbin/lsof"

usage() {
  cat <<'EOF'
Uso:
  restore_backup.sh --type memory|bulk --dest <path> [--date YYYYMMDD]
                    [--backup-dir <dir>] [--rebuild-fts | --no-rebuild-fts]
                    [--allow-unverified-meta] [--force]

Opzioni:
  --type memory|bulk       Archivio da ripristinare (obbligatorio).
  --dest <path>            File SQLite di destinazione (obbligatorio).
  --date YYYYMMDD          Data specifica da ripristinare (opzionale; default: ultima verificata).
  --backup-dir <dir>       Cartella backup (default: ~/.vivamem/backups o $VIVAMEM_BACKUP_DIR).
  --rebuild-fts            Ricrea e ripopola FTS5 + trigger + integrity-check (attivo di default).
  --no-rebuild-fts         Lascia il DB ripristinato senza indici FTS5.
  --allow-unverified-meta  Consente ripristino anche se .meta.json manca o e' corrotto.
  --force                  Consente sovrascrittura atomica di --dest se non aperto da altri processi.
  -h, --help               Mostra questo aiuto.
EOF
}

while [ $# -gt 0 ]; do
  case "$1" in
    --type)
      TYPE="${2:-}"
      shift 2
      ;;
    --dest)
      DEST_PATH="${2:-}"
      shift 2
      ;;
    --date)
      TARGET_DATE="${2:-}"
      shift 2
      ;;
    --backup-dir)
      BACKUP_DIR="${2:-}"
      shift 2
      ;;
    --rebuild-fts)
      REBUILD_FTS=1
      shift
      ;;
    --no-rebuild-fts)
      REBUILD_FTS=0
      shift
      ;;
    --allow-unverified-meta)
      ALLOW_UNVERIFIED_META=1
      shift
      ;;
    --force)
      FORCE=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "ERRORE: opzione sconosciuta: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

if [ "$TYPE" != "memory" ] && [ "$TYPE" != "bulk" ]; then
  echo "ERRORE: --type deve essere 'memory' oppure 'bulk'" >&2
  exit 2
fi
if [ -z "$DEST_PATH" ]; then
  echo "ERRORE: --dest e' obbligatorio" >&2
  exit 2
fi
if [ -n "$TARGET_DATE" ] && ! [[ "$TARGET_DATE" =~ ^[0-9]{8}$ ]]; then
  echo "ERRORE: --date deve essere in formato YYYYMMDD" >&2
  exit 2
fi
if [ ! -d "$BACKUP_DIR" ]; then
  echo "ERRORE: cartella backup inesistente: $BACKUP_DIR" >&2
  exit 1
fi
if [ -L "$DEST_PATH" ]; then
  echo "ERRORE: --dest e' un symlink, rifiutato: $DEST_PATH" >&2
  exit 2
fi
if [ -e "$DEST_PATH" ]; then
  if [ "$FORCE" != "1" ]; then
    echo "ERRORE: --dest esiste gia': $DEST_PATH (usa --force per sovrascrivere)" >&2
    exit 1
  fi
  if [ ! -f "$DEST_PATH" ]; then
    echo "ERRORE: --dest non e' un file regolare, rifiutato: $DEST_PATH" >&2
    exit 2
  fi
fi

if [ -x "$VENV_PY" ]; then
  PY="$VENV_PY"
elif command -v python3 >/dev/null 2>&1; then
  PY="$(command -v python3)"
else
  echo "ERRORE: python3 non trovato (atteso $VENV_PY o python3 >= 3.14 con compression.zstd e FTS5)" >&2
  exit 1
fi

if ! PY_ERR="$("$PY" -c '
import sqlite3, sys
if sys.version_info < (3, 14):
    raise SystemExit(f"Python >= 3.14 richiesto (trovato {sys.version.split()[0]})")
try:
    from compression import zstd  # noqa: F401
except Exception as exc:
    raise SystemExit(f"compression.zstd non disponibile: {exc}")
con = sqlite3.connect(":memory:")
try:
    con.execute("CREATE VIRTUAL TABLE _fts_probe USING fts5(x)")
except sqlite3.OperationalError as exc:
    raise SystemExit(f"sqlite3 senza supporto FTS5: {exc}")
finally:
    con.close()
' 2>&1)"; then
  if [ "$PY" != "$VENV_PY" ] && [ ! -x "$VENV_PY" ]; then
    echo "ERRORE: interprete Python non adatto ($PY, venv mancante: $VENV_PY): $PY_ERR" >&2
  else
    echo "ERRORE: interprete Python non adatto ($PY): $PY_ERR" >&2
  fi
  exit 1
fi

for tool in sqlite3 zstd; do
  if ! command -v "$tool" >/dev/null 2>&1; then
    echo "ERRORE: tool richiesto mancante: $tool" >&2
    exit 1
  fi
done

if [ ! -f "$SCRIPT_DIR/scripts/lib_lock.zsh" ]; then
  echo "ERRORE: helper mancante: $SCRIPT_DIR/scripts/lib_lock.zsh" >&2
  exit 1
fi
source "$SCRIPT_DIR/scripts/lib_lock.zsh"

check_no_open_handles() {
  local dest="$1"
  "$PY" - "$LSOF_BIN" "$dest" "${dest}-wal" "${dest}-shm" <<'PYEOF'
import os, subprocess, sys

lsof_bin = sys.argv[1]
candidates = [p for p in sys.argv[2:] if os.path.exists(p)]
if not candidates:
    sys.exit(0)
try:
    proc = subprocess.run(
        [lsof_bin, "-n", "-P", "--", *candidates],
        capture_output=True,
        text=True,
        timeout=15,
    )
except FileNotFoundError as exc:
    print(f"ERRORE: lsof mancante ({lsof_bin}), sostituzione rifiutata (fail-closed): {exc}", file=sys.stderr)
    sys.exit(2)
except (OSError, subprocess.TimeoutExpired) as exc:
    print(f"ERRORE: lsof fallito ({lsof_bin}), sostituzione rifiutata (fail-closed): {exc}", file=sys.stderr)
    sys.exit(2)

if proc.returncode == 1 and not proc.stdout.strip():
    sys.exit(0)
if proc.returncode == 0:
    lines = [ln.strip() for ln in proc.stdout.splitlines() if ln.strip()]
    print("ERRORE: --dest (o -wal/-shm) ha handle aperti; sostituzione rifiutata:", file=sys.stderr)
    for ln in lines[:10]:
        print("  " + ln, file=sys.stderr)
    sys.exit(2)
err = (proc.stderr or proc.stdout or "").strip()
print(f"ERRORE: lsof rc={proc.returncode}, sostituzione rifiutata (fail-closed): {err}", file=sys.stderr)
sys.exit(2)
PYEOF
}

# Fail fast before decompression if --force targets an open file.
if [ "$FORCE" = "1" ] && { [ -e "$DEST_PATH" ] || [ -e "${DEST_PATH}-wal" ] || [ -e "${DEST_PATH}-shm" ]; }; then
  check_no_open_handles "$DEST_PATH" || exit 2
fi

WORK="$(mktemp -d "${TMPDIR:-/tmp}/vivamem-restore.XXXXXX")"
DEST_TMP=""
cleanup() {
  if [ -n "${_VM_ACTIVE_PID:-}" ]; then
    kill -TERM "$_VM_ACTIVE_PID" 2>/dev/null || true
    wait "$_VM_ACTIVE_PID" 2>/dev/null || true
    _VM_ACTIVE_PID=""
  fi
  [ -n "$DEST_TMP" ] && rm -f "$DEST_TMP" 2>/dev/null || true
  rm -rf "$WORK" 2>/dev/null || true
}
trap cleanup EXIT
trap 'exit 143' TERM
trap 'exit 130' INT
trap 'exit 129' HUP

SEL_JSON="$WORK/selected.json"
if ! vm_run_with_timeout "$RESTORE_TIMEOUT" "$PY" - "$TYPE" "$BACKUP_DIR" "$TARGET_DATE" "$SEL_JSON" "$ALLOW_UNVERIFIED_META" "$RESTORE_TIMEOUT" <<'PYEOF'
import hashlib
import json
import re
import subprocess
import sys
from pathlib import Path

prefix, bdir_s, req_date, out_json, allow_unv_s, zstd_to_s = sys.argv[1:7]
bdir = Path(bdir_s)
allow_unverified = allow_unv_s == "1"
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

def load_meta(mp: Path, label: str, strict_skip: bool) -> tuple[bool, dict]:
    if not mp.exists():
        if allow_unverified:
            print(f"WARN: meta.json mancante ({mp.name}), consentito da --allow-unverified-meta", file=sys.stderr)
            return True, {}
        print(f"WARN: meta.json mancante per {label} ({mp.name}); salto (usa --allow-unverified-meta per forzare)", file=sys.stderr)
        return False, {}
    try:
        data = json.loads(mp.read_text(encoding="utf-8"))
    except Exception as exc:
        if allow_unverified and not strict_skip:
            print(f"WARN: meta.json corrotto ({mp.name}: {type(exc).__name__}), consentito da --allow-unverified-meta", file=sys.stderr)
            return True, {}
        print(f"WARN: meta.json corrotto saltato ({mp.name}: {type(exc).__name__})", file=sys.stderr)
        return False, {}
    if not isinstance(data, dict):
        if allow_unverified and not strict_skip:
            print(f"WARN: meta.json non oggetto ({mp.name}), consentito da --allow-unverified-meta", file=sys.stderr)
            return True, {}
        print(f"WARN: meta.json non oggetto saltato ({mp.name})", file=sys.stderr)
        return False, {}
    return True, data

base_re = re.compile(rf"^{re.escape(prefix)}-base-(\d{{8}})\.db\.zst$")
patch_re = re.compile(rf"^{re.escape(prefix)}-patch-(\d{{8}})-from-(\d{{8}})\.zst$")

bases = {}
for p in bdir.iterdir():
    m = base_re.match(p.name)
    if m:
        bases[m.group(1)] = p

candidates = []
for bdate, bp in bases.items():
    candidates.append((bdate, "base", bdate, bp, bdir / f"{prefix}-base-{bdate}.meta.json", bp, bdir / f"{prefix}-base-{bdate}.meta.json"))
for p in bdir.iterdir():
    m = patch_re.match(p.name)
    if not m:
        continue
    pdate, bdate = m.group(1), m.group(2)
    bp = bases.get(bdate)
    if bp is None:
        if req_date == pdate:
            print(f"WARN: patch {p.name} saltata perche' manca la base {prefix}-base-{bdate}.db.zst", file=sys.stderr)
        continue
    candidates.append((
        pdate, "patch", bdate, p,
        bdir / f"{prefix}-patch-{pdate}-from-{bdate}.meta.json",
        bp,
        bdir / f"{prefix}-base-{bdate}.meta.json",
    ))

if req_date:
    candidates = [c for c in candidates if c[0] == req_date]
    if not candidates:
        avail = sorted({
            m.group(1)
            for p in bdir.iterdir()
            if (m := base_re.match(p.name)) or (m := patch_re.match(p.name))
        })
        print(f"ERRORE: nessun backup {prefix} trovato per data {req_date}. Date disponibili: {avail}", file=sys.stderr)
        sys.exit(1)

# Ordina per data desc, poi a parita' di data preferisci base sulla patch.
candidates.sort(key=lambda c: (c[0], 1 if c[1] == "base" else 0, c[2]), reverse=True)
is_auto = not bool(req_date)

chosen = None
for cdate, kind, bdate, target_p, target_mp, base_p, base_mp in candidates:
    try:
        chk = subprocess.run(["zstd", "-tq", "--long=29", str(base_p)], capture_output=True, timeout=zstd_timeout)
    except subprocess.TimeoutExpired:
        print(f"WARN: timeout verifica zstd su base: {base_p.name}", file=sys.stderr)
        continue
    if chk.returncode != 0:
        print(f"WARN: base corrotta saltata: {base_p.name}", file=sys.stderr)
        continue
    if kind == "patch" and target_p.stat().st_size == 0:
        print(f"WARN: patch vuota saltata: {target_p.name}", file=sys.stderr)
        continue

    ok_t, target_meta = load_meta(target_mp, target_p.name, strict_skip=is_auto)
    if not ok_t:
        continue
    ok_b, base_meta = load_meta(base_mp, base_p.name, strict_skip=is_auto)
    if not ok_b:
        continue

    exp_comp_sha = target_meta.get("compressed_sha256")
    exp_raw_sha = target_meta.get("raw_sha256")
    if not allow_unverified and (not exp_comp_sha or not exp_raw_sha):
        print(f"WARN: hash mancanti in meta.json per {target_p.name}; salto (fail-closed)", file=sys.stderr)
        continue
    if exp_comp_sha and file_sha256(target_p) != exp_comp_sha:
        print(f"WARN: compressed_sha256 non valido, salto: {target_p.name}", file=sys.stderr)
        continue

    if kind == "patch":
        exp_base_comp_sha = base_meta.get("compressed_sha256")
        exp_base_raw_sha = base_meta.get("raw_sha256")
        if not allow_unverified and (not exp_base_comp_sha or not exp_base_raw_sha):
            print(f"WARN: hash mancanti in meta.json base per {base_p.name}; salto (fail-closed)", file=sys.stderr)
            continue
        if exp_base_comp_sha and file_sha256(base_p) != exp_base_comp_sha:
            print(f"WARN: base compressed_sha256 non valido, salto: {base_p.name}", file=sys.stderr)
            continue

    chosen = {
        "type": prefix,
        "kind": kind,
        "date": cdate,
        "base_date": bdate,
        "target_file": str(target_p),
        "base_file": str(base_p),
        "target_meta": target_meta,
        "base_meta": base_meta,
    }
    break

if chosen is None:
    print(f"ERRORE: nessuna catena {prefix} valida trovata in {bdir}", file=sys.stderr)
    sys.exit(1)

Path(out_json).write_text(json.dumps(chosen, ensure_ascii=False), encoding="utf-8")
PYEOF
then
  exit 1
fi

BASE_RAW="$WORK/base.db"
RESTORED="$WORK/restored.db"

KIND="$("$PY" -c 'import json,sys; print(json.load(open(sys.argv[1]))["kind"])' "$SEL_JSON")"
TARGET_FILE="$("$PY" -c 'import json,sys; print(json.load(open(sys.argv[1]))["target_file"])' "$SEL_JSON")"
BASE_FILE="$("$PY" -c 'import json,sys; print(json.load(open(sys.argv[1]))["base_file"])' "$SEL_JSON")"
BASE_SHA_EXP="$("$PY" -c 'import json,sys; print(json.load(open(sys.argv[1]))["base_meta"].get("raw_sha256",""))' "$SEL_JSON")"
TARGET_SHA_EXP="$("$PY" -c 'import json,sys; print(json.load(open(sys.argv[1]))["target_meta"].get("raw_sha256",""))' "$SEL_JSON")"
REQ_BYTES="$("$PY" -c '
import json, os, sys
sel = json.load(open(sys.argv[1], encoding="utf-8"))
t_raw = int(sel.get("target_meta", {}).get("raw_bytes") or 0)
b_raw = int(sel.get("base_meta", {}).get("raw_bytes") or 0)
t_comp = os.path.getsize(sel["target_file"])
b_comp = os.path.getsize(sel["base_file"])
if sel["kind"] == "patch":
    est = max((t_raw or t_comp * 6) * 2 + (b_raw or b_comp * 6), 1024 * 1024)
else:
    est = max((t_raw or t_comp * 6) * 2, 1024 * 1024)
print(est)
' "$SEL_JSON")"

DEST_DIR="$(dirname "$DEST_PATH")"
vm_check_free_space "$WORK" "$REQ_BYTES" "WORK ($WORK)" || exit 1
vm_check_free_space "$DEST_DIR" "$REQ_BYTES" "DEST ($DEST_DIR)" || exit 1

if ! vm_run_with_timeout "$RESTORE_TIMEOUT" zstd -d --long=29 -q -f "$BASE_FILE" -o "$BASE_RAW"; then
  echo "ERRORE: decompressione zstd della base fallita o scaduta ($BASE_FILE)" >&2
  exit 1
fi
if [ -n "$BASE_SHA_EXP" ]; then
  BASE_SHA_GOT="$(shasum -a 256 "$BASE_RAW" | awk '{print $1}')"
  if [ "$BASE_SHA_GOT" != "$BASE_SHA_EXP" ]; then
    echo "ERRORE: SHA-256 della base non valido: atteso=$BASE_SHA_EXP got=$BASE_SHA_GOT" >&2
    exit 1
  fi
fi

if [ "$KIND" = "patch" ]; then
  if ! vm_run_with_timeout "$RESTORE_TIMEOUT" zstd -d --long=29 --patch-from="$BASE_RAW" -q -f "$TARGET_FILE" -o "$RESTORED"; then
    echo "ERRORE: decompressione zstd della patch fallita o scaduta ($TARGET_FILE)" >&2
    exit 1
  fi
  rm -f "$BASE_RAW"
else
  mv -f "$BASE_RAW" "$RESTORED"
fi

if [ -n "$TARGET_SHA_EXP" ]; then
  TARGET_SHA_GOT="$(shasum -a 256 "$RESTORED" | awk '{print $1}')"
  if [ "$TARGET_SHA_GOT" != "$TARGET_SHA_EXP" ]; then
    echo "ERRORE: SHA-256 del DB ricostruito non valido: atteso=$TARGET_SHA_EXP got=$TARGET_SHA_GOT" >&2
    exit 1
  fi
fi

IC_PRE="$(vm_run_with_timeout "$RESTORE_TIMEOUT" "$PY" -c '
import pathlib, sqlite3, sys
uri = pathlib.Path(sys.argv[1]).resolve().as_uri() + "?mode=ro"
con = sqlite3.connect(uri, uri=True, timeout=30)
try:
    print(con.execute("PRAGMA integrity_check").fetchone()[0])
finally:
    con.close()
' "$RESTORED")"
if [ "$IC_PRE" != "ok" ]; then
  echo "ERRORE: integrity_check pre-FTS fallito: $IC_PRE" >&2
  exit 1
fi

if ! vm_run_with_timeout "$FTS_TIMEOUT" "$PY" - "$TYPE" "$RESTORED" "$SEL_JSON" "$REBUILD_FTS" <<'PYEOF'
import json
import re
import sqlite3
import sys

db_type, db_path, sel_path, rebuild_s = sys.argv[1:5]
rebuild_fts = rebuild_s == "1"
sel = json.load(open(sel_path, encoding="utf-8"))
meta = sel.get("target_meta") or {}

IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
FTS_TABLE_RE = re.compile(
    r"^CREATE\s+VIRTUAL\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?"
    r'(?:"([A-Za-z_][A-Za-z0-9_]*)"|([A-Za-z_][A-Za-z0-9_]*))\s+'
    r"USING\s+fts5\s*\(([\s\S]*)\)$",
    re.IGNORECASE,
)
TRIGGER_RE = re.compile(
    r"^CREATE\s+TRIGGER\s+(?:IF\s+NOT\s+EXISTS\s+)?"
    r'(?:"([A-Za-z_][A-Za-z0-9_]*)"|([A-Za-z_][A-Za-z0-9_]*))\s+'
    r"(?:BEFORE|AFTER|INSTEAD\s+OF)\s+"
    r"(?:INSERT|DELETE|UPDATE(?:\s+OF\s+[A-Za-z0-9_,\"\s]+)?)\s+"
    r'ON\s+(?:"[A-Za-z_][A-Za-z0-9_]*"|[A-Za-z_][A-Za-z0-9_]*)'
    r"(?:\s+FOR\s+EACH\s+ROW)?"
    r"(?:\s+WHEN\s+([\s\S]+?))?\s+"
    r"BEGIN\s+([\s\S]+?)\s+END$",
    re.IGNORECASE,
)
INSERT_TARGET_RE = re.compile(
    r'^INSERT\s+INTO\s+(?:"([A-Za-z_][A-Za-z0-9_]*)"|([A-Za-z_][A-Za-z0-9_]*))\b',
    re.IGNORECASE,
)
FORBIDDEN_FTS_RE = re.compile(
    r"\b(ATTACH|DETACH|PRAGMA|DROP|INSERT|UPDATE|DELETE|ALTER|REPLACE|VACUUM|CREATE|REINDEX|SELECT|TRIGGER)\b",
    re.IGNORECASE,
)
FORBIDDEN_WHEN_RE = re.compile(
    r"\b(ATTACH|DETACH|PRAGMA|DROP|INSERT|UPDATE|DELETE|ALTER|REPLACE|VACUUM|CREATE|REINDEX|TRIGGER)\b",
    re.IGNORECASE,
)
FORBIDDEN_BODY_RE = re.compile(
    r"\b(ATTACH|DETACH|PRAGMA|DROP|UPDATE|DELETE|ALTER|REPLACE|VACUUM|CREATE|REINDEX|TRIGGER|WITH)\b",
    re.IGNORECASE,
)

def quote_ident(name: str) -> str:
    if not IDENT_RE.fullmatch(name):
        raise RuntimeError(f"Identificatore SQL non valido rifiutato: {name!r}")
    return '"' + name.replace('"', '""') + '"'

def strip_single_quotes_and_check(sql: str) -> str:
    out = []
    i = 0
    n = len(sql)
    in_sq = False
    in_dq = False
    while i < n:
        ch = sql[i]
        nxt = sql[i + 1] if i + 1 < n else ""
        if in_sq:
            if ch == "'" and nxt == "'":
                i += 2
                continue
            if ch == "'":
                in_sq = False
                out.append("''")
            i += 1
            continue
        if in_dq:
            out.append(ch)
            if ch == '"' and nxt == '"':
                out.append(nxt)
                i += 2
                continue
            if ch == '"':
                in_dq = False
            i += 1
            continue
        if ch == "-" and nxt == "-":
            raise RuntimeError("DDL rifiutato: commento SQL '--' non ammesso")
        if ch == "/" and nxt == "*":
            raise RuntimeError("DDL rifiutato: commento SQL '/*' non ammesso")
        if ch == "'":
            in_sq = True
            i += 1
            continue
        if ch == '"':
            in_dq = True
            out.append(ch)
            i += 1
            continue
        out.append(ch)
        i += 1
    if in_sq or in_dq:
        raise RuntimeError("DDL rifiutato: apice non chiuso")
    return "".join(out)

def split_outside_quotes(sql: str) -> list[str]:
    parts = []
    buf = []
    i = 0
    n = len(sql)
    in_sq = False
    in_dq = False
    while i < n:
        ch = sql[i]
        nxt = sql[i + 1] if i + 1 < n else ""
        if in_sq:
            buf.append(ch)
            if ch == "'" and nxt == "'":
                buf.append(nxt)
                i += 2
                continue
            if ch == "'":
                in_sq = False
            i += 1
            continue
        if in_dq:
            buf.append(ch)
            if ch == '"' and nxt == '"':
                buf.append(nxt)
                i += 2
                continue
            if ch == '"':
                in_dq = False
            i += 1
            continue
        if ch == "'":
            in_sq = True
            buf.append(ch)
            i += 1
            continue
        if ch == '"':
            in_dq = True
            buf.append(ch)
            i += 1
            continue
        if ch == ";":
            seg = "".join(buf).strip()
            if seg:
                parts.append(seg)
            buf = []
            i += 1
            continue
        buf.append(ch)
        i += 1
    tail = "".join(buf).strip()
    if tail:
        parts.append(tail)
    return parts

def validate_fts_table_ddl(item: dict) -> tuple[str, str]:
    if not isinstance(item, dict):
        raise RuntimeError("DDL FTS table non valido (atteso dict)")
    name = item.get("name")
    sql = item.get("sql")
    if not isinstance(name, str) or not isinstance(sql, str):
        raise RuntimeError("DDL FTS table privo di name/sql string")
    if not IDENT_RE.fullmatch(name):
        raise RuntimeError(f"Nome tabella FTS non valido: {name!r}")
    cleaned = sql.strip()
    if cleaned.endswith(";"):
        cleaned = cleaned[:-1].strip()
    no_quotes = strip_single_quotes_and_check(cleaned)
    if ";" in no_quotes:
        raise RuntimeError(f"DDL FTS table multi-statement rifiutato per {name}")
    m = FTS_TABLE_RE.match(cleaned)
    if not m:
        raise RuntimeError(f"DDL FTS table fuori allowlist per {name}")
    parsed_name = m.group(1) or m.group(2)
    if parsed_name != name:
        raise RuntimeError(f"Nome DDL FTS mismatch: meta={name!r} sql={parsed_name!r}")
    args_no_quotes = strip_single_quotes_and_check(m.group(3))
    bad = FORBIDDEN_FTS_RE.search(args_no_quotes)
    if bad:
        raise RuntimeError(f"Token SQL proibito in DDL FTS {name}: {bad.group(1)}")
    return name, cleaned

def validate_trigger_ddl(item: dict, allowed_fts_names: set[str]) -> tuple[str, str]:
    if not isinstance(item, dict):
        raise RuntimeError("DDL trigger non valido (atteso dict)")
    name = item.get("name")
    sql = item.get("sql")
    if not isinstance(name, str) or not isinstance(sql, str):
        raise RuntimeError("DDL trigger privo di name/sql string")
    if not IDENT_RE.fullmatch(name):
        raise RuntimeError(f"Nome trigger non valido: {name!r}")
    cleaned = sql.strip()
    if cleaned.endswith(";"):
        cleaned = cleaned[:-1].strip()
    strip_single_quotes_and_check(cleaned)
    m = TRIGGER_RE.match(cleaned)
    if not m:
        raise RuntimeError(f"DDL trigger fuori allowlist per {name}")
    parsed_name = m.group(1) or m.group(2)
    if parsed_name != name:
        raise RuntimeError(f"Nome DDL trigger mismatch: meta={name!r} sql={parsed_name!r}")
    when_clause = m.group(3)
    if when_clause:
        when_nq = strip_single_quotes_and_check(when_clause)
        if ";" in when_nq:
            raise RuntimeError(f"Clausola WHEN trigger invalida per {name}")
        bad_w = FORBIDDEN_WHEN_RE.search(when_nq)
        if bad_w:
            raise RuntimeError(f"Token SQL proibito in WHEN del trigger {name}: {bad_w.group(1)}")
    body_stmts = split_outside_quotes(m.group(4))
    if not body_stmts:
        raise RuntimeError(f"Corpo trigger vuoto per {name}")
    for stmt in body_stmts:
        mt = INSERT_TARGET_RE.match(stmt)
        if not mt:
            raise RuntimeError(f"Statement trigger fuori allowlist in {name}: solo INSERT INTO FTS ammesso")
        target_tbl = mt.group(1) or mt.group(2)
        if target_tbl not in allowed_fts_names:
            raise RuntimeError(f"Trigger {name} punta a tabella non FTS consentita: {target_tbl!r}")
        stmt_nq = strip_single_quotes_and_check(stmt)
        bad_b = FORBIDDEN_BODY_RE.search(stmt_nq)
        if bad_b:
            raise RuntimeError(f"Token SQL proibito in corpo trigger {name}: {bad_b.group(1)}")
    return name, cleaned

MEMORY_FALLBACK_TABLES = [
    """CREATE VIRTUAL TABLE IF NOT EXISTS episodes_fts USING fts5(
    header, content, tags,
    content='episodes', content_rowid='id',
    tokenize='unicode61 remove_diacritics 2'
)""",
    """CREATE VIRTUAL TABLE IF NOT EXISTS episodes_bulk_fts USING fts5(
    header, content, tags,
    content='episodes', content_rowid='id',
    tokenize='unicode61 remove_diacritics 2'
)""",
    """CREATE VIRTUAL TABLE IF NOT EXISTS lessons_fts USING fts5(
    lesson, scope,
    content='lessons', content_rowid='id',
    tokenize='unicode61 remove_diacritics 2'
)""",
    """CREATE VIRTUAL TABLE IF NOT EXISTS edges_fts USING fts5(
    fact, relation, aspect,
    content='edges', content_rowid='id',
    tokenize='unicode61 remove_diacritics 2'
)""",
]

MEMORY_FALLBACK_TRIGGERS = [
    """CREATE TRIGGER IF NOT EXISTS episodes_ai AFTER INSERT ON episodes BEGIN
    INSERT INTO episodes_fts(rowid, header, content, tags)
        SELECT new.id, new.header, new.content, new.tags
        WHERE new.tier = 'curated';
    INSERT INTO episodes_bulk_fts(rowid, header, content, tags)
        SELECT new.id, new.header, new.content, new.tags
        WHERE new.tier <> 'curated';
END""",
    """CREATE TRIGGER IF NOT EXISTS episodes_ad AFTER DELETE ON episodes BEGIN
    INSERT INTO episodes_fts(episodes_fts, rowid, header, content, tags)
        SELECT 'delete', old.id, old.header, old.content, old.tags
        WHERE old.tier = 'curated';
    INSERT INTO episodes_bulk_fts(episodes_bulk_fts, rowid, header, content, tags)
        SELECT 'delete', old.id, old.header, old.content, old.tags
        WHERE old.tier <> 'curated';
END""",
    """CREATE TRIGGER IF NOT EXISTS episodes_au_tier AFTER UPDATE OF tier ON episodes
WHEN old.tier <> new.tier BEGIN
    INSERT INTO episodes_fts(episodes_fts, rowid, header, content, tags)
        SELECT 'delete', old.id, old.header, old.content, old.tags
        WHERE old.tier = 'curated';
    INSERT INTO episodes_bulk_fts(episodes_bulk_fts, rowid, header, content, tags)
        SELECT 'delete', old.id, old.header, old.content, old.tags
        WHERE old.tier <> 'curated';
    INSERT INTO episodes_fts(rowid, header, content, tags)
        SELECT new.id, new.header, new.content, new.tags
        WHERE new.tier = 'curated';
    INSERT INTO episodes_bulk_fts(rowid, header, content, tags)
        SELECT new.id, new.header, new.content, new.tags
        WHERE new.tier <> 'curated';
END""",
    """CREATE TRIGGER IF NOT EXISTS lessons_ai AFTER INSERT ON lessons BEGIN
    INSERT INTO lessons_fts(rowid, lesson, scope)
        VALUES (new.id, new.lesson, new.scope);
END""",
    """CREATE TRIGGER IF NOT EXISTS lessons_ad AFTER DELETE ON lessons BEGIN
    INSERT INTO lessons_fts(lessons_fts, rowid, lesson, scope)
        VALUES ('delete', old.id, old.lesson, old.scope);
END""",
    """CREATE TRIGGER IF NOT EXISTS lessons_au AFTER UPDATE OF lesson, scope ON lessons BEGIN
    INSERT INTO lessons_fts(lessons_fts, rowid, lesson, scope)
        VALUES ('delete', old.id, old.lesson, old.scope);
    INSERT INTO lessons_fts(rowid, lesson, scope)
        VALUES (new.id, new.lesson, new.scope);
END""",
    """CREATE TRIGGER IF NOT EXISTS edges_ai AFTER INSERT ON edges BEGIN
    INSERT INTO edges_fts(rowid, fact, relation, aspect)
        VALUES (new.id, new.fact, new.relation, new.aspect);
END""",
    """CREATE TRIGGER IF NOT EXISTS edges_ad AFTER DELETE ON edges BEGIN
    INSERT INTO edges_fts(edges_fts, rowid, fact, relation, aspect)
        VALUES ('delete', old.id, old.fact, old.relation, old.aspect);
END""",
    """CREATE TRIGGER IF NOT EXISTS edges_au AFTER UPDATE OF fact, relation, aspect ON edges BEGIN
    INSERT INTO edges_fts(edges_fts, rowid, fact, relation, aspect)
        VALUES ('delete', old.id, old.fact, old.relation, old.aspect);
    INSERT INTO edges_fts(rowid, fact, relation, aspect)
        VALUES (new.id, new.fact, new.relation, new.aspect);
END""",
]

BULK_FTS_FALLBACK = """CREATE VIRTUAL TABLE IF NOT EXISTS bulk_episodes_fts USING fts5(
    header, content, tags,
    content='bulk_episodes', content_rowid='id',
    tokenize='unicode61 remove_diacritics 2'
)"""

BULK_TRIGGERS_LEGACY = [
    """CREATE TRIGGER IF NOT EXISTS bulk_episodes_ai AFTER INSERT ON bulk_episodes BEGIN
    INSERT INTO bulk_episodes_fts(rowid, header, content, tags)
        VALUES (new.id, new.header, new.content, new.tags);
END""",
    """CREATE TRIGGER IF NOT EXISTS bulk_episodes_ad AFTER DELETE ON bulk_episodes BEGIN
    INSERT INTO bulk_episodes_fts(bulk_episodes_fts, rowid, header, content, tags)
        VALUES ('delete', old.id, old.header, old.content, old.tags);
END""",
]

con = sqlite3.connect(db_path, timeout=30)
con.isolation_level = None
fts_status = "skipped"
bulk_layout = None
fts_counts = {}
try:
    if db_type == "bulk":
        r = con.execute("SELECT type FROM sqlite_master WHERE name='bulk_episodes'").fetchone()
        bulk_layout = r[0] if r else "none"
        has_bulk_blobs = con.execute(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='bulk_blobs'"
        ).fetchone()[0] > 0
    else:
        has_bulk_blobs = False

    if rebuild_fts:
        saved_ddl = meta.get("fts_ddl") or {}
        if not isinstance(saved_ddl, dict):
            raise RuntimeError("Campo fts_ddl in meta.json non valido")
        saved_tables = saved_ddl.get("tables") or []
        saved_triggers = saved_ddl.get("triggers") or []
        if not isinstance(saved_tables, list) or not isinstance(saved_triggers, list):
            raise RuntimeError("Campi fts_ddl.tables/triggers in meta.json non validi")

        # Validate all saved DDL before touching the restored DB.
        validated_tables = [validate_fts_table_ddl(item) for item in saved_tables]
        table_names = [n for n, _ in validated_tables]

        con.execute("BEGIN")
        if validated_tables:
            for _, sql in validated_tables:
                con.execute(sql)
        elif db_type == "memory":
            existing_tbls = {
                r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
            }
            table_names = []
            for sql, name, base in [
                (MEMORY_FALLBACK_TABLES[0], "episodes_fts", "episodes"),
                (MEMORY_FALLBACK_TABLES[1], "episodes_bulk_fts", "episodes"),
                (MEMORY_FALLBACK_TABLES[2], "lessons_fts", "lessons"),
                (MEMORY_FALLBACK_TABLES[3], "edges_fts", "edges"),
            ]:
                if base in existing_tbls:
                    con.execute(sql)
                    table_names.append(name)
        else:
            table_names = []
            if bulk_layout in ("table", "view"):
                con.execute(BULK_FTS_FALLBACK)
                table_names.append("bulk_episodes_fts")

        allowed_fts_set = set(table_names)
        validated_triggers = [validate_trigger_ddl(item, allowed_fts_set) for item in saved_triggers]

        # Ripopola gli indici FTS5 prima di riattivare i trigger.
        if db_type == "memory":
            if "episodes_fts" in allowed_fts_set:
                con.execute(
                    "INSERT INTO episodes_fts(rowid, header, content, tags) "
                    "SELECT id, header, content, tags FROM episodes WHERE tier='curated'"
                )
            if "episodes_bulk_fts" in allowed_fts_set:
                con.execute(
                    "INSERT INTO episodes_bulk_fts(rowid, header, content, tags) "
                    "SELECT id, header, content, tags FROM episodes WHERE tier<>'curated'"
                )
            if "lessons_fts" in allowed_fts_set:
                con.execute("INSERT INTO lessons_fts(lessons_fts) VALUES('rebuild')")
            if "edges_fts" in allowed_fts_set:
                con.execute("INSERT INTO edges_fts(edges_fts) VALUES('rebuild')")
        else:
            if "bulk_episodes_fts" in allowed_fts_set:
                con.execute("INSERT INTO bulk_episodes_fts(bulk_episodes_fts) VALUES('rebuild')")

        # Ricrea trigger esatti salvati e validati (oppure fallback core.py).
        if validated_triggers:
            for _, sql in validated_triggers:
                con.execute(sql)
        elif db_type == "memory":
            existing_tbls = {
                r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
            }
            for sql in MEMORY_FALLBACK_TRIGGERS:
                if "ON episodes" in sql and "episodes" not in existing_tbls:
                    continue
                if "ON lessons" in sql and "lessons" not in existing_tbls:
                    continue
                if "ON edges" in sql and "edges" not in existing_tbls:
                    continue
                con.execute(sql)
        elif bulk_layout == "table":
            for sql in BULK_TRIGGERS_LEGACY:
                con.execute(sql)
        # Note: when bulk_layout == "view" and has_bulk_blobs, bulk_episodes_fts
        # is updated explicitly by core.py rather than via view triggers.

        for name in table_names:
            qname = quote_ident(name)
            qdoc = quote_ident(f"{name}_docsize")
            con.execute(f"INSERT INTO {qname}({qname}) VALUES('integrity-check')")
            fts_counts[name] = con.execute(f"SELECT COUNT(*) FROM {qdoc}").fetchone()[0]

        con.execute("COMMIT")
        fts_status = "ok"

    ic = con.execute("PRAGMA integrity_check").fetchone()[0]
    if ic != "ok":
        raise RuntimeError(f"integrity_check post-FTS fallito: {ic}")

    # Conteggi righe e confronto con manifest/meta.json.
    vtab_names = {
        n for (n, sql) in con.execute(
            "SELECT name, sql FROM sqlite_master WHERE type='table' AND sql IS NOT NULL"
        ).fetchall()
        if "USING " in sql.upper() and "CREATE VIRTUAL TABLE" in sql.upper()
    }
    row_counts = {}
    for (name,) in con.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
    ).fetchall():
        if name in vtab_names or name.endswith(("_fts_data", "_fts_idx", "_fts_docsize", "_fts_config")):
            continue
        qn = name.replace('"', '""')
        row_counts[name] = con.execute(f'SELECT COUNT(*) FROM "{qn}"').fetchone()[0]
    if db_type == "bulk" and bulk_layout == "view":
        try:
            row_counts["bulk_episodes"] = con.execute("SELECT COUNT(*) FROM bulk_episodes").fetchone()[0]
        except sqlite3.OperationalError:
            pass

    expected = meta.get("row_counts") or {}
    mismatches = []
    for k, exp_v in expected.items():
        if row_counts.get(k) != exp_v:
            mismatches.append(f"{k}: expected={exp_v} got={row_counts.get(k)}")
    if mismatches:
        raise RuntimeError("Mismatch conteggio righe: " + "; ".join(mismatches))

    print(f"type={db_type} kind={sel['kind']} date={sel['date']} base_date={sel['base_date']}")
    print(f"source={sel['target_file']}")
    if db_type == "bulk":
        print(f"bulk_layout={bulk_layout} bulk_blobs={'yes' if has_bulk_blobs else 'no'}")
    print(f"integrity_check=ok fts_rebuild={fts_status}")
    if fts_counts:
        print("fts_docsize=" + json.dumps(fts_counts, sort_keys=True))
    print("row_counts=" + json.dumps(row_counts, sort_keys=True))
finally:
    con.close()
PYEOF
then
  exit 1
fi

mkdir -p "$DEST_DIR"
DEST_TMP="$DEST_DIR/.$(basename "$DEST_PATH").tmp.$$"

# Re-check symlink and open handles right before atomic swap.
if [ -L "$DEST_PATH" ]; then
  echo "ERRORE: --dest e' un symlink, rifiutato: $DEST_PATH" >&2
  exit 2
fi
if [ "$FORCE" = "1" ] && { [ -e "$DEST_PATH" ] || [ -e "${DEST_PATH}-wal" ] || [ -e "${DEST_PATH}-shm" ]; }; then
  check_no_open_handles "$DEST_PATH" || exit 2
fi

"$PY" - "$RESTORED" "$DEST_TMP" "$DEST_PATH" "$FORCE" <<'PYEOF'
import os, stat, sys

src, tmp_dst, final_dst, force_s = sys.argv[1:5]
force = force_s == "1"

if os.path.islink(final_dst):
    raise SystemExit(f"ERRORE: destinazione e' symlink: {final_dst}")

orig_mode = 0o600
if os.path.exists(final_dst):
    if not force:
        raise SystemExit(f"ERRORE: destinazione gia' esistente: {final_dst}")
    st = os.lstat(final_dst)
    if not stat.S_ISREG(st.st_mode):
        raise SystemExit(f"ERRORE: destinazione non regolare: {final_dst}")
    orig_mode = stat.S_IMODE(st.st_mode)

if os.path.lexists(tmp_dst):
    os.unlink(tmp_dst)

src_fd = os.open(src, os.O_RDONLY | os.O_NOFOLLOW)
dst_fd = os.open(tmp_dst, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
try:
    while True:
        chunk = os.read(src_fd, 1024 * 1024)
        if not chunk:
            break
        view = memoryview(chunk)
        written = 0
        while written < len(chunk):
            written += os.write(dst_fd, view[written:])
    os.fchmod(dst_fd, orig_mode)
    os.fsync(dst_fd)
finally:
    os.close(src_fd)
    os.close(dst_fd)

os.replace(tmp_dst, final_dst)

# Safe to drop stale WAL/SHM only with --force after fail-closed lsof check passed.
if force:
    for suffix in ("-wal", "-shm"):
        side = final_dst + suffix
        if os.path.lexists(side) and not os.path.islink(side):
            os.unlink(side)

dir_fd = os.open(os.path.dirname(os.path.abspath(final_dst)), os.O_RDONLY)
try:
    os.fsync(dir_fd)
finally:
    os.close(dir_fd)
PYEOF
DEST_TMP=""
echo "dest=$DEST_PATH size=$(du -h "$DEST_PATH" | cut -f1)"
