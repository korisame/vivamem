#!/usr/bin/env python3
"""Wrapper Hermes shell hook per pre_llm_call (VivaMem v4.0).

Primo turno della sessione: inietta STATE per-agente (`<vivamem-state>`).
Turni successivi: se il payload contiene il prompt utente, esegue
auto-recall a riflesso (`<vivamem-recall>`) con cooldown di sessione e
restituisce `{"context": "..."}` solo ad alta confidenza; altrimenti silenzio.
"""
import hashlib
import json
import os
import re
import sys
import time
from pathlib import Path

_COOLDOWN_S = 1200
_REPO_ROOT = Path(__file__).resolve().parent.parent
_DEFAULT_HOME = _REPO_ROOT if (_REPO_ROOT / "core.py").exists() else (Path.home() / "vivamem")
VIVAMEM_DIR = Path(os.environ.get("VIVAMEM_HOME", str(_DEFAULT_HOME)))


def log(msg):
    try:
        log_path = Path(os.environ.get("VIVAMEM_HOOKS_LOG", str(VIVAMEM_DIR / "hooks.log")))
        with open(log_path, "a") as f:
            f.write(f"{time.strftime('%Y-%m-%d %H:%M:%S')} hermes_pre_llm_call: {msg}\n")
    except Exception:
        pass


def _cooldown_path(sid: str) -> Path:
    s = sid or "default"
    digest = hashlib.sha1(s.encode("utf-8")).hexdigest()[:16]
    return Path("/tmp") / f"vivamem_ar_hermes_{digest}.json"


def _load_recent(sid: str, now: float) -> dict[str, float]:
    p = _cooldown_path(sid)
    try:
        if not p.exists():
            return {}
        raw = json.loads(p.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            return {}
        return {str(k): float(v) for k, v in raw.items() if (now - float(v)) < _COOLDOWN_S}
    except Exception:
        return {}


def _save_recent(sid: str, data: dict[str, float]) -> None:
    try:
        _cooldown_path(sid).write_text(json.dumps(data), encoding="utf-8")
    except Exception:
        pass


default_sock = Path.home() / ".vivamem" / "embed.sock"
if default_sock.exists() and not os.environ.get("VIVAMEM_EMBED_SOCKET"):
    os.environ["VIVAMEM_EMBED_SOCKET"] = str(default_sock)

try:
    raw = sys.stdin.read() or "{}"
    data = json.loads(raw)
except Exception:
    data = {}

AGENT = os.environ.get("VIVAMEM_AGENT", "hermes").strip() or "hermes"
sid = str(data.get("extra", {}).get("session_id") or data.get("session_id") or "default")
is_first_turn = data.get("extra", {}).get("is_first_turn") or data.get("is_first_turn", False)

if not is_first_turn:
    prompt = str(
        data.get("prompt")
        or data.get("user_message")
        or data.get("extra", {}).get("prompt")
        or ""
    ).strip()
    if not prompt:
        sys.exit(0)
    try:
        sys.path.insert(0, str(VIVAMEM_DIR))
        from core import VivaMem
        now = time.time()
        recent = _load_recent(sid, now)
        res = VivaMem().auto_recall(prompt, agent=AGENT, exclude_keys=set(recent))
        if not res.get("injected") or not res.get("text"):
            sys.exit(0)
        for k in res.get("keys") or []:
            recent[str(k)] = now
        _save_recent(sid, recent)
        print(json.dumps({"context": res["text"]}))
        log(f"auto_recall iniettato ({len(res.get('keys', []))} items, session={sid[:8]})")
    except Exception as e:
        log(f"auto_recall fallito ({e})")
    sys.exit(0)

STATE = Path(os.environ.get(
    "VIVAMEM_STATE_AGENT",
    str(Path.home() / ".vivamem" / "state" / f"STATE-{AGENT}.md")))

try:
    sys.path.insert(0, str(VIVAMEM_DIR))
    from core import VivaMem
    text = VivaMem().render_state(agent=AGENT, mark_shown=True).strip()
except Exception as e:
    log(f"render_state fallito ({e}), fallback su file")
    try:
        text = STATE.read_text(encoding="utf-8").strip() if STATE.exists() else ""
        if text:
            shown_ids = [int(x) for x in re.findall(r"\[L(\d+)\|", text)]
            if shown_ids:
                try:
                    VivaMem().record_lessons_shown(shown_ids, dedup_daily=True)
                except Exception:
                    pass
    except Exception as e2:
        log(f"errore lettura STATE: {e2}")
        sys.exit(0)

if not text:
    sys.exit(0)

context = (
    "<vivamem-state>\n" + text + "\n</vivamem-state>\n"
    "Memoria condivisa caricata. Dettagli on-demand: memory_recall(query), memory_get_episode(id)."
)
print(json.dumps({"context": context}))
log(f"STATE.md iniettato ({len(text)} char, session={sid[:8]})")
