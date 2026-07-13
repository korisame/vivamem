"""Libreria condivisa per gli hook VivaMem di Claude Code.
Regola fondamentale: un hook non deve MAI bloccare il lavoro. Ogni errore viene
loggato e l'hook esce 0 in silenzio."""

from __future__ import annotations

import json
import os
import sys
import time
import traceback
from pathlib import Path

VIVAMEM_DIR = Path(os.environ.get("VIVAMEM_HOME", str(Path.home() / "vivamem")))
LOG = Path(os.environ.get("VIVAMEM_HOOKS_LOG", str(VIVAMEM_DIR / "hooks.log")))
STATE = Path(os.environ.get("VIVAMEM_STATE", str(Path.home() / ".vivamem" / "STATE.md")))
WINDOW_TOKENS = int(os.environ.get("VIVAMEM_WINDOW_TOKENS", "200000"))
THRESHOLD = float(os.environ.get("VIVAMEM_CHECKPOINT_THRESHOLD", "0.70"))
WARN_COOLDOWN_S = int(os.environ.get("VIVAMEM_WARN_COOLDOWN", "300"))


def log(msg: str) -> None:
    try:
        LOG.parent.mkdir(parents=True, exist_ok=True)
        with LOG.open("a") as f:
            f.write(f"{time.strftime('%Y-%m-%d %H:%M:%S')} {msg}\n")
    except Exception:
        pass


def read_hook_input() -> dict:
    try:
        return json.loads(sys.stdin.read() or "{}")
    except Exception:
        return {}


def get_mem():
    """Import lazy di VivaMem. Solo stdlib, nessuna venv richiesta."""
    sys.path.insert(0, str(VIVAMEM_DIR))
    from core import VivaMem  # noqa
    return VivaMem()


def estimate_context_pct(transcript_path: str) -> float:
    """Stima grezza: byte del transcript / 4 ~ token. Conservativa per design:
    sovrastima leggermente (il transcript contiene anche metadati JSON),
    quindi l'allarme scatta un po' prima del limite reale. Va bene cosi'."""
    try:
        size = Path(transcript_path).stat().st_size
        return (size / 4) / WINDOW_TOKENS
    except Exception:
        return 0.0


def transcript_tail(transcript_path: str, max_chars: int = 12000) -> str:
    """Estrae il testo utile (ruoli+contenuti) dalla coda del transcript JSONL.
    E' il payload del checkpoint lossless: raw, non riassunto.
    Supporta sia il formato Claude Code ({message:{role,content}}) sia i
    rollout Codex ({type, payload:{role,content:[{type:*_text, text}]}})."""
    out: list[str] = []
    try:
        lines = Path(transcript_path).read_text(errors="replace").splitlines()
        for line in reversed(lines):
            try:
                obj = json.loads(line)
            except Exception:
                continue
            msg = obj.get("message") or obj.get("payload") or obj
            if not isinstance(msg, dict):
                continue
            role = msg.get("role", "")
            content = msg.get("content", "")
            if isinstance(content, list):
                content = " ".join(c.get("text", "") for c in content
                                   if isinstance(c, dict) and c.get("text"))
            if role and content:
                out.append(f"[{role}] {content}")
            if sum(len(x) for x in out) > max_chars:
                break
        return "\n".join(reversed(out))[-max_chars:]
    except Exception as e:
        log(f"transcript_tail error: {e}")
        return ""


def newest_codex_rollout() -> str:
    """Fallback per gli hook Codex se il payload non porta transcript_path:
    il rollout JSONL piu' recente in ~/.codex/sessions."""
    try:
        root = Path(os.environ.get("CODEX_HOME", str(Path.home() / ".codex")))
        files = (root / "sessions").rglob("*.jsonl")
        latest = max(files, key=lambda p: p.stat().st_mtime, default=None)
        return str(latest) if latest else ""
    except Exception:
        return ""


def cooldown_ok(session_id: str, kind: str) -> bool:
    """Throttling: max un'azione per (sessione, tipo) ogni WARN_COOLDOWN_S."""
    marker = Path("/tmp") / f"vivamem_{kind}_{session_id or 'na'}"
    now = time.time()
    try:
        if marker.exists() and now - marker.stat().st_mtime < WARN_COOLDOWN_S:
            return False
        marker.touch()
        return True
    except Exception:
        return True


def safe_main(fn) -> None:
    """Wrapper: esegue l'hook, qualsiasi crash viene loggato e silenziato."""
    try:
        fn()
    except Exception:
        log("HOOK CRASH (silenziato):\n" + traceback.format_exc())
    sys.exit(0)
