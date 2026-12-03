"""Libreria condivisa per gli hook VivaMem di Claude Code.
Regola d'oro: un hook non deve MAI bloccare il lavoro. Ogni errore viene
loggato e l'hook esce 0 in silenzio. Audit 2026-09-06 (RAW-10, C7): il
silenzio non e' piu' invisibile. record_hook_error() scrive l'ultimo errore
in meta.hook_last_error quando il DB e' raggiungibile, e memory_health() lo
espone sotto `hooks`."""

from __future__ import annotations

import json
import os
import sys
import time
import traceback
from pathlib import Path
from typing import Iterator

# Il codice da importare e' quello di cui questo file fa parte: prima il
# default era ~/vivamem, quindi un checkout in un'altra cartella eseguiva gli
# hook con il core di un'altra copia (e con uno schema potenzialmente diverso).
VIVAMEM_DIR = Path(os.environ.get(
    "VIVAMEM_HOME", str(Path(__file__).resolve().parent.parent)))
LOG = Path(os.environ.get("VIVAMEM_HOOKS_LOG", str(VIVAMEM_DIR / "hooks.log")))
STATE = Path(os.environ.get("VIVAMEM_STATE", str(Path.home() / ".vivamem" / "STATE.md")))
WINDOW_TOKENS = int(os.environ.get("VIVAMEM_WINDOW_TOKENS", "200000"))
THRESHOLD = float(os.environ.get("VIVAMEM_CHECKPOINT_THRESHOLD", "0.70"))
WARN_COOLDOWN_S = int(os.environ.get("VIVAMEM_WARN_COOLDOWN", "300"))

# Marcatore delle sessioni lanciate DA VivaMem (ciclo notturno). Senza,
# `claude -p` faceva scattare il proprio SessionEnd e riscriveva in memoria
# 16 KB del proprio prompt di consolidamento, che poi rientrava nel backlog da
# consolidare: episodi 3385, 3500, 3683, 3865 verificati.
INTERNAL = os.environ.get("VIVAMEM_INTERNAL", "").strip() == "1"

_CURRENT_HOOK = Path(sys.argv[0]).name if sys.argv and sys.argv[0] else "hook"
_LOG_MAX_BYTES = 1_048_576


def log(msg: str) -> None:
    try:
        LOG.parent.mkdir(parents=True, exist_ok=True)
        try:
            if LOG.stat().st_size > _LOG_MAX_BYTES:
                LOG.replace(LOG.parent / f"{LOG.name}.1")
        except FileNotFoundError:
            pass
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


def record_hook_error(error: str, mem=None) -> None:
    """RAW-10: traccia strutturata dell'ultimo errore inghiottito, leggibile
    da memory_health(). Se il DB non e' raggiungibile resta solo il log."""
    payload = json.dumps({"hook": _CURRENT_HOOK, "error": str(error)[:500],
                          "ts": time.time()})
    try:
        m = mem or get_mem()
        with m.write():
            m.con.execute(
                "INSERT OR REPLACE INTO meta (key, value) VALUES "
                "('hook_last_error', ?)", (payload,))
    except Exception as e:
        log(f"record_hook_error fallito: {e}")


def estimate_context_pct(transcript_path: str) -> float:
    """Stima grezza: byte del transcript / 4 ~ token. Conservativa per design:
    sovrastima leggermente (il transcript contiene anche metadati JSON),
    quindi l'allarme scatta un po' prima del limite reale. Va bene cosi'."""
    try:
        size = Path(transcript_path).stat().st_size
        return (size / 4) / WINDOW_TOKENS
    except Exception:
        return 0.0


def _message_text(obj: dict) -> tuple[str, str]:
    """(role, text) da una riga JSONL in formato Claude Code
    ({message:{role,content}}) o Codex ({type, payload:{role,content:[...]}})."""
    msg = obj.get("message") or obj.get("payload") or obj
    if not isinstance(msg, dict):
        return "", ""
    role = msg.get("role", "")
    content = msg.get("content", "")
    if isinstance(content, list):
        content = " ".join(c.get("text", "") for c in content
                           if isinstance(c, dict) and c.get("text"))
    if not isinstance(content, str):
        content = ""
    return str(role or ""), content


def iter_transcript(transcript_path: str, offset: int = 0
                    ) -> Iterator[tuple[str, str, int]]:
    """Righe COMPLETE del transcript JSONL dopo `offset` byte (RAW-05).

    Produce (role, text, end_offset) per ogni messaggio con ruolo e testo;
    end_offset e' la posizione in byte subito dopo il newline della riga, cosi'
    il chiamante puo' far avanzare il registro delle sorgenti in modo esatto.
    Una riga finale senza newline (scrittura in corso) NON viene consumata:
    tornera' intera alla prossima invocazione. Le righe non-JSON o senza
    messaggio avanzano l'offset senza produrre nulla."""
    with open(transcript_path, "rb") as f:
        f.seek(offset)
        pos = offset
        while True:
            raw = f.readline()
            if not raw:
                break
            if not raw.endswith(b"\n"):
                break  # riga parziale: non consumata
            pos += len(raw)
            try:
                obj = json.loads(raw.decode("utf-8", "replace"))
            except Exception:
                yield "", "", pos
                continue
            if not isinstance(obj, dict):
                yield "", "", pos
                continue
            role, text = _message_text(obj)
            yield role, text, pos


def transcript_tail(transcript_path: str, max_chars: int = 12000) -> str:
    """Estrae il testo utile (ruoli+contenuti) dalla coda del transcript JSONL.
    Serve al context_guard (checkpoint di emergenza), NON piu' al dump di
    sessione, che da RAW-05 legge il delta completo con iter_transcript."""
    out: list[str] = []
    try:
        lines = Path(transcript_path).read_text(errors="replace").splitlines()
        for line in reversed(lines):
            try:
                obj = json.loads(line)
            except Exception:
                continue
            if not isinstance(obj, dict):
                continue
            role, content = _message_text(obj)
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
    """Wrapper: esegue l'hook, qualsiasi crash viene loggato e silenziato,
    ma registrato in meta.hook_last_error se il DB risponde (C7)."""
    try:
        fn()
    except Exception as e:
        log("HOOK CRASH (silenziato):\n" + traceback.format_exc())
        try:
            record_hook_error(f"{type(e).__name__}: {e}")
        except Exception:
            pass
    sys.exit(0)
