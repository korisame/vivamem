#!/usr/bin/env python3
"""UserPromptSubmit hook: auto-recall a riflesso ad alta confidenza (VivaMem v4.0).

Legge il prompt dell'utente da stdin, interroga VivaMem (fatti, dossier,
lezioni, open_loops) con cooldown per sessione, e inietta un blocco compatto
SOLO se almeno un elemento supera la soglia di confidenza. Altrimenti esce 0
in silenzio (0 token)."""

from __future__ import annotations

import hashlib
import json
import os
import re
import time
from pathlib import Path

from _lib import INTERNAL, get_mem, log, read_hook_input, safe_main

_COOLDOWN_S = 1200  # 20 minuti tra reiniezioni identiche nella stessa sessione


def _cooldown_path(sid: str) -> Path:
    s = sid or "default"
    digest = hashlib.sha1(s.encode("utf-8")).hexdigest()[:16]
    return Path("/tmp") / f"vivamem_ar_{digest}.json"


def _load_recent_keys(sid: str, now: float) -> dict[str, float]:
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


def _save_recent_keys(sid: str, data: dict[str, float]) -> None:
    try:
        _cooldown_path(sid).write_text(json.dumps(data), encoding="utf-8")
    except Exception:
        pass


def main() -> None:
    if INTERNAL:
        return
    default_sock = Path.home() / ".vivamem" / "embed.sock"
    if default_sock.exists() and not os.environ.get("VIVAMEM_EMBED_SOCKET"):
        os.environ["VIVAMEM_EMBED_SOCKET"] = str(default_sock)

    data = read_hook_input()
    prompt = str(
        data.get("prompt")
        or data.get("user_prompt")
        or data.get("message")
        or ""
    ).strip()
    if not prompt:
        return
    sid = str(data.get("session_id") or data.get("conversation_id") or "default")
    agent = os.environ.get("VIVAMEM_AGENT", "").strip() or (
        "codex" if os.environ.get("CODEX_HOME") else "claude-code"
    )
    now = time.time()
    recent = _load_recent_keys(sid, now)
    res = get_mem().auto_recall(prompt, agent=agent, exclude_keys=set(recent))
    if not res.get("injected") or not res.get("text"):
        return
    for k in res.get("keys") or []:
        recent[str(k)] = now
    _save_recent_keys(sid, recent)

    if os.environ.get("CODEX_HOME"):
        print(json.dumps({"hookEventName": "UserPromptSubmit", "additionalContext": res["text"]}))
        log(f"auto_recall: {len(res.get('keys', []))} items in {res.get('latency_ms')}ms (Codex)")
    else:
        print(res["text"])
        log(f"auto_recall: {len(res.get('keys', []))} items in {res.get('latency_ms')}ms (Claude Code)")


if __name__ == "__main__":
    safe_main(main)
