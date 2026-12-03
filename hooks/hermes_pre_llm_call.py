#!/usr/bin/env python3
"""Wrapper Hermes shell hook per pre_llm_call.

Hermes invia un JSON su stdin con is_first_turn, session_id, ecc.
Se e' il primo turno della sessione, legge STATE.md e restituisce
{"context": "<contenuto>"} su stdout. Tutti gli altri turni: nessun output.

Il flag di first-turn e' fornito da Hermes stesso nel payload; non serve
marcatore su disco. In questo modo il costo e' solo al primo LLM call.
"""
import json
import sys
import os
import traceback
from pathlib import Path

def log(msg):
    try:
        log_path = Path(os.environ.get("VIVAMEM_HOME", str(Path.home() / "vivamem"))) / "hooks.log"
        import time
        with open(log_path, "a") as f:
            f.write(f"{time.strftime('%Y-%m-%d %H:%M:%S')} hermes_pre_llm_call: {msg}\n")
    except Exception:
        pass

try:
    raw = sys.stdin.read() or "{}"
    data = json.loads(raw)
except Exception:
    data = {}

is_first_turn = data.get("extra", {}).get("is_first_turn") or data.get("is_first_turn", False)
if not is_first_turn:
    sys.exit(0)

VIVAMEM_DIR = Path(os.environ.get("VIVAMEM_HOME", str(Path.home() / "vivamem")))
AGENT = os.environ.get("VIVAMEM_AGENT", "hermes").strip() or "hermes"
# Prima leggeva e rigenerava lo STATE GLOBALE invece di quello per agente:
# hermes riceveva le lezioni e il working state di tutti gli altri.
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
            import re as _re
            shown_ids = [int(x) for x in _re.findall(r"\[L(\d+)\|", text)]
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
log(f"STATE.md iniettato ({len(text)} char, session={data.get('extra', {}).get('session_id', data.get('session_id', '?'))[:8]})")
