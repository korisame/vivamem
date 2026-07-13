#!/usr/bin/env python3
"""PreCompact + SessionEnd hook (stesso script, evento letto dall'input).
Rete di sicurezza lossless:
  - PreCompact: prima di QUALSIASI /compact (manuale incluso) la coda raw
    del transcript finisce in VivaMem. Compattare non perde piu' nulla.
  - SessionEnd: alla chiusura della sessione, dump raw finale.
Non inietta nulla nel contesto: scrive solo su DB."""

import os

from _lib import (get_mem, log, newest_codex_rollout, read_hook_input,
                  safe_main, transcript_tail)


def main():
    data = read_hook_input()
    tp = (data.get("transcript_path") or data.get("rollout_path")
          or data.get("session_file") or "")
    if not tp and os.environ.get("CODEX_HOME"):
        tp = newest_codex_rollout()
    sid = data.get("session_id", "")
    event = data.get("hook_event_name", "unknown")
    if not tp:
        log(f"{event}: nessun transcript path nel payload, dump saltato")
        return
    tail = transcript_tail(tp, max_chars=16000)
    if not tail:
        return
    agent = os.environ.get("VIVAMEM_AGENT", "").strip() or "claude-code"
    trigger = data.get("trigger", "")
    label = f"[{event}{'/' + trigger if trigger else ''} dump raw, sessione {sid[:8]}]"
    eid = get_mem().remember(
        f"{label}\n{tail}", agent=agent, kind="event",
        tags=["session-dump", event.lower()], importance=0.5)
    log(f"{event}: dump raw ep:{eid} ({len(tail)} char)")


safe_main(main)
