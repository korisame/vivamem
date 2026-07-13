#!/usr/bin/env python3
"""UserPromptSubmit hook: guardia del contesto.
Stima l'uso della finestra dal transcript; oltre la soglia (default 70%):
  1. salva immediatamente un checkpoint raw lossless in VivaMem (coda del transcript),
  2. inietta una direttiva all'agente: scrivere un checkpoint STRUTTURATO
     (memory_remember kind=decision) e avvisare l'utente di riavviare.
Doppia rete: anche se l'agente ignora la direttiva, il raw e' gia' salvo.
Throttling: max un allarme ogni 5 min per sessione."""

from _lib import (THRESHOLD, cooldown_ok, estimate_context_pct, get_mem, log,
                  read_hook_input, safe_main, transcript_tail)


def main():
    data = read_hook_input()
    tp = data.get("transcript_path", "")
    sid = data.get("session_id", "")
    if not tp:
        return
    pct = estimate_context_pct(tp)
    if pct < THRESHOLD or not cooldown_ok(sid, "guard"):
        return

    # 1) checkpoint raw immediato (non dipende dall'agente)
    try:
        tail = transcript_tail(tp)
        if tail:
            eid = get_mem().remember(
                f"[AUTO-CHECKPOINT raw @ {pct:.0%} contesto, sessione {sid[:8]}]\n{tail}",
                agent="claude-code", kind="event",
                tags=["auto-checkpoint", "raw"], importance=0.6)
            log(f"context_guard: raw checkpoint ep:{eid} @ {pct:.0%}")
    except Exception as e:
        log(f"context_guard: raw checkpoint fallito ({e})")

    # 2) direttiva all'agente (stdout -> contesto)
    print(
        f"[VIVAMEM CONTEXT GUARD] Finestra di contesto stimata al {pct:.0%} "
        f"(soglia {THRESHOLD:.0%}). PRIMA di rispondere alla richiesta: "
        "1) chiama memory_remember con kind='decision', importance=0.9, "
        "agent='claude-code', contenuto = riepilogo strutturato della sessione "
        "(obiettivo, stato, decisioni prese, prossimi passi, path dei file toccati). "
        "2) Aggiorna il working state con update_state(agent='claude-code'): "
        "current_task, next_step, open_loops, blockers. La sessione nuova li "
        "ritrova nello STATE per-agente. "
        "3) Poi rispondi alla richiesta e AVVISA l'utente: 'Contesto quasi pieno, "
        "checkpoint salvato in VivaMem: conviene riavviare la sessione, ripartira' "
        "da memory_get_state senza perdere nulla.'")


safe_main(main)
