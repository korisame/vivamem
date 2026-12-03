#!/usr/bin/env python3
"""UserPromptSubmit hook: guardia del contesto (RITIRATO dal setup di default,
vedi INTEGRATION.md).
Stima l'uso della finestra dal transcript; oltre la soglia (default 70%):
  1. salva SUBITO un checkpoint raw di emergenza in VivaMem: la CODA del
     transcript (12k caratteri), NON il transcript intero. La copia completa
     la fa session_dump.py (PreCompact/SessionEnd) con il registro a offset.
  2. inietta una direttiva all'agente: memory_task_checkpoint(reason=
     'compaction') e avvisare l'utente di riavviare.
Doppia rete: anche se l'agente ignora la direttiva, la coda e' gia' salva.
Throttling: max un allarme ogni 5 min per sessione."""

from _lib import (INTERNAL, THRESHOLD, cooldown_ok, estimate_context_pct,
                  get_mem, log, read_hook_input, safe_main, transcript_tail)


def main():
    if INTERNAL:
        return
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
                tags=["auto-checkpoint", "raw"], importance=0.6,
                tier="bulk", session_id=sid, source_kind="transcript")
            log(f"context_guard: raw checkpoint ep:{eid} @ {pct:.0%}")
    except Exception as e:
        log(f"context_guard: raw checkpoint fallito ({e})")

    # 2) direttiva all'agente (stdout -> contesto)
    # TSK-06: un checkpoint da compattazione e' distinguibile da una fine
    # sessione o da una chiusura: reason='compaction', e il task NON si chiude
    # (memory_task_complete e' solo per il lavoro finito).
    print(
        f"[VIVAMEM CONTEXT GUARD] Finestra di contesto stimata al {pct:.0%} "
        f"(soglia {THRESHOLD:.0%}). PRIMA di rispondere alla richiesta: "
        "1) chiama memory_task_checkpoint(reason='compaction', task_id=<id del "
        "task in corso>, status, summary, next_step, resume_condition, blockers, "
        "open_loops): scrive in una sola transazione l'episodio di checkpoint e "
        "le chiavi di working state, che la sessione nuova ritrova nello STATE "
        "per-agente. NON chiamare memory_task_complete: il task non e' finito. "
        "2) Poi rispondi alla richiesta e AVVISA l'utente: 'Contesto quasi pieno, "
        "checkpoint salvato in VivaMem: conviene riavviare la sessione, ripartira' "
        "da memory_get_state senza perdere nulla.'")


safe_main(main)
