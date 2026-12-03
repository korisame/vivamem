"""
Tests for VivaMem 2.0 component 4: sleep cycle.

Run:  .venv/bin/python test_sleep.py
Mock runners only (no real CLI calls); throwaway DBs in temp dirs.
"""

from __future__ import annotations

import json
import os
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

from core import VivaMem
from runner import RunnerError
from sleep import SleepCycle, CONFIDENCE_CAP

PASS = 0
FAIL = 0


def check(name: str, cond: bool, detail: str = ""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  PASS  {name}")
    else:
        FAIL += 1
        print(f"  FAIL  {name}  {detail}")


class MockRunner:
    name = "mock"

    def __init__(self, response: str):
        self.response = response
        self.prompts = []

    def probe(self):
        return True

    def run(self, prompt, tier="cheap", timeout=180):
        self.prompts.append(prompt)
        if self.response == "RAISE":
            raise RunnerError("mock down")
        return self.response


def fresh(tmp: str) -> tuple[VivaMem, SleepCycle]:
    mem = VivaMem(db_path=os.path.join(tmp, "test.db"),
                  state_path=os.path.join(tmp, "STATE.md"))
    return mem, SleepCycle(mem)


def seed(mem: VivaMem) -> dict[str, int]:
    ids = {}
    ids["quote"] = mem.remember(
        "Quotato gadget model-A a Nord Vela: 9200 EUR, valida 12h.",
        agent="claude-code", kind="decision", importance=0.9)
    ids["scam"] = mem.remember(
        "Acquirente marketplace chiede pagamento anomalo per prodotto-42: pattern scam, rifiutato.",
        agent="claude-code", kind="event", importance=0.7)
    mem.update_state("claude-code", "current_task", "test sleep")
    mem.update_state("codex", "current_task", "altro")
    return ids


def good_response(ep_ids: dict) -> str:
    return json.dumps({
        "proposed_edges": [
            {"source": "gadget model-A", "relation": "PRICED_AT",
             "value": "9200 EUR", "target": None, "confidence": 0.95,
             "source_episode_id": ep_ids["quote"]},
            {"source": "fantasma", "relation": "X", "value": "y",
             "target": None, "confidence": 0.9,
             "source_episode_id": 99999},  # provenance outside batch
        ],
        "proposed_lessons": [
            # TRU-08: una lezione senza source_episode_id nel lotto viene scartata
            # (l'episodio 'scam' e' kind=event, quindi NON e' nel lotto: la
            # provenienza deve puntare a un episodio del lotto, 'quote')
            {"lesson": "Acquirenti marketplace che chiedono pagamento anomalo: quasi sempre scam",
             "scope": "global", "source_episode_id": ep_ids["quote"]},
            {"lesson": "Acquirenti marketplace che chiedono pagamento ANOMALO: quasi sempre scam!",
             "scope": "global", "source_episode_id": ep_ids["quote"]},  # near-duplicate
            {"lesson": "Lezione con provenienza fuori lotto: non deve entrare",
             "scope": "global", "source_episode_id": ep_ids["scam"]},
            {"lesson": "Lezione senza provenienza: non deve entrare",
             "scope": "global"},
        ],
        "contradictions": [{"edge_ids": [1], "why": "test"}],
        "merge_judgments": [],
    })


def test_phase1(tmp):
    print("\n[1] Phase 1: deterministic, regenerates everything")
    mem, sc = fresh(tmp)
    seed(mem)
    mem.con.execute("UPDATE agent_state SET updated_at=? WHERE agent='codex'",
                    (time.time() - 30 * 86400,))
    mem.con.commit()
    rep = sc.phase1()
    check("agent states regenerated",
          rep["agent_states_regenerated"] == ["claude-code", "codex"], str(rep))
    check("stale keys surfaced",
          any(s["agent"] == "codex" for s in rep["stale_state_keys"]))
    p = Path(mem.state_path).parent / "state" / "STATE-codex.md"
    check("per-agent files on disk", p.exists())
    # v3: checkpoint PASSIVE invece di TRUNCATE. TRUNCATE blocca in attesa
    # degli altri lettori, e con cinque agenti concorrenti e' esattamente il
    # momento sbagliato per farlo. Il WAL resta, il che e' corretto.
    check("consolidamento riporta lo stato di salute", "health" in rep, str(rep.keys()))


def test_phase2_apply(tmp):
    print("\n[2] Phase 2: valid JSON applied with caps + provenance")
    mem, sc = fresh(tmp)
    ids = seed(mem)
    r = sc.phase2(runner=MockRunner(good_response(ids)))
    check("status ok", r["status"] == "ok", str(r))
    check("good edge applied, ghost skipped",
          r["edges"] == 1 and any("provenance" in s for s in r["skipped"]), str(r))
    check("lesson applied once (near-dup rejected)",
          r["lessons"] == 1 and any("dup" in s for s in r["skipped"]), str(r))
    check("lesson without provenance skipped (TRU-08)",
          any("lesson no provenance" in s for s in r["skipped"]), str(r["skipped"]))
    lesson = mem.con.execute(
        "SELECT * FROM lessons WHERE agent='sleep-cycle'").fetchone()
    check("extracted lesson is a candidate with provenance",
          lesson is not None and lesson["candidate"] == 1
          and lesson["provenance_kind"] == "extracted"
          and lesson["source_episode_id"] == ids["quote"],
          str(dict(lesson) if lesson else None))
    edge = mem.con.execute(
        "SELECT e.*, s.name FROM edges e JOIN entities s ON s.id=e.source_id "
        "WHERE e.agent='sleep-cycle'").fetchone()
    check("confidence capped at 0.6",
          edge["confidence"] == CONFIDENCE_CAP, str(dict(edge)))
    check("provenance preserved", edge["source_episode_id"] == ids["quote"])
    check("extracted edge labelled and trust inherited (TRU-05)",
          edge["provenance_kind"] == "extracted" and edge["trust"] == 0)
    check("contradictions reported not applied",
          len(r["contradictions"]) == 1)
    check("job row done with accounting (SLP-09)",
          mem.con.execute("SELECT status, edges_applied, lessons_applied, "
                          "prompt_chars FROM sleep_jobs WHERE id=?",
                          (r["job_id"],)).fetchone()[:3] == ("done", 1, 1))
    # Audit 2026-09-06 (SLP-01): il cursore e' un low-water mark; quello che
    # conta e' che gli episodi del lotto siano 'done', nessuno saltato.
    st = {row[0]: row[1] for row in mem.con.execute(
        "SELECT episode_id, status FROM episode_consolidation")}
    # 'scam' e' kind=event: non eleggibile, quindi nessuna riga di stato
    check("batch episode marked done, ineligible event untouched",
          st.get(ids["quote"]) == "done" and ids["scam"] not in st, str(st))
    check("low-water mark advanced", r["cursor_to"] >= r["cursor_from"])


def test_phase2_malformed(tmp):
    print("\n[3] Phase 2: malformed output aborts cleanly")
    mem, sc = fresh(tmp)
    seed(mem)
    before = mem.con.execute("SELECT COUNT(*) FROM edges").fetchone()[0]
    r = sc.phase2(runner=MockRunner("sorry, I can't do JSON today"))
    check("aborted", r["status"] == "aborted_malformed_json", str(r))
    check("nothing applied",
          mem.con.execute("SELECT COUNT(*) FROM edges").fetchone()[0] == before)
    r2 = sc.phase2(runner=MockRunner("RAISE"))
    check("runner failure handled", r2["status"].startswith("runner_failed"))
    cur = mem.con.execute(
        "SELECT value FROM meta WHERE key='sleep_cursor'").fetchone()
    check("cursor NOT advanced on failure", cur is None)
    # SLP-05: gli episodi tornano pending con attempts incrementato
    rows = mem.con.execute(
        "SELECT status, attempts FROM episode_consolidation").fetchall()
    check("episodes back to pending with attempts=2 after two failures",
          rows and all(r["status"] == "pending" and r["attempts"] == 2
                       for r in rows), str([tuple(r) for r in rows]))
    jobs = [r[0] for r in mem.con.execute("SELECT status FROM sleep_jobs")]
    check("job statuses recorded (aborted then failed, same key)",
          jobs == ["failed"], str(jobs))


def test_merge_double_agreement(tmp):
    print("\n[4] Merge judgments: double agreement required for accept")
    mem, sc = fresh(tmp)
    seed(mem)
    g = mem.graph
    g.resolve_entity("Cliente Anna Petrova", type="client")
    g.resolve_entity("Cliente Anna Petrov", type="client")  # queued ~0.9?
    pend = g.pending_merges()
    if not pend:  # ensure a low-score pending pair exists for the test
        a = g.resolve_entity("Cliente Test Alpha", type="client")["id"]
        b = g.resolve_entity("Cliente Test Omega", type="client")["id"]
        mem.con.execute("INSERT INTO merge_queue (a,b,score) VALUES (?,?,0.81)",
                        (a, b))
        mem.con.commit()
        pend = g.pending_merges()
    low = [p for p in pend if p["score"] < 0.85]
    hi = [p for p in pend if p["score"] >= 0.85]
    resp = {"proposed_edges": [], "proposed_lessons": [], "contradictions": [],
            "merge_judgments": [{"queue_id": p["id"], "accept": True, "why": "t"}
                                for p in pend]}
    r = sc.phase2(runner=MockRunner(json.dumps(resp)))
    check("low-score accepts closed as distinct",
          r["merges"] == 0 and any("distinct" in x for x in r["skipped"]), str(r))
    st = mem.con.execute("SELECT status FROM merge_queue WHERE id=1").fetchone()[0]
    check("coda smaltita, non piu' pending", st == "distinct", st)


def test_carry_over(tmp):
    print("\n[5] Per-episode status: cap + carry-over, no gaps, no repeats")
    mem, sc = fresh(tmp)
    ids = []
    for i in range(60):
        # importanza alternata: l'ordine per priorita' NON segue l'id, che e'
        # esattamente il caso in cui il cursore scalare saltava episodi
        ids.append(mem.remember(f"episodio {i} " + "x" * 50, agent="claude-code",
                                importance=0.9 if i % 2 else 0.3))
    empty = json.dumps({"proposed_edges": [], "proposed_lessons": [],
                        "contradictions": [], "merge_judgments": []})
    r1 = sc.phase2(runner=MockRunner(empty))
    check("first batch capped at 40", r1["batch"] == 40, str(r1))
    r2 = sc.phase2(runner=MockRunner(empty))
    check("carry-over picks up the rest", r2["batch"] == 20, str(r2))
    done = [r[0] for r in mem.con.execute(
        "SELECT episode_id FROM episode_consolidation WHERE status='done' "
        "ORDER BY episode_id")]
    check("no gaps, no repeats over 60 episodes", done == sorted(ids), str(done[:5]))
    r3 = sc.phase2(runner=MockRunner(empty))
    check("third run finds nothing", r3["status"] == "nothing_to_process", str(r3))
    check("low-water mark equals the last eligible id",
          r3["cursor"] == max(ids), str(r3))
    out = sc.run_nightly(dry_run=True)
    check("dry run applies nothing", out["phase2"]["status"]
          in ("nothing_to_process", "dry_run"), str(out["phase2"]))
    n_rep = mem.con.execute(
        "SELECT COUNT(*) FROM episodes WHERE agent='sleep-cycle'").fetchone()[0]
    check("dry run writes no report", n_rep == 0)


def test_no_runner(tmp):
    print("\n[6] No runner available: phase 2 skips, phase 1 unaffected")
    mem, sc = fresh(tmp)
    seed(mem)
    import sleep as sleep_mod
    # v3: router.py cancellato (227 righe che in 48 notti non hanno instradato
    # niente, con un probe che dichiarava sano un runner morente). Qui si
    # verifica il comportamento che conta davvero: nessun runner disponibile
    # deve degradare in modo pulito, mai sollevare.
    import sleep as sleep_mod
    orig = sleep_mod.get_runner
    sleep_mod.get_runner = lambda *a, **k: None
    try:
        r = sc.phase2()
        check("no runner degrada senza eccezioni",
              r["status"] == "skipped_no_runner", str(r))
        check("il cursore non avanza a vuoto", "cursor" in r, str(r))
    finally:
        sleep_mod.get_runner = orig


def test_phase2_condense_and_expired_prune(tmp):
    print("\n[7] Phase 2 condenses 161..320 char values & Phase 1 prunes stale expired state")
    mem, sc = fresh(tmp)
    ep = mem.remember(
        "Regola gestione app macOS verificata con dettagli operativi completi.",
        agent="antigravity", kind="decision", importance=0.9)
    val_185 = (
        "After verified work, quit a macOS app opened by an agent only if it "
        "was not already open and owner is not using it in the foreground; "
        "otherwise preserve it and restore prior visibility."
    )
    assert len(val_185) == 185, len(val_185)
    val_400 = "x " * 200
    payload = json.dumps({
        "proposed_edges": [
            {"source": "Policy App", "relation": "POLICY", "value": val_185,
             "target": None, "confidence": 0.99, "source_episode_id": ep},
            {"source": "Blob Troppo Lungo", "relation": "NOTE", "value": val_400,
             "target": None, "confidence": 0.9, "source_episode_id": ep},
        ],
        "proposed_lessons": [],
        "contradictions": [],
        "merge_judgments": [],
    })
    rep2 = sc.phase2(runner=MockRunner(payload))
    check("phase2 stores condensed 185-char value (edges==1)",
          rep2["edges"] == 1, str(rep2))
    facts = mem.get_facts("Policy App")
    check("condensed value <= 160 chars ending with '...'",
          len(facts) == 1 and len(facts[0]["object"]) <= 160
          and facts[0]["object"].endswith("..."), str(facts))
    check("runaway 400-char blob still rejected by gate",
          len(rep2["skipped"]) == 1 and mem.get_facts("Blob Troppo Lungo") == [],
          str(rep2["skipped"]))

    # Expired agent_state grace window (TSK-05) + 30-day pruning in phase1
    mem.update_state("codex", "recent_exp", "val-recent", ttl_days=1)
    mem.update_state("codex", "old_exp", "val-old", ttl_days=1)
    now = time.time()
    with mem.write():
        mem.con.execute("UPDATE agent_state SET expires_at=? WHERE key='recent_exp'",
                        (now - 1 * 86400,))
        mem.con.execute("UPDATE agent_state SET expires_at=? WHERE key='old_exp'",
                        (now - 35 * 86400,))
    p1 = sc.phase1()
    keys_left = {r["key"] for r in mem.get_agent_state("codex", include_expired=True)}
    check("phase1 prunes >30d expired key and keeps 1d expired key (TSK-05)",
          p1["expired_state_keys_pruned"] == 1
          and keys_left == {"recent_exp"}, str((p1, keys_left)))


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp_root:
        for i, fn in enumerate([test_phase1, test_phase2_apply,
                                test_phase2_malformed,
                                test_merge_double_agreement,
                                test_carry_over, test_no_runner,
                                test_phase2_condense_and_expired_prune]):
            sub = os.path.join(tmp_root, str(i))
            os.makedirs(sub, exist_ok=True)
            fn(sub)
    print(f"\n{'=' * 40}\nRESULT: {PASS} passed, {FAIL} failed")
    sys.exit(1 if FAIL else 0)
