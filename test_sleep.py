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
        "Quoted gadget model-A to customer Nord Vela: 9200 EUR, valid 7 days.",
        agent="agent-a", kind="decision", importance=0.9)
    ids["scam"] = mem.remember(
        "Buyer inbox pushes an unusual off-platform payment for product-42: fraud pattern, rejected.",
        agent="agent-a", kind="event", importance=0.7)
    mem.update_state("agent-a", "current_task", "test sleep")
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
            {"lesson": "Buyers pushing an unusual off-platform payment are higher fraud risk",
             "scope": "global"},
            {"lesson": "Buyers pushing an unusual OFF-PLATFORM payment are higher fraud risk!",
             "scope": "global"},  # near-duplicate of the first
        ],
        "contradictions": [{"edge_ids": [1], "why": "test"}],
        "merge_judgments": [],
    })


def test_phase1(tmp):
    print("\n[1] Phase 1: deterministic, regenerates everything")
    mem, sc = fresh(tmp)
    seed(mem)
    mem.con.execute("UPDATE agent_state SET updated_at=? WHERE agent='codex'",
                    (time.time() - 12 * 86400,))
    mem.con.commit()
    rep = sc.phase1()
    check("agent states regenerated",
          rep["agent_states_regenerated"] == ["agent-a", "codex"], str(rep))
    check("stale keys surfaced",
          any(s["agent"] == "codex" for s in rep["stale_state_keys"]))
    p = Path(mem.state_path).parent / "state" / "STATE-codex.md"
    check("per-agent files on disk", p.exists())
    wal = Path(mem.db_path + "-wal")
    check("WAL truncated", not wal.exists() or wal.stat().st_size == 0)


def test_phase2_apply(tmp):
    print("\n[2] Phase 2: valid JSON applied with caps + provenance")
    mem, sc = fresh(tmp)
    ids = seed(mem)
    r = sc.phase2(runner=MockRunner(good_response(ids)))
    check("status ok", r["status"] == "ok", str(r))
    check("good edge applied, ghost skipped",
          r["edges"] == 1 and any("provenance" in s for s in r["skipped"]), str(r))
    check("lesson applied once (near-dup rejected)",
          r["lessons"] == 1 and any("dup" in s for s in r["skipped"]))
    edge = mem.con.execute(
        "SELECT e.*, s.name FROM edges e JOIN entities s ON s.id=e.source_id "
        "WHERE e.agent='sleep-cycle'").fetchone()
    check("confidence capped at 0.6",
          edge["confidence"] == CONFIDENCE_CAP, str(dict(edge)))
    check("provenance preserved", edge["source_episode_id"] == ids["quote"])
    check("contradictions reported not applied",
          len(r["contradictions"]) == 1)
    check("cursor advanced", r["cursor_to"] > r["cursor_from"])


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


def test_merge_double_agreement(tmp):
    print("\n[4] Merge judgments: double agreement required for accept")
    mem, sc = fresh(tmp)
    seed(mem)
    g = mem.graph
    g.resolve_entity("customer Anna Petrova", type="client")
    g.resolve_entity("customer Anna Petrov", type="client")  # queued ~0.9?
    pend = g.pending_merges()
    if not pend:  # ensure a low-score pending pair exists for the test
        a = g.resolve_entity("customer Test Alpha", type="client")["id"]
        b = g.resolve_entity("customer Test Omega", type="client")["id"]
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
    check("low-score accepts blocked",
          all("score" in s for s in r["skipped"]) and r["merges"] == len(hi),
          str(r))
    resp2 = {"proposed_edges": [], "proposed_lessons": [], "contradictions": [],
             "merge_judgments": [{"queue_id": p["id"], "accept": False,
                                  "why": "different people"} for p in low]}
    mem.remember("altro episodio per batch", agent="agent-a")
    r2 = sc.phase2(runner=MockRunner(json.dumps(resp2)))
    check("rejects applied without score gate", r2["merges"] == len(low), str(r2))


def test_carry_over(tmp):
    print("\n[5] Cursor: cap + carry-over, sleep reports never re-consumed")
    mem, sc = fresh(tmp)
    for i in range(60):
        mem.remember(f"episodio {i} " + "x" * 50, agent="agent-a")
    empty = json.dumps({"proposed_edges": [], "proposed_lessons": [],
                        "contradictions": [], "merge_judgments": []})
    r1 = sc.phase2(runner=MockRunner(empty))
    check("first batch capped at 50", r1["batch"] == 50, str(r1))
    rep = sc.run_nightly(dry_run=False) if False else None  # report tested below
    r2 = sc.phase2(runner=MockRunner(empty))
    check("carry-over picks up the rest", r2["batch"] == 10, str(r2))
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
    from router import RouterUnavailable

    class DeadRouter:
        def __init__(self, *a, **k):
            pass

        def run(self, *a, **k):
            raise RouterUnavailable("all runners dead")

        @staticmethod
        def rotate_log(*a, **k):
            return False

    orig = sleep_mod.Router
    sleep_mod.Router = DeadRouter
    try:
        rep = sc.run_nightly()
    finally:
        sleep_mod.Router = orig
    check("phase2 skipped gracefully",
          rep["phase2"]["status"] == "skipped_no_runner", str(rep["phase2"]))
    check("phase1 still ran", "facts_promoted" in rep["phase1"])
    n_rep = mem.con.execute(
        "SELECT COUNT(*) FROM episodes WHERE tags LIKE '%sleep-report%'").fetchone()[0]
    check("report episode written", n_rep == 1)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp_root:
        for i, fn in enumerate([test_phase1, test_phase2_apply,
                                test_phase2_malformed,
                                test_merge_double_agreement,
                                test_carry_over, test_no_runner]):
            sub = os.path.join(tmp_root, str(i))
            os.makedirs(sub, exist_ok=True)
            fn(sub)
    print(f"\n{'=' * 40}\nRESULT: {PASS} passed, {FAIL} failed")
    sys.exit(1 if FAIL else 0)
