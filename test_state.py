"""
Tests for VivaMem 2.0 component 3: per-agent working state.

Run:  .venv/bin/python test_state.py
Throwaway DBs in temp dirs; NEVER touches ~/.vivamem/memory.db.
"""

from __future__ import annotations

import multiprocessing as mp
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

from compiler import ContextCompiler
from core import VivaMem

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


def fresh(tmp: str) -> VivaMem:
    return VivaMem(db_path=os.path.join(tmp, "test.db"),
                   state_path=os.path.join(tmp, "STATE.md"))


def test_crud(tmp):
    print("\n[1] update_state: set / update / delete")
    mem = fresh(tmp)
    r = mem.update_state("claude-code", "current_task", "VivaMem 2.0 component 3")
    check("set", r["status"] == "set")
    mem.update_state("claude-code", "current_task", "component 4")
    ws = mem.get_agent_state("claude-code")
    check("update in place (no history)",
          len(ws) == 1 and ws[0]["value"] == "component 4", str(ws))
    r = mem.update_state("claude-code", "current_task", "  ")
    check("empty value deletes", r["status"] == "deleted"
          and mem.get_agent_state("claude-code") == [])


def test_isolation(tmp):
    print("\n[2] Per-agent isolation: state and scoped lessons")
    mem = fresh(tmp)
    mem.update_state("claude-code", "current_task", "rispondere DM Acme")
    mem.update_state("claude-code", "open_loops", "quote Nord Vela scade 18:00")
    mem.update_state("codex", "current_task", "refactoring listings agent")
    mem.add_lesson("lezione globale", scope="global")
    mem.add_lesson("lezione solo claude", scope="claude-code")
    mem.add_lesson("lezione solo codex", scope="codex")
    s = mem.generate_state(agent="claude-code")
    check("own working state in", "rispondere DM Acme" in s)
    check("other agent's state out", "refactoring listings" not in s)
    check("global + own lessons in", "lezione globale" in s and "lezione solo claude" in s)
    check("other agent's lesson out", "lezione solo codex" not in s)
    p = Path(mem.state_path).parent / "state" / "STATE-claude-code.md"
    check("per-agent file written", p.exists() and "open_loops" in p.read_text())
    g = mem.generate_state()
    check("global STATE.md has no working state", "Working state" not in g)


def test_stale_marker(tmp):
    print("\n[3] Staleness: 7-day marker, never deleted")
    mem = fresh(tmp)
    mem.update_state("claude-code", "open_loops", "vecchio loop")
    mem.con.execute("UPDATE agent_state SET updated_at=? WHERE key='open_loops'",
                    (time.time() - 10 * 86400,))
    mem.con.commit()
    s = mem.generate_state(agent="claude-code")
    check("stale marker rendered", "(stale, 10d)" in s, s)
    check("key still present (no auto-delete)",
          len(mem.get_agent_state("claude-code")) == 1)


def test_compiler_s3b(tmp):
    print("\n[4] Compiler: s3b in stable artifact, budget, cache behavior")
    mem = fresh(tmp)
    comp = ContextCompiler(mem, config_path=os.path.join(tmp, "nope.toml"))
    mem.update_state("claude-code", "current_task", "test compiler s3b")
    ctx = comp.compile("claude-code")
    check("s3b rendered in stable", "current_task: test compiler s3b" in ctx.stable)
    s3b = next(s for s in ctx.sections if s.label == "s3b state")
    check("s3b within budget", 0 < s3b.used <= s3b.budget)
    h0 = ctx.stable_hash
    mem.remember("episodio qualsiasi", agent="claude-code")
    check("episode does not touch stable",
          comp.compile("claude-code").stable_hash == h0)
    mem.update_state("claude-code", "next_step", "component 4")
    check("state update changes stable",
          comp.compile("claude-code").stable_hash != h0)
    mem.update_state("codex", "current_task", "altro lavoro")
    ctx2 = comp.compile("claude-code")
    check("other agent's state invisible", "altro lavoro" not in ctx2.stable)
    check("budget split: facts+state defaults 1700+800",
          comp.cfg["budgets"]["facts"] == 1700 and comp.cfg["budgets"]["state"] == 800)


def _updater(db: str, agent: str, n: int):
    m = VivaMem(db_path=db, state_path=db + ".state.md")
    for i in range(n):
        m.update_state(agent, "current_task", f"task {i}")
        m.update_state(agent, f"k{i % 5}", f"v{i}")


def test_concurrent_updates(tmp):
    print("\n[5] Concurrency: two agents updating state in parallel")
    mem = fresh(tmp)
    db = mem.db_path
    procs = [mp.Process(target=_updater, args=(db, a, 50))
             for a in ("agent1", "agent2")]
    [p.start() for p in procs]
    [p.join() for p in procs]
    check("no crashed process", all(p.exitcode == 0 for p in procs))
    a1 = mem.get_agent_state("agent1")
    a2 = mem.get_agent_state("agent2")
    check("both agents have full state (no clobber)",
          len(a1) == 6 and len(a2) == 6, f"{len(a1)},{len(a2)}")
    check("last write wins per key",
          next(w["value"] for w in a1 if w["key"] == "current_task") == "task 49")


def test_hook_injection(tmp):
    print("\n[6] Hook: VIVAMEM_AGENT set vs unset")
    mem = fresh(tmp)
    mem.update_state("claude-code", "current_task", "hook smoke test")
    env = {**os.environ, "VIVAMEM_DB": mem.db_path,
           "VIVAMEM_STATE": mem.state_path,
           "VIVAMEM_HOME": str(Path(__file__).parent),   # il core di QUESTO checkout
           "VIVAMEM_HOOKS_LOG": os.path.join(tmp, "hooks.log")}
    hook = str(Path(__file__).parent / "hooks" / "session_start.py")
    # l'interprete che esegue la suite: un worktree puo' non avere .venv
    venv = Path(__file__).parent / ".venv" / "bin" / "python"
    py = str(venv) if venv.exists() else sys.executable
    out_agent = subprocess.run(
        [py, hook], env={**env, "VIVAMEM_AGENT": "claude-code"},
        capture_output=True, text=True, timeout=15).stdout
    check("per-agent inject has working state", "hook smoke test" in out_agent)
    out_global = subprocess.run(
        [py, hook], env=env, capture_output=True, text=True, timeout=15).stdout
    check("global inject unchanged (no working state)",
          "hook smoke test" not in out_global and "vivamem-state" in out_global)


if __name__ == "__main__":
    mp.set_start_method("spawn", force=True)
    with tempfile.TemporaryDirectory() as tmp_root:
        for i, fn in enumerate([test_crud, test_isolation, test_stale_marker,
                                test_compiler_s3b, test_concurrent_updates,
                                test_hook_injection]):
            sub = os.path.join(tmp_root, str(i))
            os.makedirs(sub, exist_ok=True)
            fn(sub)
    print(f"\n{'=' * 40}\nRESULT: {PASS} passed, {FAIL} failed")
    sys.exit(1 if FAIL else 0)
