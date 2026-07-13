"""
Tests for the VivaMem 2.0 Context Compiler (component 1).

Run:  .venv/bin/python test_compiler.py
Uses a throwaway DB in a temp dir; NEVER touches ~/.vivamem/memory.db.
"""

from __future__ import annotations

import json
import multiprocessing as mp
import os
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

from compiler import ContextCompiler, count_tokens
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


# ------------------------------------------------------------- fixtures

ORDERS = [
    ("Customer Nord Vela (Berlin) ordered gadget model-A, quantity 12, "
     "quoted 8900 EUR, shipping included, quote valid 7 days.", "decision", 0.9),
    ("Customer Delta (UK wholesale) escalation: no reply from tier-1, "
     "routed to tier-2.", "error", 0.9),
    ("Inbox request from customer Gamma: item series-X, asks for "
     "unit price and stock photo.", "message", 0.6),
    ("Shop order: batch widget model-B x3 for customer Milan, "
     "delivery via hub courier.", "result", 0.8),
]
INBOX = [
    ("Listing inbox product-42 256GB: published at 850 EUR, "
     "3 contacts on day one, an offer of 780 rejected.", "event", 0.6),
    ("Inbox note: buyers pushing an unusual off-platform payment "
     "are higher fraud risk.", "note", 0.7),
    ("Listing gadget-9 on marketplace: 12 messages, 2 visit "
     "requests, question pattern mirrored from qa_history.", "event", 0.7),
]
FLIGHTS = [
    ("Trip TR100 route-1 rebooked: new time 14:35, extra baggage "
     "23kg approved.", "event", 0.8),
    ("Loyalty program FF-0000: points valid only on alliance, "
     "no low cost.", "note", 0.5),
]


def seed(mem: VivaMem):
    for content, kind, imp in ORDERS + INBOX + FLIGHTS:
        mem.remember(content, agent="agent-a", kind=kind, importance=imp)
    mem.assert_fact("customer nord vela", "order status", "gadget model-A in production",
                    confidence=0.9, agent="agent-a", source_episode_id=1, pinned=True)
    mem.assert_fact("product-42 listing", "price", "850 EUR", agent="agent-a")
    mem.assert_fact("trip TR100", "time", "14:35", agent="travel-demo")
    mem.add_lesson("Price quotes valid 7 days, then re-quote", scope="global")
    mem.add_lesson("Buyers pushing an unusual off-platform payment are higher fraud risk", scope="agent-a")
    mem.add_lesson("Lezione di altro agente, non deve apparire", scope="codex")


def fresh(tmp: str) -> tuple[VivaMem, ContextCompiler]:
    db = os.path.join(tmp, "test.db")
    mem = VivaMem(db_path=db, state_path=os.path.join(tmp, "STATE.md"))
    return mem, ContextCompiler(mem, config_path=os.path.join(tmp, "nope.toml"))


# ----------------------------------------------------------------- tests

def test_determinism(tmp):
    print("\n[1] Determinism: same state + inputs => byte-identical output")
    mem, comp = fresh(tmp)
    seed(mem)
    kw = dict(task="Gestire la coda inbox pendente",
              query="gadget model customer berlin",
              turns=[{"role": "user", "content": "quante unita nel lotto?"},
                     {"role": "assistant", "content": "12 unita, quotata 8900 EUR"}])
    a = comp.compile("agent-a", **kw)
    b = comp.compile("agent-a", **kw)
    check("stable identical", a.stable == b.stable)
    check("volatile identical", a.volatile == b.volatile)
    check("hash identical", a.stable_hash == b.stable_hash)


def test_purity(tmp):
    print("\n[2] Purity: compile never writes to the DB")
    mem, comp = fresh(tmp)
    seed(mem)
    snap = lambda: mem.con.execute(
        "SELECT (SELECT COALESCE(SUM(access_count),0) FROM episodes), "
        "(SELECT COALESCE(SUM(hits),0) FROM lessons), "
        "(SELECT COUNT(*) FROM episodes), (SELECT COUNT(*) FROM facts)").fetchone()
    before = tuple(snap())
    comp.compile("agent-a", task="t", query="product inbox prezzo",
                 turns=[{"role": "user", "content": "x"}])
    check("no side effects", tuple(snap()) == before, f"{before} -> {tuple(snap())}")


def test_budget(tmp):
    print("\n[3] Budget enforcement: hard cap, item-boundary truncation, pointers")
    mem, comp = fresh(tmp)
    seed(mem)
    for i in range(200):
        mem.remember(f"Customer numero {i}: richiesta widget serie "
                     f"{10 + i % 20}.{i % 10}, quotazione in corso, "
                     "dettagli trattativa " + ("bla " * 120), agent="agent-a",
                     kind="message", importance=0.4)
    for budget in (2000, 4000, 15000):
        ctx = comp.compile("agent-a", task="Smaltire la coda richieste",
                           query="customer widget serie quotazione", budget=budget)
        check(f"total {ctx.total_tokens} <= budget {budget}", ctx.total_tokens <= budget)
    ctx = comp.compile("agent-a", task="Smaltire la coda richieste",
                       query="customer widget serie quotazione", budget=4000)
    s5 = next(s for s in ctx.sections if s.label == "s5 recall")
    check("recall dropped items", s5.dropped > 0, f"dropped={s5.dropped}")
    check("restorable pointer line", "memory_recall(" in s5.text)
    body = [ln for ln in s5.text.splitlines()[1:] if not ln.startswith("(+")]
    check("item boundary (every line is a full item)",
          all(ln.startswith("- [ep:") for ln in body))


def test_cache_stability(tmp):
    print("\n[4] Cache stability: stable block changes only when facts/lessons do")
    mem, comp = fresh(tmp)
    seed(mem)
    h0 = comp.compile("agent-a", task="a", query="gadget").stable_hash
    mem.remember("episodio nuovo qualsiasi", agent="agent-a", kind="note")
    h1 = comp.compile("agent-a", task="b", query="product").stable_hash
    check("new episode does NOT touch stable", h0 == h1)
    mem.assert_fact("trip TR100", "time", "16:20", agent="travel-demo")
    h2 = comp.compile("agent-a", task="b", query="product").stable_hash
    check("new fact DOES change stable", h1 != h2)
    state1 = mem.generate_state()
    state2 = mem.generate_state()
    check("STATE.md deterministic", state1 == state2)
    check("STATE.md has no generation timestamp",
          "auto-generato)" in state1 and ":" not in state1.splitlines()[0].split("(")[-1])


def test_overflow_redistribution(tmp):
    print("\n[5] Overflow: unused quota flows down to recall (+ TOML config load)")
    mem, _ = fresh(tmp)  # no lessons/facts seeded
    cfg = os.path.join(tmp, "compiler.toml")
    Path(cfg).write_text('recall_k = 150\nrecall_item_chars = 700\n')
    comp = ContextCompiler(mem, config_path=cfg)
    for i in range(120):
        mem.remember(f"Trip ricerca {i}: route-1 andata {i % 28 + 1} luglio, "
                     "tariffa flex standard " + ("dettagli " * 80),
                     agent="travel-demo", kind="event")
    ctx = comp.compile("travel-demo", query="trip route luglio", budget=15000)
    s5 = next(s for s in ctx.sections if s.label == "s5 recall")
    base_quota = 5000
    check(f"recall cap {s5.budget} > base quota {base_quota}", s5.budget > base_quota)
    check(f"recall used {s5.used} > base quota", s5.used > base_quota)


def _writer(db: str, agent: str, n: int):
    m = VivaMem(db_path=db, state_path=db + ".state.md")
    for i in range(n):
        m.remember(f"{agent} scrittura concorrente {i}", agent=agent, kind="note")


def test_concurrency(tmp):
    print("\n[6] Concurrency: 2 writers + compiler in parallel (WAL)")
    mem, comp = fresh(tmp)
    seed(mem)
    db = mem.db_path
    procs = [mp.Process(target=_writer, args=(db, f"writer{i}", 100)) for i in (1, 2)]
    [p.start() for p in procs]
    errors = 0
    for _ in range(30):
        try:
            comp.compile("agent-a", task="t", query="scrittura concorrente")
        except Exception as e:
            errors += 1
            print("   compile error:", e)
        time.sleep(0.01)
    [p.join() for p in procs]
    n = mem.con.execute("SELECT COUNT(*) FROM episodes WHERE agent LIKE 'writer%'").fetchone()[0]
    check("no compile errors during writes", errors == 0, f"errors={errors}")
    check("all 200 concurrent writes landed", n == 200, f"n={n}")


def test_scoping(tmp):
    print("\n[7] Lesson scoping: global + own agent only")
    mem, comp = fresh(tmp)
    seed(mem)
    ctx = comp.compile("agent-a")
    check("global lesson in", "valid 7 days" in ctx.stable)
    check("own lesson in", "off-platform payment" in ctx.stable)
    check("other agent's lesson out", "non deve apparire" not in ctx.stable)


def measure(tmp):
    print("\n[8] MEASURE")
    mem, comp = fresh(tmp)
    seed(mem)
    for i in range(500):
        mem.remember(f"Episodio storico {i}: " + ("conversazione lunga " * 60),
                     agent="agent-a", kind="message")
    naive = sum(count_tokens(r["content"]) for r in
                mem.con.execute("SELECT content FROM episodes"))
    t0 = time.perf_counter()
    runs = 20
    for _ in range(runs):
        ctx = comp.compile("agent-a", task="Task di esempio",
                           query="gadget model customer", budget=15000)
    dt = (time.perf_counter() - t0) / runs * 1000
    db_kb = Path(mem.db_path).stat().st_size / 1024
    print(f"   naive full-history tokens : {naive}")
    print(f"   compiled context tokens   : {ctx.total_tokens} "
          f"({ctx.total_tokens / naive * 100:.1f}% of naive)")
    print(f"   stable block tokens       : {count_tokens(ctx.stable)}")
    print(f"   compile latency (mean)    : {dt:.1f} ms over {runs} runs")
    print(f"   db size                   : {db_kb:.0f} KB for "
          f"{mem.stats()['episodes']} episodes")
    check("latency < 100ms", dt < 100, f"{dt:.1f}ms")
    check("compiled <= 15000", ctx.total_tokens <= 15000)


if __name__ == "__main__":
    mp.set_start_method("spawn", force=True)
    with tempfile.TemporaryDirectory() as tmp_root:
        for i, fn in enumerate([test_determinism, test_purity, test_budget,
                                test_cache_stability, test_overflow_redistribution,
                                test_concurrency, test_scoping, measure]):
            sub = os.path.join(tmp_root, str(i))
            os.makedirs(sub, exist_ok=True)
            fn(sub)
    print(f"\n{'=' * 40}\nRESULT: {PASS} passed, {FAIL} failed")
    sys.exit(1 if FAIL else 0)
