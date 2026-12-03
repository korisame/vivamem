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
    ("Cliente Nord Vela (Berlino) ha ordinato gadget model-A, quantita 12, "
     "quotato 8900 EUR, spedizione DHL inclusa, quote valida 12h.", "decision", 0.9),
    ("Cliente Delta (UK wholesale) escalation: responsabile non l'ha "
     "contattata, girato a direzione.", "error", 0.9),
    ("Richiesta IG da cliente Gamma: articolo serie-X, chiede "
     "prezzo al grammo e foto stock.", "message", 0.6),
    ("Ordine showroom Acme: lotto model-B x3 per cliente Estero, "
     "consegna hub Est via Alex.", "result", 0.8),
]
MARKETPLACE = [
    ("Listing marketplace prodotto-42 256GB: pubblicato a 850 EUR, "
     "3 contatti il primo giorno, un'offerta a 780 rifiutata.", "event", 0.6),
    ("Lezione marketplace: acquirenti che chiedono pagamento anomalo "
     "sono quasi sempre scam.", "note", 0.7),
    ("Listing gadget-9 su marketplace: 12 messaggi, 2 richieste di "
     "visita, pattern domande replicato dal qa_history.", "event", 0.7),
]
TRIPS = [
    ("Volo TR100 BLQ-BER riprotetto: nuovo orario 14:35, bagaglio extra "
     "23kg per campionario autorizzato al banco.", "event", 0.8),
    ("Programma fedelta FF-0000: cumulo valido solo su alleanza, "
     "no low cost.", "note", 0.5),
]


def seed(mem: VivaMem):
    for content, kind, imp in ORDERS + MARKETPLACE + TRIPS:
        mem.remember(content, agent="claude-code", kind=kind, importance=imp)
    mem.assert_fact("cliente Nord Vela", "stato ordine", "gadget model-A in produzione",
                    confidence=0.9, agent="claude-code", source_episode_id=1, pinned=True)
    mem.assert_fact("prodotto-42 listing", "prezzo", "850 EUR", agent="claude-code")
    mem.assert_fact("volo TR100", "orario", "14:35", agent="travel-demo")
    mem.add_lesson("Quote prezzo valide max 12h, poi ri-quotare", scope="global")
    mem.add_lesson("Su marketplace pagamento anomalo = scam quasi certo", scope="claude-code")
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
    kw = dict(task="Rispondere ai DM Acme pendenti",
              query="gadget model-A cliente Berlino",
              turns=[{"role": "user", "content": "quante unita nel lotto?"},
                     {"role": "assistant", "content": "12 unita, quotato 8900 EUR"}])
    a = comp.compile("claude-code", **kw)
    b = comp.compile("claude-code", **kw)
    check("stable identical", a.stable == b.stable)
    check("volatile identical", a.volatile == b.volatile)
    check("hash identical", a.stable_hash == b.stable_hash)


def test_purity(tmp):
    print("\n[2] Purity: compile never writes to the DB (250 calls, file sha)")
    mem, comp = fresh(tmp)
    seed(mem)
    snap = lambda: mem.con.execute(
        "SELECT (SELECT COALESCE(SUM(access_count),0) FROM episodes), "
        "(SELECT COALESCE(SUM(hits),0) FROM lessons), "
        "(SELECT COALESCE(SUM(shown_count),0) FROM lessons), "
        "(SELECT COUNT(*) FROM episodes), (SELECT COUNT(*) FROM edges), "
        "(SELECT COUNT(*) FROM recall_log)").fetchone()
    import hashlib
    mem.con.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    sha0 = hashlib.sha256(Path(mem.db_path).read_bytes()).hexdigest()
    before = tuple(snap())
    # CMP-06: prima il flush degli accessi scattava alla 200esima chiamata
    # anche con log=False; 250 compile lo avrebbero fatto scattare.
    for _ in range(250):
        comp.compile("claude-code", task="t", query="prodotto marketplace prezzo",
                     turns=[{"role": "user", "content": "x"}])
    check("no side effects on counters", tuple(snap()) == before,
          f"{before} -> {tuple(snap())}")
    check("no pending access queued", len(mem._pending_access) == 0,
          str(len(mem._pending_access)))
    mem.con.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    sha1 = hashlib.sha256(Path(mem.db_path).read_bytes()).hexdigest()
    check("DB file byte-identical after 250 compiles", sha0 == sha1)


def test_budget(tmp):
    print("\n[3] Budget enforcement: hard cap, item-boundary truncation, pointers")
    mem, comp = fresh(tmp)
    seed(mem)
    for i in range(200):
        mem.remember(f"Cliente ordine numero {i}: richiesta articolo model-A "
                     f"peso {10 + i % 20}.{i % 10}g, quotazione in corso, "
                     "dettagli trattativa " + ("bla " * 120), agent="claude-code",
                     kind="message", importance=0.4)
    for budget in (500, 2000, 4000, 15000):
        ctx = comp.compile("claude-code", task="Smaltire la coda richieste",
                           query="cliente articolo quotazione", budget=budget)
        # CMP-02/03: misurato sull'artefatto reso con un conteggio INDIPENDENTE
        independent = count_tokens(ctx.stable + "\n\n" + ctx.volatile)
        check(f"rendered {independent} <= budget {budget} ({ctx.token_counter})",
              independent <= budget and ctx.total_tokens == independent,
              f"total_tokens={ctx.total_tokens}")
    ctx = comp.compile("claude-code", task="Smaltire la coda richieste",
                       query="cliente articolo quotazione", budget=4000)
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
    h0 = comp.compile("claude-code", task="a", query="gadget").stable_hash
    mem.remember("episodio nuovo qualsiasi", agent="claude-code", kind="note")
    h1 = comp.compile("claude-code", task="b", query="prodotto").stable_hash
    check("new episode does NOT touch stable", h0 == h1)
    mem.assert_fact("volo TR100", "orario", "16:20", agent="travel-demo")
    h2 = comp.compile("claude-code", task="b", query="prodotto").stable_hash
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
    Path(cfg).write_text('recall_k = 150\nrecall_item_chars = 1500\n')
    comp = ContextCompiler(mem, config_path=cfg)
    for i in range(120):
        mem.remember(f"Volo ricerca {i}: BLQ-BER andata {i % 28 + 1} luglio, "
                     "tariffa flex campionario " + ("dettagli " * 200),
                     agent="travel-demo", kind="event")
    ctx = comp.compile("travel-demo", query="volo BLQ BER luglio", budget=15000)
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
    procs = [mp.Process(target=_writer, args=(db, f"agent{i}", 100)) for i in (1, 2)]
    [p.start() for p in procs]
    errors = 0
    for _ in range(30):
        try:
            comp.compile("claude-code", task="t", query="scrittura concorrente")
        except Exception as e:
            errors += 1
            print("   compile error:", e)
        time.sleep(0.01)
    [p.join() for p in procs]
    n = mem.con.execute("SELECT COUNT(*) FROM episodes WHERE agent LIKE 'agent%'").fetchone()[0]
    check("no compile errors during writes", errors == 0, f"errors={errors}")
    check("all 200 concurrent writes landed", n == 200, f"n={n}")


def test_scoping(tmp):
    print("\n[7] Lesson scoping: global + own agent only")
    mem, comp = fresh(tmp)
    seed(mem)
    ctx = comp.compile("claude-code")
    check("global lesson in", "valide max 12h" in ctx.stable)
    check("own lesson in", "pagamento anomalo" in ctx.stable)
    check("other agent's lesson out", "non deve apparire" not in ctx.stable)


def test_dynamic_task_lessons(tmp):
    print("\n[7b] Dynamic task lessons (s4c): domain lessons on demand, pure & volatile")
    mem, comp = fresh(tmp)
    seed(mem)
    for i in range(60):
        lid = mem.add_lesson(f"Regola generica archivio numero {i}", scope="global")
        with mem.write():
            mem.con.execute("UPDATE lessons SET shown_count=5 WHERE id=?", (lid,))
    dom_id = mem.add_lesson(
        "Controllare i sensori movimento bagno prima di modificare automazione luci.",
        scope="domotica",
    )
    other_id = mem.add_lesson(
        "Regola privata codex su sensori movimento bagno.",
        scope="codex",
    )
    ctx0 = comp.compile("claude-code", task="Riepilogo biglietti viaggio",
                        query="gadget model-A cliente")
    check("unrelated task hides invisible domain lesson",
          "sensori movimento" not in ctx0.stable and "sensori movimento" not in ctx0.volatile)
    ctx1 = comp.compile("claude-code", task="Aggiornare automazione luci bagno",
                        query="sensori movimento domotica")
    check("s4c surfaces domain lesson in volatile",
          "sensori movimento" in ctx1.volatile and "s4c task lessons" in ctx1.volatile,
          ctx1.volatile[:400])
    check("s4c does NOT mutate stable or stable_hash",
          "sensori movimento" not in ctx1.stable and ctx1.stable_hash == ctx0.stable_hash)
    check("other agent lesson excluded in s4c",
          f"[L{other_id}|" not in ctx1.volatile)
    shown = mem.con.execute(
        "SELECT shown_count FROM lessons WHERE id=?", (dom_id,)).fetchone()[0]
    check("s4c lookup is read-only (shown_count=0)", shown == 0, str(shown))


def measure(tmp):
    print("\n[8] MEASURE")
    mem, comp = fresh(tmp)
    seed(mem)
    for i in range(500):
        mem.remember(f"Episodio storico {i}: " + ("conversazione lunga " * 60),
                     agent="claude-code", kind="message")
    naive = sum(count_tokens(r["content"]) for r in
                mem.con.execute("SELECT content FROM episodes"))
    t0 = time.perf_counter()
    runs = 20
    for _ in range(runs):
        ctx = comp.compile("claude-code", task="Task di esempio",
                           query="gadget model-A cliente", budget=15000)
    dt = (time.perf_counter() - t0) / runs * 1000
    db_kb = Path(mem.db_path).stat().st_size / 1024
    from compiler import counter_name
    print(f"   token counter             : {counter_name()}")
    print(f"   naive full-history tokens : {naive}")
    print(f"   compiled context tokens   : {ctx.total_tokens} "
          f"({ctx.total_tokens / naive * 100:.1f}% of naive)")
    print(f"   stable block tokens       : {count_tokens(ctx.stable)}")
    print(f"   compile latency (mean)    : {dt:.1f} ms over {runs} runs")
    print(f"   db size                   : {db_kb:.0f} KB for "
          f"{mem.stats()['episodes_curated']} episodes")
    # CMP-10: la latenza assoluta non si asserisce in CI (macchine condivise)
    if os.environ.get("VIVAMEM_CI") == "1":
        print("   (VIVAMEM_CI=1: asserzione di latenza saltata)")
    else:
        check("latency < 100ms", dt < 100, f"{dt:.1f}ms")
    check("compiled <= 15000", ctx.total_tokens <= 15000)


if __name__ == "__main__":
    mp.set_start_method("spawn", force=True)
    with tempfile.TemporaryDirectory() as tmp_root:
        for i, fn in enumerate([test_determinism, test_purity, test_budget,
                                test_cache_stability, test_overflow_redistribution,
                                test_concurrency, test_scoping,
                                test_dynamic_task_lessons, measure]):
            sub = os.path.join(tmp_root, str(i))
            os.makedirs(sub, exist_ok=True)
            fn(sub)
    print(f"\n{'=' * 40}\nRESULT: {PASS} passed, {FAIL} failed")
    sys.exit(1 if FAIL else 0)
