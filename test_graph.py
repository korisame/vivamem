"""
Tests for the VivaMem 2.0 Temporal Knowledge Graph (component 2).

Run:  .venv/bin/python test_graph.py
Throwaway DBs in temp dirs; NEVER touches ~/.vivamem/memory.db.
"""

from __future__ import annotations

import multiprocessing as mp
import os
import sqlite3
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

import core as _core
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


# ----------------------------------------------------------------- tests

def test_resolution_tiers(tmp):
    print("\n[1] Entity resolution: 5 deterministic tiers")
    mem = fresh(tmp)
    g = mem.graph
    a = g.resolve_entity("customer Nord Vela", keys={"phone": "+1 555 867 5309"},
                         agent="claude-code")
    check("created", a["status"] == "created")
    b = g.resolve_entity("Norvel Delacroft", keys={"phone": "+15558675309"})
    check("tier1 strong key (phone, format-insensitive)",
          b["id"] == a["id"] and b["status"] == "matched_key", str(b))
    c = g.resolve_entity("norvel delacroft")  # learned as alias by tier1 hit
    check("tier2 learned alias", c["id"] == a["id"] and c["status"] == "matched_alias")
    d = g.resolve_entity("CUSTOMER  NORD   VELA!!")
    check("tier3 normalized name", d["id"] == a["id"], str(d))
    e = g.resolve_entity("customer Nord Velas")  # typo, ratio > 0.92
    check("tier4 fuzzy auto-merge", e["id"] == a["id"] and e["status"] == "merged_fuzzy",
          str(e))
    f = g.resolve_entity("customer Nord Velasquez")  # gray zone
    check("tier5 gray zone creates separate entity", f["id"] != a["id"], str(f))
    q = g.pending_merges()
    check("gray zone queued for judgment",
          any({p["a"], p["b"]} == {a["id"], f["id"]} for p in q), str(q))
    r = g.judge_merge(q[0]["id"], accept=True)
    check("judge_merge merges + learns alias", r["status"] == "merged" and
          g.resolve_entity("customer Nord Velasquez")["id"] == a["id"])


def test_bitemporal(tmp):
    print("\n[2] Bi-temporal: supersede + point-in-time audit")
    mem = fresh(tmp)
    g = mem.graph
    t_jun1 = time.time() - 10 * 86400
    g.assert_edge("gadget model-A", "PRICED_AT", value="8900 EUR",
                  valid_at=t_jun1, agent="claude-code", source_episode_id=1)
    r = g.assert_edge("gadget model-A", "PRICED_AT", value="9200 EUR",
                      agent="claude-code")
    check("supersede returns old value", r["superseded"] == "8900 EUR", str(r))
    ent = g.get_entity("gadget model-A")
    active = [e for e in ent["edges"] if e["relation"] == "PRICED_AT"]
    check("one active price", len(active) == 1 and active[0]["value"] == "9200 EUR")
    past = g.get_entity("gadget model-A", at_time=time.time() - 5 * 86400)
    old = [e for e in past["edges"] if e["relation"] == "PRICED_AT"]
    check("point-in-time sees the old price",
          len(old) == 1 and old[0]["value"] == "8900 EUR", str(old))
    g.assert_edge("gadget model-A", "ORDERED", target="customer Nord Vela")
    g.assert_edge("gadget model-A", "ORDERED", target="customer Berlin Aziz")
    ent = g.get_entity("gadget model-A")
    check("multi relation accumulates",
          len([e for e in ent["edges"] if e["relation"] == "ORDERED"]) == 2)
    same = g.assert_edge("gadget model-A", "PRICED_AT", value="9200 EUR")
    check("same value confirms, no new edge", same["status"] == "confirmed")


def test_neighborhood(tmp):
    print("\n[3] Traversal: depth-capped BFS with cycles")
    mem = fresh(tmp)
    g = mem.graph
    g.assert_edge("customer Nord Vela", "ORDERED", target="order NR-1042")
    g.assert_edge("order NR-1042", "CONTAINS", target="gadget model-A")
    g.assert_edge("order NR-1042", "SHIPPED_VIA", target="flight FL100")
    g.assert_edge("flight FL100", "ROUTED_TO", target="Berlin hub")
    g.assert_edge("Berlin hub", "RELATED_TO", target="customer Nord Vela")  # cycle
    n1 = g.neighborhood("Nord Vela", hops=1)
    names1 = {e["name"] for e in n1["entities"]}
    check("1 hop: order + hub (cycle edge)",
          "order NR-1042" in names1 and "gadget model-A" not in names1, str(names1))
    n3 = g.neighborhood("Nord Vela", hops=3)
    names3 = {e["name"] for e in n3["entities"]}
    check("3 hops reach flight and gadget",
          {"flight FL100", "gadget model-A"} <= names3, str(names3))
    check("cycle does not loop/dup",
          len(n3["entities"]) == len({e["id"] for e in n3["entities"]}))
    check("edges carry fact + provenance fields",
          all("fact" in e and "source_episode_id" in e for e in n3["edges"]))


def test_migration(tmp):
    print("\n[4] Migration: legacy facts -> graph, shims keep the old API")
    db = os.path.join(tmp, "test.db")
    con = sqlite3.connect(db)
    con.executescript(_core.SCHEMA)
    t0 = time.time() - 30 * 86400
    con.execute("INSERT INTO facts (subject,predicate,object,confidence,"
                "valid_from,valid_to,source_episode_id,agent,pinned) "
                "VALUES ('customer nord vela','stato ordine','in produzione',"
                "0.9,?,NULL,1,'claude-code',1)", (t0,))
    con.execute("INSERT INTO facts (subject,predicate,object,confidence,"
                "valid_from,valid_to,source_episode_id,agent,pinned) "
                "VALUES ('product-42 listing','prezzo','890 EUR',0.8,?,?,"
                "2,'claude-code',0)", (t0 - 86400, t0))  # closed fact
    con.commit()
    con.close()
    mem = VivaMem(db_path=db, state_path=os.path.join(tmp, "STATE.md"))
    facts = mem.get_facts("nord vela")
    check("active fact via shim", len(facts) == 1 and
          facts[0]["object"] == "in produzione" and facts[0]["pinned"] == 1, str(facts))
    hist = mem.get_facts("product-42", include_history=True)
    check("closed fact preserved with validity", len(hist) == 1 and
          hist[0]["valid_to"] is not None, str(hist))
    check("entity typed from subject",
          mem.graph.get_entity("customer nord vela")["type"] == "client")
    mem2 = VivaMem(db_path=db, state_path=os.path.join(tmp, "STATE.md"))
    check("migration idempotent",
          mem2.con.execute("SELECT COUNT(*) FROM edges").fetchone()[0] == 2)
    legacy = mem2.con.execute("SELECT COUNT(*) FROM facts").fetchone()[0]
    check("legacy table untouched (backup)", legacy == 2)
    r = mem2.assert_fact("customer nord vela", "stato ordine", "spedito",
                         agent="claude-code")
    check("assert_fact shim supersedes in graph",
          r["superseded"] == "in produzione", str(r))
    state = mem2.generate_state()
    check("STATE.md renders graph facts",
          "stato ordine: spedito" in state and "📌" in state)


def _resolver(db: str, n: int):
    m = VivaMem(db_path=db, state_path=db + ".state.md")
    for _ in range(n):
        m.graph.resolve_entity("New Concurrent Customer", type="client")


def test_concurrent_resolution(tmp):
    print("\n[5] Concurrency: two processes resolving the same new entity")
    mem = fresh(tmp)
    db = mem.db_path
    procs = [mp.Process(target=_resolver, args=(db, 25)) for _ in range(2)]
    [p.start() for p in procs]
    [p.join() for p in procs]
    n = mem.con.execute(
        "SELECT COUNT(*) FROM entities WHERE name_norm='new concurrent customer' "
        "AND merged_into IS NULL").fetchone()[0]
    check("exactly one canonical entity", n == 1, f"n={n}")
    check("no crashed process", all(p.exitcode == 0 for p in procs))


def measure(tmp):
    print("\n[6] MEASURE")
    mem = fresh(tmp)
    g = mem.graph
    t0 = time.perf_counter()
    for i in range(300):
        g.assert_edge(f"customer numero {i}", "INTERESTED_IN",
                      target=f"item series {i % 30}",
                      agent="claude-code", source_episode_id=i)
    t_write = (time.perf_counter() - t0) / 300 * 1000
    t0 = time.perf_counter()
    for _ in range(50):
        g.neighborhood("item series 5", hops=2)
    t_hood = (time.perf_counter() - t0) / 50 * 1000
    db_kb = Path(mem.db_path).stat().st_size / 1024
    st = mem.stats()
    print(f"   assert_edge (with resolution): {t_write:.1f} ms/edge")
    print(f"   neighborhood 2-hop           : {t_hood:.1f} ms/query")
    print(f"   db size                      : {db_kb:.0f} KB for "
          f"{st['entities']} entities, {st['facts_active']} active edges")
    check("write < 50ms", t_write < 50, f"{t_write:.1f}ms")
    check("2-hop query < 50ms", t_hood < 50, f"{t_hood:.1f}ms")
    check("no overmerge: 330 distinct entities (numeric guard)",
          st["entities"] == 330, f"entities={st['entities']}")


if __name__ == "__main__":
    mp.set_start_method("spawn", force=True)
    with tempfile.TemporaryDirectory() as tmp_root:
        for i, fn in enumerate([test_resolution_tiers, test_bitemporal,
                                test_neighborhood, test_migration,
                                test_concurrent_resolution, measure]):
            sub = os.path.join(tmp_root, str(i))
            os.makedirs(sub, exist_ok=True)
            fn(sub)
    print(f"\n{'=' * 40}\nRESULT: {PASS} passed, {FAIL} failed")
    sys.exit(1 if FAIL else 0)
