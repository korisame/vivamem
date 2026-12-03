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
    a = g.resolve_entity("Cliente Nord Vela", keys={"phone": "+1 555 867 5309"},
                         agent="claude-code")
    check("created", a["status"] == "created")
    b = g.resolve_entity("Norvel Delacroft", keys={"phone": "+15558675309"})
    check("tier1 strong key (phone, format-insensitive)",
          b["id"] == a["id"] and b["status"] == "matched_key", str(b))
    c = g.resolve_entity("norvel delacroft")  # learned as alias by tier1 hit
    check("tier2 learned alias", c["id"] == a["id"] and c["status"] == "matched_alias")
    d = g.resolve_entity("CLIENTE  NORD   VELA!!")
    check("tier3 normalized name", d["id"] == a["id"], str(d))
    e = g.resolve_entity("Cliente Nord Velas")  # typo, ratio > 0.92
    check("tier4 fuzzy auto-merge", e["id"] == a["id"] and e["status"] == "merged_fuzzy",
          str(e))
    f = g.resolve_entity("Cliente Nord Velasquez")  # gray zone
    check("tier5 gray zone creates separate entity", f["id"] != a["id"], str(f))
    q = g.pending_merges()
    check("gray zone queued for judgment",
          any({p["a"], p["b"]} == {a["id"], f["id"]} for p in q), str(q))
    r = g.judge_merge(q[0]["id"], decision="accept")
    check("judge_merge merges + learns alias", r["status"] == "merged" and
          g.resolve_entity("Cliente Nord Velasquez")["id"] == a["id"])


def test_bitemporal(tmp):
    print("\n[2] Bi-temporal: supersede + point-in-time audit")
    mem = fresh(tmp)
    g = mem.graph
    t_jun1 = time.time() - 10 * 86400
    # Audit 2026-09-06 (TRU-02): la provenienza deve puntare a un episodio
    # esistente, quindi la fixture lo crea invece di citare un id a caso.
    ep = mem.remember("quote gadget model-A 8900 EUR", agent="claude-code",
                      kind="decision")
    g.assert_edge("gadget model-A", "PRICED_AT", value="8900 EUR",
                  valid_at=t_jun1, agent="claude-code", source_episode_id=ep)
    bad = g.assert_edge("gadget model-A", "NOTE", value="x",
                        agent="claude-code", source_episode_id=999999)
    check("dangling provenance rejected (TRU-02)",
          bad.get("status") == "rejected_bad_provenance", str(bad))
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
    g.assert_edge("gadget model-A", "ORDERED", target="Cliente Nord Vela")
    g.assert_edge("gadget model-A", "ORDERED", target="Cliente Delta")
    ent = g.get_entity("gadget model-A")
    check("multi relation accumulates",
          len([e for e in ent["edges"] if e["relation"] == "ORDERED"]) == 2)
    same = g.assert_edge("gadget model-A", "PRICED_AT", value="9200 EUR")
    check("same value confirms, no new edge", same["status"] == "confirmed")


def test_neighborhood(tmp):
    print("\n[3] Traversal: depth-capped BFS with cycles")
    mem = fresh(tmp)
    g = mem.graph
    g.assert_edge("Cliente Nord Vela", "ORDERED", target="ordine AC-1042")
    g.assert_edge("ordine AC-1042", "CONTAINS", target="gadget model-A")
    g.assert_edge("ordine AC-1042", "SHIPPED_VIA", target="volo TR100")
    g.assert_edge("volo TR100", "ROUTED_TO", target="hub Est")
    g.assert_edge("hub Est", "RELATED_TO", target="Cliente Nord Vela")  # cycle
    n1 = g.neighborhood("Nord Vela", hops=1)
    names1 = {e["name"] for e in n1["entities"]}
    check("1 hop: order + hub (cycle edge)",
          "ordine AC-1042" in names1 and "gadget model-A" not in names1, str(names1))
    n3 = g.neighborhood("Nord Vela", hops=3)
    names3 = {e["name"] for e in n3["entities"]}
    check("3 hops reach flight and gadget",
          {"volo TR100", "gadget model-A"} <= names3, str(names3))
    check("cycle does not loop/dup",
          len(n3["entities"]) == len({e["id"] for e in n3["entities"]}))
    check("edges carry fact + provenance fields",
          all("fact" in e and "source_episode_id" in e for e in n3["edges"]))


def test_migration(tmp):
    print("\n[4] Migration: legacy facts -> graph, shims keep the old API")
    db = os.path.join(tmp, "test.db")
    con = sqlite3.connect(db)
    con.executescript(_core.SCHEMA)
    # v3: la tabella legacy non e' piu' nello schema di base (nessun codice la
    # legge, ma restava ricreata a ogni avvio: una scrittura esterna sarebbe
    # riuscita e sparita in silenzio). Qui la si ricrea a mano per verificare
    # che la migrazione degli archivi storici continui a funzionare.
    con.executescript("""
        CREATE TABLE IF NOT EXISTS facts (
            id INTEGER PRIMARY KEY, subject TEXT NOT NULL,
            predicate TEXT NOT NULL, object TEXT NOT NULL,
            confidence REAL NOT NULL DEFAULT 0.8, valid_from REAL NOT NULL,
            valid_to REAL, source_episode_id INTEGER,
            agent TEXT NOT NULL DEFAULT 'unknown',
            pinned INTEGER NOT NULL DEFAULT 0);
    """)
    t0 = time.time() - 30 * 86400
    con.execute("INSERT INTO facts (subject,predicate,object,confidence,"
                "valid_from,valid_to,source_episode_id,agent,pinned) "
                "VALUES ('cliente Nord Vela','stato ordine','in produzione',"
                "0.9,?,NULL,1,'claude-code',1)", (t0,))
    con.execute("INSERT INTO facts (subject,predicate,object,confidence,"
                "valid_from,valid_to,source_episode_id,agent,pinned) "
                "VALUES ('prodotto-42 listing','prezzo','890 EUR',0.8,?,?,"
                "2,'claude-code',0)", (t0 - 86400, t0))  # closed fact
    con.commit()
    con.close()
    mem = VivaMem(db_path=db, state_path=os.path.join(tmp, "STATE.md"))
    facts = mem.get_facts("Nord Vela")
    check("active fact via shim", len(facts) == 1 and
          facts[0]["object"] == "in produzione" and facts[0]["pinned"] == 1, str(facts))
    hist = mem.get_facts("prodotto-42", include_history=True)
    check("closed fact preserved with validity", len(hist) == 1 and
          hist[0]["valid_to"] is not None, str(hist))
    check("entity typed from subject",
          mem.graph.get_entity("cliente Nord Vela")["type"] == "client")
    mem2 = VivaMem(db_path=db, state_path=os.path.join(tmp, "STATE.md"))
    check("migration idempotent",
          mem2.con.execute("SELECT COUNT(*) FROM edges").fetchone()[0] == 2)
    legacy = mem2.con.execute("SELECT COUNT(*) FROM facts").fetchone()[0]
    check("legacy table untouched (backup)", legacy == 2)
    r = mem2.assert_fact("cliente Nord Vela", "stato ordine", "spedito",
                         agent="claude-code")
    check("assert_fact shim supersedes in graph",
          r["superseded"] == "in produzione", str(r))
    state = mem2.generate_state()
    # v3: STATE stampa lo SLOT come predicato (e' cio' su cui si applica la
    # supersessione) e marca il pin manuale con "PIN " invece dell'emoji.
    check("STATE.md renders graph facts",
          "spedito" in state and ("state:" in state or "stato ordine:" in state),
          state[:400])


def _resolver(db: str, n: int):
    m = VivaMem(db_path=db, state_path=db + ".state.md")
    for _ in range(n):
        m.graph.resolve_entity("Nuovo Cliente Concorrente", type="client")


def test_concurrent_resolution(tmp):
    print("\n[5] Concurrency: two processes resolving the same new entity")
    mem = fresh(tmp)
    db = mem.db_path
    procs = [mp.Process(target=_resolver, args=(db, 25)) for _ in range(2)]
    [p.start() for p in procs]
    [p.join() for p in procs]
    n = mem.con.execute(
        "SELECT COUNT(*) FROM entities WHERE name_norm='nuovo cliente concorrente' "
        "AND merged_into IS NULL").fetchone()[0]
    check("exactly one canonical entity", n == 1, f"n={n}")
    check("no crashed process", all(p.exitcode == 0 for p in procs))


def measure(tmp):
    print("\n[6] MEASURE")
    mem = fresh(tmp)
    g = mem.graph
    # TRU-02: la provenienza deve esistere; un episodio reale per tutti.
    ep = mem.remember("interessi clienti collane", agent="claude-code")
    t0 = time.perf_counter()
    for i in range(300):
        g.assert_edge(f"cliente numero {i}", "INTERESTED_IN",
                      target=f"prodotto collana {i % 30}",
                      agent="claude-code", source_episode_id=ep)
    t_write = (time.perf_counter() - t0) / 300 * 1000
    t0 = time.perf_counter()
    for _ in range(50):
        g.neighborhood("prodotto collana 5", hops=2)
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


def test_manual_pin_and_merged_neighborhood(tmp):
    print("\n[7] Regressions: pinned_manual persistence + merged-family neighborhood")
    mem = fresh(tmp)
    g = mem.graph
    ep = mem.remember("manual pin and merge traversal seed", agent="claude-code",
                      kind="decision")
    r1 = mem.assert_fact("Entita PinTest", "STATO", "v1", agent="claude-code",
                         source_episode_id=ep, pinned=True)
    row1 = mem.con.execute(
        "SELECT pinned, pinned_manual FROM edges WHERE id=?", (r1["id"],)
    ).fetchone()
    check("assert_fact(pinned=True) sets pinned_manual=1",
          row1["pinned"] == 1 and row1["pinned_manual"] == 1, str(dict(row1)))
    check("get_facts exposes pinned_manual=True",
          mem.get_facts("Entita PinTest")[0]["pinned_manual"] is True)
    mem.consolidate()
    row1_after = mem.con.execute(
        "SELECT pinned, pinned_manual FROM edges WHERE id=?", (r1["id"],)
    ).fetchone()
    check("pinned_manual survives nightly consolidate",
          row1_after["pinned"] == 1 and row1_after["pinned_manual"] == 1,
          str(dict(row1_after)))
    check("STATE renders PIN prefix for manual pin",
          "PIN Entita PinTest" in mem.render_state())

    r2 = mem.assert_fact("Entita PinTest", "STATO", "v2", agent="claude-code",
                         source_episode_id=ep, pinned=False)
    row2 = mem.con.execute(
        "SELECT pinned, pinned_manual FROM edges WHERE id=?", (r2["id"],)
    ).fetchone()
    row1_closed = mem.con.execute(
        "SELECT pinned, pinned_manual FROM edges WHERE id=?", (r1["id"],)
    ).fetchone()
    check("superseding manual pin preserves pinned_manual and clears old edge",
          row2["pinned"] == 1 and row2["pinned_manual"] == 1
          and row1_closed["pinned"] == 0 and row1_closed["pinned_manual"] == 0,
          str((dict(row2), dict(row1_closed))))

    d1 = mem.assert_fact("Entita DerivedPin", "STATO", "d1", agent="claude-code",
                         source_episode_id=ep, pinned=False)
    mem.consolidate()  # derived pinned=1, pinned_manual=0
    d2 = mem.assert_fact("Entita DerivedPin", "STATO", "d2", agent="claude-code",
                         source_episode_id=ep, pinned=False)
    d2_row = mem.con.execute(
        "SELECT pinned_manual FROM edges WHERE id=?", (d2["id"],)
    ).fetchone()
    check("superseding derived pin never turns into pinned_manual",
          d2_row["pinned_manual"] == 0, str(dict(d2_row)))

    # Chained merged-family traversal in neighborhood()
    a = g.resolve_entity("Entita Alpha", keys={"sku": "ALPHA-1"})
    b = g.resolve_entity("Entita Beta")
    c = g.resolve_entity("Entita Gamma")
    d = g.resolve_entity("Entita Delta")
    e = g.resolve_entity("Entita Epsilon")
    g.assert_edge(a["id"], "STATO", value="attivo", agent="claude-code",
                  source_episode_id=ep)
    g.assert_edge(a["id"], "OWNER", value="Alice", agent="claude-code",
                  source_episode_id=ep)
    eb = g.assert_edge(b["id"], "NOTE", value="nota su beta", agent="claude-code",
                       source_episode_id=ep)
    ecd = g.assert_edge(c["id"], "RELATED_TO", target=d["id"], agent="claude-code",
                        source_episode_id=ep)
    ede = g.assert_edge(d["id"], "RELATED_TO", target=e["id"], agent="claude-code",
                        source_episode_id=ep)
    q1 = mem.con.execute(
        "INSERT INTO merge_queue (a, b, score) VALUES (?, ?, 0.90)",
        tuple(sorted((a["id"], b["id"])))).lastrowid
    mem.con.commit()
    g.judge_merge(q1, decision="accept")
    # Chain C -> B manually to exercise transitive merged_into chains
    mem.con.execute("UPDATE entities SET merged_into=? WHERE id=?", (b["id"], c["id"]))
    mem.con.commit()

    n1 = g.neighborhood("Entita Alpha", hops=1)
    n1_ent_ids = [x["id"] for x in n1["entities"]]
    n1_edge_ids = {x["id"] for x in n1["edges"]}
    check("neighborhood 1-hop reaches D via chained merge C->B->A without dups",
          d["id"] in n1_ent_ids and e["id"] not in n1_ent_ids
          and b["id"] not in n1_ent_ids and c["id"] not in n1_ent_ids
          and len(n1_ent_ids) == len(set(n1_ent_ids)), str(n1_ent_ids))
    check("neighborhood 1-hop includes merged B scalar edge and C->D edge",
          eb["id"] in n1_edge_ids and ecd["id"] in n1_edge_ids
          and ede["id"] not in n1_edge_ids, str(n1_edge_ids))
    n2 = g.neighborhood("Entita Alpha", hops=2)
    check("neighborhood 2-hop reaches E and D->E edge",
          e["id"] in {x["id"] for x in n2["entities"]}
          and ede["id"] in {x["id"] for x in n2["edges"]})


def test_entity_index_invalidation_and_resolution(tmp):
    print("[8] entity index invalidation and RAM resolution:")
    from core import VivaMem
    mem = VivaMem(db_path=os.path.join(tmp, "mem.db"),
                  state_path=os.path.join(tmp, "STATE.md"))
    try:
        g = mem.graph
        e1 = g.resolve_entity("Cliente Nord Vela", type="person",
                              keys={"sku": "SKU-VELA-1"}, create=True)
        e2 = g.resolve_entity("Fornitore Nord Delta", type="org", create=True)
        idx1 = g._entity_index()
        idx2 = g._entity_index()
        check("cached _entity_index reused when DB unchanged", idx1 is idx2)

        # Alias learned via Graph write invalidates index
        g.resolve_entity("Vela Store", type="person",
                         keys={"sku": "SKU-VELA-1"}, create=True)
        idx3 = g._entity_index()
        check("Graph write invalidates _entity_index", idx3 is not idx1)

        # Raw SQL write on mem.con invalidates index via total_changes
        mem.con.execute(
            "UPDATE entities SET summary = ? WHERE id = ?",
            ("fornitore logistica", e2["id"]))
        mem.con.commit()
        idx4 = g._entity_index()
        check("raw SQLite write invalidates _entity_index", idx4 is not idx3)

        h_exact = g.resolve_entity("Cliente Nord Vela", create=False)
        h_alias = g.resolve_entity("Vela Store", create=False)
        h_cont = g.resolve_entity("Nord Vela", create=False)
        h_typo = g.resolve_entity("Cliente Nord Velas", create=False)
        h_miss = g.resolve_entity("Entita Totalmente Inesistente XYZ", create=False)
        check("resolve_entity(create=False) exact match",
              bool(h_exact and h_exact["id"] == e1["id"]))
        check("resolve_entity(create=False) alias match",
              bool(h_alias and h_alias["id"] == e1["id"]))
        check("resolve_entity(create=False) containment match",
              bool(h_cont and h_cont["id"] == e1["id"]))
        check("resolve_entity(create=False) fuzzy typo match",
              bool(h_typo and h_typo["id"] == e1["id"]))
        check("resolve_entity(create=False) non-match returns None",
              h_miss is None)
    finally:
        mem.close()


if __name__ == "__main__":
    mp.set_start_method("spawn", force=True)
    with tempfile.TemporaryDirectory() as tmp_root:
        for i, fn in enumerate([test_resolution_tiers, test_bitemporal,
                                test_neighborhood, test_migration,
                                test_concurrent_resolution, measure,
                                test_manual_pin_and_merged_neighborhood,
                                test_entity_index_invalidation_and_resolution]):
            sub = os.path.join(tmp_root, str(i))
            os.makedirs(sub, exist_ok=True)
            fn(sub)
    print(f"\n{'=' * 40}\nRESULT: {PASS} passed, {FAIL} failed")
    sys.exit(1 if FAIL else 0)
