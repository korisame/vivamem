"""
test_v3.py - il contratto nuovo di VivaMem 3.

Ogni test qui corrisponde a una patologia misurata sull'archivio reale prima
del redesign. Se uno di questi fallisce, quella patologia e' tornata.

Run:  .venv/bin/python test_v3.py
"""

from __future__ import annotations

import os
import sqlite3
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

PASS = FAIL = 0


def check(name: str, cond: bool, detail: str = ""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  PASS  {name}")
    else:
        FAIL += 1
        print(f"  FAIL  {name}  {detail}")


def fresh(tmp: str):
    from core import VivaMem
    return VivaMem(db_path=os.path.join(tmp, "v3.db"),
                   state_path=os.path.join(tmp, "STATE.md"))


# --------------------------------------------------------------- tiering

def test_tiering(tmp):
    print("\n[1] Tier curated/bulk: i dump escono dall'indice del materiale vero")
    m = fresh(tmp)
    good = m.remember("Il calo sul 14kt e' 0,620 per tutte le categorie",
                      agent="claude-code", kind="decision", tags=["acme"])
    dump = m.remember("[SessionEnd dump] " + "calo 14kt " * 500,
                      agent="claude-code", kind="event", tags=["session-dump"])
    tiers = dict(m.con.execute("SELECT id, tier FROM episodes").fetchall())
    check("il dump finisce in bulk per i tag", tiers[dump] == "bulk")
    check("l'episodio curato resta curated", tiers[good] == "curated")
    n_cur = m.con.execute("SELECT COUNT(*) FROM episodes_fts_docsize").fetchone()[0]
    n_bulk = m.con.execute("SELECT COUNT(*) FROM episodes_bulk_fts_docsize").fetchone()[0]
    check("due indici separati, uno per riga", n_cur == 1 and n_bulk == 1,
          f"cur={n_cur} bulk={n_bulk}")
    ids = [r.id for r in m.recall("calo 14kt", k=5, with_context=False, log=False)]
    check("il recall di default non vede il dump", dump not in ids and good in ids,
          str(ids))
    ids_b = [r.id for r in m.recall("calo 14kt", k=5, tier="bulk",
                                    with_context=False, log=False)]
    check("il dump resta raggiungibile a richiesta", dump in ids_b, str(ids_b))
    # riclassificare sposta la riga senza perderla
    with m.write():
        m.con.execute("UPDATE episodes SET tier='curated' WHERE id=?", (dump,))
    m.con.execute("INSERT INTO episodes_fts(episodes_fts) VALUES('integrity-check')")
    check("riclassificazione senza corrompere l'indice", True)


# ------------------------------------------------------------ append-only

def test_append_only(tmp):
    print("\n[2] Append-only come vincolo del database, non come convenzione")
    m = fresh(tmp)
    eid = m.remember("dato originale", agent="claude-code", kind="note")
    try:
        m.con.execute("UPDATE episodes SET content='falsificato' WHERE id=?", (eid,))
        m.con.commit()
        check("UPDATE del contenuto bloccato", False, "e' passato")
    except sqlite3.IntegrityError as e:
        check("UPDATE del contenuto bloccato", "append-only" in str(e))
    try:
        m.con.execute("DELETE FROM episodes WHERE id=?", (eid,))
        m.con.commit()
        check("DELETE bloccato", False, "e' passato")
    except sqlite3.IntegrityError as e:
        check("DELETE bloccato", "append-only" in str(e))
    # la correzione si fa aggiungendo
    out = m.correct_episode(eid, "il dato giusto e' un altro", agent="claude-code")
    check("correzione come nuovo episodio collegato",
          out["corrects"] == eid and out["correction_episode_id"] != eid, str(out))
    check("l'originale e' intatto",
          m.get_episode(eid)["content"] == "dato originale")


# ------------------------------------------------------------------ gate

def test_write_gate(tmp):
    print("\n[3] Gate in scrittura: i fatti nascono validati")
    m = fresh(tmp)
    r = m.assert_fact("Acme Storefront", "STATO", "x" * 300, agent="claude-code")
    check("valore troppo lungo rifiutato con istruzioni",
          r.get("status") == "rejected_too_long" and "atomico" in r.get("error", ""),
          str(r)[:160])
    r = m.assert_fact("cliente esterno", "STATO", "attivo", agent="claude-code",
                      source_kind="web")
    check("fonte esterna non puo' generare fatti",
          r.get("status") == "rejected_untrusted", str(r)[:120])
    r = m.assert_fact("Acme Storefront", "STATO", "live", agent="claude-code")
    check("fatto valido accettato con slot", r["status"] == "created"
          and r["slot"] == "STATE", str(r))
    r2 = m.assert_fact("Acme Storefront", "STATUS", "in manutenzione",
                       agent="claude-code")
    check("relazione diversa, STESSO slot: supersessione",
          r2["status"] == "superseded" and r2["superseded"] == "live", str(r2))
    active = [f for f in m.get_facts("Acme Storefront")]
    check("un solo valore attivo per slot", len(active) == 1
          and active[0]["object"] == "in manutenzione", str(active))
    r3 = m.assert_fact("Acme Storefront", "STATO", " In Manutenzione ",
                       agent="claude-code")
    check("riformulazione non genera supersessione spuria",
          r3["status"] == "confirmed", str(r3))


def test_retroactive(tmp):
    print("\n[4] Fatto antecedente: entra chiuso, non scalza il presente")
    m = fresh(tmp)
    now = time.time()
    m.graph.assert_edge("ordine 4451", "STATO", value="spedito",
                        valid_at=now, agent="claude-code")
    r = m.graph.assert_edge("ordine 4451", "STATO", value="in lavorazione",
                            valid_at=now - 86400, agent="claude-code")
    check("inserito come storico", r["status"] == "created_historical", str(r))
    active = m.get_facts("ordine 4451")
    check("l'attuale resta 'spedito'",
          len(active) == 1 and active[0]["object"] == "spedito", str(active))
    hist = m.get_facts("ordine 4451", include_history=True)
    check("la storia contiene entrambi", len(hist) == 2, str(len(hist)))


def test_retract(tmp):
    print("\n[5] Ritrattazione: un fatto sbagliato si puo' chiudere")
    m = fresh(tmp)
    r = m.assert_fact("cliente X", "STATO", "moroso", confidence=1.0,
                      agent="claude-code", pinned=True)
    out = m.graph.retract_edge(r["id"], "era un omonimo")
    check("ritrattato", out["status"] == "retracted", str(out))
    check("niente piu' fatti attivi", m.get_facts("cliente X") == [])
    check("serve una motivazione",
          "error" in m.graph.retract_edge(r["id"], "  "))


# -------------------------------------------------------------- entita'

def test_entity_safety(tmp):
    print("\n[6] Entita': niente fusioni silenziose fra cose diverse")
    m = fresh(tmp)
    g = m.graph
    g.assert_edge("Acme and Beta Goods", "NOTE", value="gruppo",
                  agent="claude-code")
    a = g.resolve_entity("Beta Goods", agent="claude-code")
    check("brand contenuto NON fuso automaticamente",
          a["status"] == "created", str(a))
    q = g.pending_merges()
    check("finisce in coda per revisione umana", len(q) >= 1, str(q))
    g.assert_edge("Acme SKU AC-1042-A", "NOTE", value="articolo",
                  agent="claude-code")
    b = g.resolve_entity("Acme SKU AC-1043-B", agent="claude-code")
    check("due SKU diversi restano distinti", b["status"] == "created", str(b))
    pend = [p for p in g.pending_merges()
            if "SKU" in p["name_a"] and "SKU" in p["name_b"]]
    check("due SKU non entrano nemmeno in coda", not pend, str(pend))
    # lookup per contenimento: sicuro, non fonde niente
    hit = g.resolve_entity("Beta Goods", create=False)
    check("il lookup parziale trova comunque qualcosa", hit is not None, str(hit))


def test_merge_reversible(tmp):
    print("\n[7] Fusione annullabile: gli edge non vengono riscritti")
    m = fresh(tmp)
    g = m.graph
    g.assert_edge("Riminiwood", "URL", value="riminiwood.com", agent="claude-code")
    g.assert_edge("Riminiwood srl", "NOTE", value="azienda", agent="claude-code")
    a = g.resolve_entity("Riminiwood", create=False)["id"]
    b = g.resolve_entity("Riminiwood srl", create=False)["id"]
    m.con.execute("DELETE FROM merge_queue")
    qid = m.con.execute("INSERT INTO merge_queue (a,b,score) VALUES (?,?,0.9)",
                        (min(a, b), max(a, b))).lastrowid
    m.con.commit()
    out = g.judge_merge(qid, decision="accept")
    check("fusione applicata", out["status"] == "merged", str(out))
    ent = g.get_entity(out["kept"])
    check("i fatti di entrambe restano leggibili", len(ent["edges"]) == 2,
          str(len(ent["edges"])))
    back = g.unmerge(out["merged"])
    check("fusione annullabile", back["status"] == "unmerged", str(back))
    check("dopo l'annullamento le entita' tornano due",
          len(g.get_entity(out["kept"])["edges"]) == 1)
    g.assert_edge("Riminiwood Design", "NOTE", value="terza", agent="claude-code")
    c = g.resolve_entity("Riminiwood Design", create=False)["id"]
    m.con.execute("DELETE FROM merge_queue WHERE a=? AND b=?",
                  (min(a, c), max(a, c)))
    qid2 = m.con.execute("INSERT INTO merge_queue (a,b,score) VALUES (?,?,0.83)",
                         (min(a, c), max(a, c))).lastrowid
    m.con.commit()
    check("esito 'distinct' chiude il caso",
          g.judge_merge(qid2, decision="distinct")["status"] == "distinct")


# -------------------------------------------------------------- lezioni

def test_lessons(tmp):
    print("\n[8] Lezioni: esposizione separata da utilita'")
    m = fresh(tmp)
    ids = [m.add_lesson(f"euristica numero {i}", agent="claude-code")
           for i in range(6)]
    m.get_lessons(limit=6)
    shown = dict(m.con.execute("SELECT id, shown_count FROM lessons").fetchall())
    used = dict(m.con.execute("SELECT id, used_count FROM lessons").fetchall())
    check("mostrare incrementa shown, non used",
          all(shown[i] == 1 for i in ids) and all(used[i] == 0 for i in ids))
    m.lesson_used(ids[3])
    check("l'utilita' si dichiara esplicitamente",
          m.con.execute("SELECT used_count FROM lessons WHERE id=?",
                        (ids[3],)).fetchone()[0] == 1)
    top = m._select_lessons(None, 6)
    check("la lezione utile e' in testa", top[0]["id"] == ids[3], str(top[0]["id"]))
    check("gli slot esplorativi mostrano anche le altre", len(top) == 6)
    # il vecchio criterio avrebbe spento tutto: verifica che NON succeda
    with m.write():
        m.con.execute("UPDATE lessons SET ts=?", (time.time() - 200 * 86400,))
    m.consolidate()
    still = m.con.execute("SELECT COUNT(*) FROM lessons WHERE active=1").fetchone()[0]
    check("le lezioni vecchie ma mai mostrate 5 volte non vengono spente",
          still == len(ids), f"attive={still}")


# ---------------------------------------------------------------- STATE

def test_state_ranking(tmp):
    print("\n[9] STATE: ranking e quota per entita', non ordine alfabetico")
    m = fresh(tmp)
    for i in range(6):
        m.assert_fact("Zulu ultima entita", f"NOTA_{i}", f"valore {i}",
                      agent="claude-code", confidence=0.9)
    m.assert_fact("Alfa prima entita", "STATO", "vecchio", agent="claude-code",
                  confidence=0.3)
    m.consolidate()
    state = m.render_state(max_facts=6)
    rows = [l for l in state.splitlines() if l.startswith("- ")]
    zulu = sum(1 for r in rows if "Zulu" in r)
    check("una sola entita' non monopolizza il blocco", zulu <= 2, f"zulu={zulu}")
    check("il troncamento e' dichiarato",
          any("altri fatti attivi" in r for r in rows), state[-300:])
    pinned = m.con.execute(
        "SELECT COUNT(*) FROM edges WHERE pinned=1").fetchone()[0]
    total = m.con.execute(
        "SELECT COUNT(*) FROM edges WHERE invalid_at IS NULL").fetchone()[0]
    check("il pin non satura", pinned <= max(80, total), f"{pinned}/{total}")


# ------------------------------------------------------------- retrieval

def test_retrieval(tmp):
    print("\n[10] Retrieval: morfologia italiana, rami indipendenti, fiducia")
    m = fresh(tmp)
    target = m.remember("Non compriamo oro da privati: non abbiamo la licenza "
                        "di compro oro.", agent="claude-code", kind="decision",
                        tags=["acme"], importance=0.9)
    for i in range(30):
        m.remember(f"nota irrilevante {i} su tutt'altro argomento",
                   agent="claude-code", kind="note")
    res, conf, cov = m.recall_with_confidence("posso comprare oro da un privato?",
                                              k=5, log=False)
    ids = [r.id for r in res if not r.context_of]
    check("lo stem trova la forma coniugata", target in ids, str(ids))
    check("copertura alta su una domanda con risposta", conf in ("alta", "media"),
          f"{conf} cov={cov}")
    res2, conf2, cov2 = m.recall_with_confidence(
        "quanto costa il biglietto aereo per Osaka a dicembre", k=5, log=False)
    check("domanda senza risposta segnalata come debole", conf2 == "bassa",
          f"{conf2} cov={cov2}")
    check("il recall e' una lettura pura",
          m.con.execute("SELECT SUM(access_count) FROM episodes").fetchone()[0] == 0)
    # Audit 2026-09-06 (CMP-06): con log=False non si accoda NEMMENO l'accesso,
    # altrimenti il compiler scaricava contatori ogni 200 chiamate. Il flush
    # dopo sole letture log=False deve quindi restituire zero.
    check("log=False non accoda accessi (compile resta puro)",
          m.flush_access() == 0
          and m.con.execute("SELECT SUM(access_count) FROM episodes").fetchone()[0] == 0)
    n = m.con.execute("SELECT COUNT(*) FROM recall_log").fetchone()[0]
    check("nessuna telemetria quando log=False", n == 0, str(n))
    m.recall("oro privati", k=3, log=True, caller="claude-code")
    m.flush_access()
    check("gli accessi si contano a batch, dopo (log=True)",
          m.con.execute("SELECT SUM(access_count) FROM episodes").fetchone()[0] > 0)
    row = m.con.execute("SELECT query, ids, branches FROM recall_log").fetchone()
    check("la telemetria registra query, id e rami",
          row and row["ids"] and "lexical" in row["branches"], str(row))
    check("la telemetria registra i conteggi post-eleggibilita' (RCL-06)",
          row and "lexical_eligible" in row["branches"]
          and "filtered_total" in row["branches"], str(row))


def test_redaction_and_ttl(tmp):
    print("\n[11] Redazione dei segreti e scadenza semantica")
    m = fresh(tmp)
    fake_key = "sk-" + "TESTKEY" + "abcdefghijklmnopq"   # assemblata: mai un letterale plausibile
    eid = m.remember(f"la chiave e' {fake_key} e password: hunter2xyz",
                     agent="claude-code", kind="note")
    body = m.get_episode(eid)["content"]
    check("chiave API redatta", fake_key not in body and "sk-" not in body, body)
    check("password redatta", "hunter2xyz" not in body, body)
    r = m.assert_fact("rollback provisioning", "STATO", "armato",
                      agent="claude-code", valid_until=time.time() - 60)
    # Audit 2026-09-06 (TMP-01): un fatto con TTL passato NON e' piu' visibile
    # in lettura prima del ciclo; resta nella storia, marcato expired.
    check("fatto scaduto nascosto in lettura anche prima del ciclo",
          len(m.get_facts("rollback provisioning")) == 0)
    hist = m.get_facts("rollback provisioning", include_history=True)
    check("ma presente nella storia e marcato expired",
          len(hist) == 1 and hist[0]["expired"] is True, str(hist))
    out = m.expire_facts()
    check("il TTL chiude il fatto scaduto", out["expired"] == 1, str(out))
    check("chiuso, non cancellato",
          len(m.get_facts("rollback provisioning", include_history=True)) == 1)
    row = m.con.execute("SELECT invalid_at, valid_until, expired_at FROM edges "
                        "WHERE id=?", (r["id"],)).fetchone()
    check("TMP-02: invalid_at = valid_until, expired_at = adesso",
          row["invalid_at"] == row["valid_until"]
          and row["expired_at"] > row["valid_until"], str(dict(row)))


def test_aspect(tmp):
    print("\n[13] Aspetto: sottosistemi diversi non sono contraddizioni")
    m = fresh(tmp)
    # Il caso reale: otto edge in slot STATE su 'Home Automation Hub'
    # parlavano di otto sottosistemi diversi. L'esclusivita' su (soggetto, slot)
    # li trattava come conflitto; chiuderne sette avrebbe cancellato dati veri.
    m.assert_fact("Home Assistant", "STATO_BRIDGE_ZIGBEE", "non configurato",
                  agent="claude-code")
    m.assert_fact("Home Assistant", "STATO_BRIDGE_ALEXA", "collegato",
                  agent="claude-code")
    m.assert_fact("Home Assistant", "STATO_DATASET", "0 dataset",
                  agent="claude-code")
    facts = m.get_facts("Home Assistant")
    check("tre sottosistemi restano tre fatti attivi", len(facts) == 3,
          str([f["object"] for f in facts]))
    check("stesso slot, aspetti diversi",
          len({f["slot"] for f in facts}) == 1
          and len({r[0] for r in m.con.execute("SELECT aspect FROM edges")}) == 3)
    # invece, due valori dello STESSO aspetto si superano
    m.assert_fact("Home Assistant", "DATASET_STATUS", "2 dataset importati",
                  agent="claude-code")
    ds = [f for f in m.get_facts("Home Assistant") if "dataset" in f["object"]]
    check("stesso aspetto: il nuovo supera il vecchio", len(ds) == 1
          and ds[0]["object"] == "2 dataset importati", str(ds))
    check("il vecchio resta nella storia",
          len([f for f in m.get_facts("Home Assistant", include_history=True)
               if "dataset" in str(f["object"])]) == 2)
    # nessuna relazione resta senza slot: l ultima istanza e NOTE, non NULL
    m.assert_fact("Cosa strana", "GHIRIBIZZO_INCOMPRENSIBILE", "valore",
                  agent="claude-code")
    check("relazione ignota finisce in NOTE, non in limbo",
          m.get_facts("Cosa strana")[0]["slot"] == "NOTE")
    check("nessun fatto senza slot", m.health(brief=True)["facts_without_slot"] == 0)


def test_health(tmp):
    print("\n[12] Igiene: le patologie diventano numeri visibili")
    m = fresh(tmp)
    m.remember("un episodio", agent="claude-code", kind="note")
    h = m.health()
    for key in ("consolidation_lag", "contradiction_count", "facts_without_slot",
                "pending_merges", "lessons_never_shown", "facts_expired_active",
                "median_age_days_of_recalled"):
        check(f"metrica {key} esposta", key in h)
    check("gli allarmi sono una lista", isinstance(h["alerts"], list))


def test_lessons_shown_from_state(tmp):
    print("\n[14] Regressione: shown_count tracciato da STATE con dedup giornaliero")
    m = fresh(tmp)
    lid = m.add_lesson("euristica esposta solo via STATE", agent="claude-code")
    m.render_state(agent="claude-code")  # default mark_shown=False: puro
    check("render_state() puro non incrementa shown_count",
          m.con.execute("SELECT shown_count FROM lessons WHERE id=?", (lid,)).fetchone()[0] == 0)
    m.render_state(agent="claude-code", mark_shown=True)
    check("render_state(mark_shown=True) incrementa shown_count a 1",
          m.con.execute("SELECT shown_count FROM lessons WHERE id=?", (lid,)).fetchone()[0] == 1)
    m.render_state(agent="claude-code", mark_shown=True)
    check("seconda iniezione nello stesso giorno non duplica shown_count",
          m.con.execute("SELECT shown_count FROM lessons WHERE id=?", (lid,)).fetchone()[0] == 1)
    for _ in range(4):
        with m.write():
            m.con.execute("DELETE FROM meta WHERE key='lessons_shown_day'")
        m.render_state(agent="claude-code", mark_shown=True)
    check("5 giorni distinti portano shown_count a 5",
          m.con.execute("SELECT shown_count FROM lessons WHERE id=?", (lid,)).fetchone()[0] == 5)
    with m.write():
        m.con.execute("UPDATE lessons SET ts=? WHERE id=?", (time.time() - 200 * 86400, lid))
    rep = m.consolidate()
    active = m.con.execute("SELECT active FROM lessons WHERE id=?", (lid,)).fetchone()[0]
    check("consolidate ritira lezione mostrata 5 volte, mai usata, >180 giorni",
          rep["lessons_retired"] == 1 and active == 0, str((rep, active)))


def test_edges_recall_count(tmp):
    print("\n[15] Regressione: edges.recall_count aggiornato da recall(log=True)")
    m = fresh(tmp)
    ep = m.remember("protocollo speciale zirconio 42", agent="claude-code", kind="decision")
    r = m.assert_fact("Zirconio 42", "STATO", "attivo", agent="claude-code",
                      source_episode_id=ep)
    m.recall("zirconio 42", k=5, log=False)
    m.flush_access()
    row0 = m.con.execute("SELECT recall_count, last_recall_at FROM edges WHERE id=?",
                         (r["id"],)).fetchone()
    check("recall(log=False) lascia recall_count a 0",
          row0["recall_count"] == 0 and row0["last_recall_at"] is None)
    m.recall("zirconio 42", k=5, log=True, caller="claude-code")
    m.flush_access()
    row1 = m.con.execute("SELECT recall_count, last_recall_at FROM edges WHERE id=?",
                         (r["id"],)).fetchone()
    check("recall(log=True) + flush_access incrementa recall_count",
          row1["recall_count"] >= 1 and row1["last_recall_at"] is not None,
          str(dict(row1)))


def test_health_median_age(tmp):
    print("\n[16] Regressione: mediana esatta median_age_days_of_recalled")
    from unittest.mock import patch
    now = time.time()
    for label, days_list, expected in [
        ("n=1", [10.0], 10.0),
        ("odd n=3", [1.0, 2.0, 100.0], 2.0),
        ("even n=4", [1.0, 2.0, 10.0, 100.0], 6.0),
    ]:
        sub = os.path.join(tmp, label.replace(" ", "_"))
        os.makedirs(sub, exist_ok=True)
        m = fresh(sub)
        for i, d in enumerate(days_list):
            with patch("time.time", return_value=now - d * 86400.0):
                eid = m.remember(f"ep {label} {i}", agent="claude-code", kind="note")
            with m.write():
                m.con.execute(
                    "UPDATE episodes SET access_count=1 WHERE id=?", (eid,))
        got = m.health(brief=True)["median_age_days_of_recalled"]
        check(f"mediana {label}: atteso {expected}, ottenuto {got}",
              abs(got - expected) <= 0.1, f"got={got}")


def test_thread_concurrency(tmp):
    print("\n[17] Regressione: thread-safety multi-thread su una singola VivaMem")
    import threading
    m = fresh(tmp)
    ep = m.remember("thread stress seed oro 18kt", agent="claude-code", kind="decision")
    for i in range(5):
        m.assert_fact(f"ThreadEnt {i}", "STATO", f"v{i}", agent="claude-code",
                      source_episode_id=ep)
    errors = []

    def worker(tid: int):
        try:
            for j in range(12):
                e = m.remember(f"thread {tid} step {j} oro 18kt", agent="claude-code",
                               kind="note")
                fact = m.assert_fact(f"ThreadEnt {tid % 3}", "STATO", f"t{tid}-{j}",
                                     agent="claude-code", source_episode_id=e)
                m.get_facts(f"ThreadEnt {tid % 3}")
                m.graph.neighborhood(f"ThreadEnt {tid % 3}", hops=1)
                m.recall("oro 18kt", k=3, log=True, caller="claude-code")
                m.render_state(agent="claude-code")
                m.health(brief=True)
                if j % 4 == 0 and "id" in fact:
                    m.graph.retract_edge(fact["id"], "stress cleanup")
        except Exception as exc:
            errors.append(f"t{tid}: {type(exc).__name__}: {exc}")

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    m.flush_access()
    ic = m.con.execute("PRAGMA integrity_check").fetchone()[0]
    check("zero eccezioni in esecuzione concorrente multi-thread",
          not errors, "; ".join(errors[:5]))
    check("DB integrity_check ok dopo concorrenza", ic == "ok", str(ic))


def test_server_atomicity_and_caller(tmp):
    print("\n[18] Regressione: caller attribution e atomicita' MCP server.py")
    import json
    import subprocess
    root = Path(__file__).resolve().parent
    venv = root / ".venv" / "bin" / "python"
    py = str(venv) if venv.exists() else sys.executable

    snippet_ns = """
import json, sqlite3, server
eid = json.loads(server.memory_remember("test recall caller", agent="claude-code",
    kind="decision", tags="", importance=0.5, source_kind="chat",
    session_id="", overflow="split"))["episode_id"]
server.memory_recall("test recall caller", k=5, agent="claude-code", kind="",
    since_days=0, tier="curated", snippet_chars=700, session_id="",
    order="rank", mode="full", context_any_kind=False)
row = server.mem.con.execute("SELECT agent FROM recall_log ORDER BY id DESC LIMIT 1").fetchone()
print(json.dumps({"caller": row[0], "eid": eid}))
"""
    env_ns = {**os.environ, "VIVAMEM_DB": os.path.join(tmp, "srv_ns.db"),
              "VIVAMEM_STATE": os.path.join(tmp, "STATE.md"),
              "VIVAMEM_NAMESPACE": "codex"}
    r1 = subprocess.run([py, "-c", snippet_ns], env=env_ns, capture_output=True,
                        text=True, timeout=60, cwd=str(root))
    check("server.memory_recall usa namespace come caller, non il filtro agent",
          r1.returncode == 0 and json.loads(r1.stdout.strip())["caller"] == "codex",
          f"rc={r1.returncode} out={r1.stdout!r} err={r1.stderr[:300]}")

    snippet_atomic = """
import json, server
ep = server.mem.remember("sorgente", agent="claude-code", kind="decision")
edge = server.mem.assert_fact("AtomEnt", "STATO", "attivo", agent="claude-code",
    source_episode_id=ep)
lid = server.mem.add_lesson("lezione atomica", agent="claude-code")
res_retract = json.loads(server.memory_retract_fact(edge["id"], "sbagliato", agent=""))
res_retire = json.loads(server.memory_retire_lesson(lid, "vecchia", agent=""))
e_active = server.mem.con.execute("SELECT invalid_at FROM edges WHERE id=?", (edge["id"],)).fetchone()[0] is None
l_active = server.mem.con.execute("SELECT active FROM lessons WHERE id=?", (lid,)).fetchone()[0] == 1
n_ep = server.mem.con.execute("SELECT COUNT(*) FROM episodes").fetchone()[0]
print(json.dumps({"retract_err": "error" in res_retract,
                  "retire_err": "error" in res_retire,
                  "e_active": e_active, "l_active": l_active, "n_ep": n_ep}))
"""
    env_no_ns = {**os.environ, "VIVAMEM_DB": os.path.join(tmp, "srv_at.db"),
                 "VIVAMEM_STATE": os.path.join(tmp, "STATE2.md")}
    env_no_ns.pop("VIVAMEM_NAMESPACE", None)
    r2 = subprocess.run([py, "-c", snippet_atomic], env=env_no_ns, capture_output=True,
                        text=True, timeout=60, cwd=str(root))
    d2 = json.loads(r2.stdout.strip()) if r2.returncode == 0 else {}
    check("retract_fact e retire_lesson senza agente rifiutano senza lasciare mutazioni parziali",
          r2.returncode == 0 and d2.get("retract_err") and d2.get("retire_err")
          and d2.get("e_active") and d2.get("l_active") and d2.get("n_ep") == 1,
          f"rc={r2.returncode} out={r2.stdout!r} err={r2.stderr[:300]}")


def test_perf_regressions(tmp):
    print("[19] non-blocking recall_log, lean STATE default, hook log rotation:")
    import sqlite3
    import time as _t
    from pathlib import Path
    from core import VivaMem, STATE_MAX_FACTS
    import hooks._lib as hlib

    def _chk(cond, msg):
        global PASS, FAIL
        if cond:
            PASS += 1
        else:
            FAIL += 1
            print(f"  FAIL  {msg}")

    dbp = os.path.join(tmp, "mem.db")
    stp = os.path.join(tmp, "STATE.md")
    m = VivaMem(db_path=dbp, state_path=stp)
    ext = None
    try:
        ep = m.remember("Fattura cliente Alpha 420 euro", agent="codex")
        ext = sqlite3.connect(dbp, timeout=0.05)
        ext.execute("BEGIN IMMEDIATE")
        t0 = _t.monotonic()
        res = m.recall("Fattura Alpha", k=3, log=True)
        elapsed = _t.monotonic() - t0
        _chk(len(res) >= 1, "recall succeeds while external writer holds lock")
        _chk(elapsed < 1.0, f"recall_log did not block for 15s (took {elapsed:.3f}s)")
        _chk(len(m._pending_recall_log) == 1,
             f"recall_log queued pending row (got {len(m._pending_recall_log)})")
        _chk(m.con.execute("SELECT COUNT(*) FROM recall_log").fetchone()[0] == 0,
             "recall_log table empty while lock held")
        ext.rollback()
        ext.close()
        ext = None
        m.flush_access()
        _chk(len(m._pending_recall_log) == 0, "flush_access drained _pending_recall_log")
        _chk(m.con.execute("SELECT COUNT(*) FROM recall_log").fetchone()[0] == 1,
             "flush_access persisted queued recall_log row")

        # Default STATE_MAX_FACTS=15 truncation vs explicit max_facts=20
        for i in range(18):
            m.assert_fact(f"EntitaTest{i:02d}", "NOTE", f"valore_{i}",
                          agent="codex", source_episode_id=ep)
        s_def = m.render_state()
        s_exp = m.render_state(max_facts=20)
        c_def = sum(1 for i in range(18) if f"EntitaTest{i:02d}" in s_def)
        c_exp = sum(1 for i in range(18) if f"EntitaTest{i:02d}" in s_exp)
        _chk(STATE_MAX_FACTS == 15 and c_def == 15,
             f"default render_state caps at STATE_MAX_FACTS=15 (got {c_def})")
        _chk(c_exp == 18,
             f"explicit max_facts=20 returns all 18 facts (got {c_exp})")
    finally:
        if ext is not None:
            try:
                ext.rollback()
                ext.close()
            except Exception:
                pass
        m.close()

    old_log = hlib.LOG
    try:
        log_path = Path(tmp) / "hooks.log"
        rot_path = Path(tmp) / "hooks.log.1"
        hlib.LOG = log_path
        log_path.write_text("x" * 1_100_000, encoding="utf-8")
        hlib.log("rotated-entry")
        _chk(rot_path.exists() and rot_path.stat().st_size >= 1_100_000,
             "hooks log rotated to .1 when >1 MiB")
        _chk(log_path.exists() and "rotated-entry" in log_path.read_text()
             and log_path.stat().st_size < 4096,
             "new hooks.log starts fresh with rotated-entry")
    finally:
        hlib.LOG = old_log


def test_asgi_complete_response(tmp):
    print("[20] LocalBearerAuth completes incomplete streaming ASGI responses:")
    import asyncio
    from local_http_service import LocalBearerAuth

    def _chk(cond, msg):
        global PASS, FAIL
        if cond:
            PASS += 1
        else:
            FAIL += 1
            print(f"  FAIL  {msg}")

    tok = "t" * 32
    scope = {"type": "http", "method": "GET", "path": "/mcp",
             "headers": [(b"authorization", ("Bearer " + tok).encode("ascii"))]}

    async def noop_receive():
        return {"type": "http.disconnect"}

    def _recorder():
        msgs = []

        async def _send(msg):
            msgs.append(msg)

        return msgs, _send

    async def incomplete_stream_app(sc, rec, send):
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"data: ping\n\n", "more_body": True})

    sent_inc, send_inc = _recorder()
    auth_inc = LocalBearerAuth(incomplete_stream_app, tok)
    asyncio.run(auth_inc(scope, noop_receive, send_inc))
    _chk(len(sent_inc) == 3
         and sent_inc[-1] == {"type": "http.response.body", "body": b"", "more_body": False},
         f"terminating more_body=False appended on incomplete stream (got {sent_inc})")

    async def complete_app(sc, rec, send):
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"ok", "more_body": False})

    sent_ok, send_ok = _recorder()
    auth_ok = LocalBearerAuth(complete_app, tok)
    asyncio.run(auth_ok(scope, noop_receive, send_ok))
    _chk(len(sent_ok) == 2,
         f"no duplicate final body frame on normal response (got {len(sent_ok)})")

    bad_scope = {"type": "http", "method": "GET", "path": "/mcp", "headers": []}
    sent_bad, send_bad = _recorder()
    asyncio.run(auth_ok(bad_scope, noop_receive, send_bad))
    _chk(sent_bad and sent_bad[0].get("status") == 401,
         f"unauthenticated request rejected with 401 (got {sent_bad})")


def test_embed_rust_socket(tmp):
    print("\n[21] Pillar 1: shared Unix-socket embed daemon (GATE 2 safe, zero model2vec in Python)")
    import base64
    import hashlib
    import json
    import re as _re
    import socket
    import struct
    import subprocess
    import threading
    import embed as _embed

    sock_path = os.path.join(tmp, "embed.sock")
    dim = _embed.DIM
    stop_ev = threading.Event()
    reqs = []

    def _hash_vec(text: str) -> bytes:
        v = [0.0] * dim
        for tok in _re.findall(r"\w+", (text or "").lower()):
            h = hashlib.blake2b(tok.encode("utf-8"), digest_size=8).digest()
            v[int.from_bytes(h[:4], "little") % dim] += 1.0 if h[4] % 2 == 0 else -1.0
        n = sum(x * x for x in v) ** 0.5 or 1.0
        v = [x / n for x in v]
        return struct.pack(f"<{dim}f", *v)

    srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    srv.bind(sock_path)
    srv.listen(8)
    srv.settimeout(0.2)

    def _serve():
        while not stop_ev.is_set():
            try:
                conn, _ = srv.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            with conn:
                buf = b""
                while b"\n" not in buf:
                    c = conn.recv(65536)
                    if not c:
                        break
                    buf += c
                if not buf:
                    continue
                req = json.loads(buf.decode("utf-8").strip())
                reqs.append(req.get("op"))
                if req.get("op") == "health":
                    resp = {"ok": True, "model": _embed.MODEL_NAME, "dim": dim, "quant": "i8", "pid": 1234}
                elif req.get("op") == "encode":
                    raw = b"".join(_hash_vec(t) for t in req.get("texts", []))
                    resp = {"ok": True, "dim": dim, "n": len(req.get("texts", [])),
                            "vectors_b64": base64.b64encode(raw).decode("ascii")}
                else:
                    resp = {"ok": False, "error": "unknown op"}
                conn.sendall((json.dumps(resp) + "\n").encode("utf-8"))

    th = threading.Thread(target=_serve, daemon=True)
    th.start()
    try:
        root = Path(__file__).resolve().parent
        venv = root / ".venv" / "bin" / "python"
        py = str(venv) if venv.exists() else sys.executable
        snippet = """
import json, os, sys
sys.path.insert(0, ".")
import embed
from core import VivaMem

db = os.environ["TEST_DB"]
st = os.environ["TEST_ST"]
sock = os.environ["TEST_SOCK"]
os.environ.pop("VIVAMEM_EMBED_SOCKET", None)
off_ok, _ = embed.encode_allowed()

os.environ["VIVAMEM_EMBED_SOCKET"] = sock
on_ok, _ = embed.encode_allowed()
cache = embed.model_cache_info()
vecs = embed.encode(["router gateway configuration", "unrelated bakery recipe"])
st_info = embed.status()
np_before_vec = "numpy" in sys.modules
has_vec = embed.storage_backend() == "sqlite-vec"

indexed = sem_hits = top_id = e1 = ready = active = None
if has_vec:
    m = VivaMem(db, st)
    e1 = m.remember("router gateway configuration port forwarding", agent="claude-code", kind="decision")
    m.remember("unrelated bakery recipe croissant butter", agent="claude-code", kind="note")
    idx_rep = embed.index_missing(m)
    res = m.recall("router gateway port", k=3, log=True, caller="t", with_context=False)
    br = json.loads(m.con.execute("SELECT branches FROM recall_log ORDER BY id DESC LIMIT 1").fetchone()[0])
    rd = embed.readiness(m)
    indexed = idx_rep.get("indexed_episodes")
    sem_hits = br.get("semantic", 0)
    top_id = res[0].id if res else None
    ready = rd.get("ready")
    active = rd.get("active")
    m.close()

print(json.dumps({
    "off_ok": off_ok,
    "on_ok": on_ok,
    "cache_ok": bool(cache.get("cached")) and cache.get("backend") == "rust-daemon",
    "vec_n": len(vecs),
    "vec_dim": len(vecs[0]) if vecs else 0,
    "has_vec": has_vec,
    "status_avail": st_info.get("available"),
    "backend": st_info.get("backend"),
    "indexed": indexed,
    "sem_hits": sem_hits,
    "top_id": top_id,
    "e1": e1,
    "ready": ready,
    "active": active,
    "model_loaded": embed.model_loaded(),
    "m2v_imported": "model2vec" in sys.modules,
    "np_imported": np_before_vec,
}))
"""
        env = {**os.environ, "TEST_DB": os.path.join(tmp, "sock.db"),
               "TEST_ST": os.path.join(tmp, "sock.md"), "TEST_SOCK": sock_path}
        env.pop("VIVAMEM_EMBED_FAKE", None)
        env.pop("VIVAMEM_EMBED_ENCODE", None)
        r = subprocess.run([py, "-c", snippet], env=env, capture_output=True, text=True, timeout=60, cwd=str(root))
        d = json.loads(r.stdout.strip().splitlines()[-1]) if r.returncode == 0 else {}
        base_ok = (
            r.returncode == 0 and d.get("off_ok") is False and d.get("on_ok") is True
            and d.get("cache_ok") is True and d.get("vec_n") == 2 and d.get("vec_dim") == dim
            and d.get("model_loaded") is False and d.get("m2v_imported") is False
            and d.get("np_imported") is False
        )
        check("GATE 2 off by default, daemon socket encodes without model2vec/numpy in Python",
              base_ok, f"rc={r.returncode} d={d} err={r.stderr[-300:]}")
        if d.get("has_vec"):
            check("daemon socket enables full sqlite-vec semantic branch",
                  d.get("backend") == "rust-daemon" and d.get("indexed") == 2
                  and d.get("sem_hits", 0) >= 1 and d.get("top_id") == d.get("e1")
                  and d.get("ready") is True and d.get("active") is True, str(d))
        else:
            check("status() cleanly reports missing optional sqlite-vec without crashing",
                  d.get("status_avail") is False, str(d))
        check("mock daemon handled health + encode", "health" in reqs and "encode" in reqs, str(reqs))
    finally:
        stop_ev.set()
        try:
            srv.close()
        except Exception:
            pass

    # Verify graceful fallback when daemon socket disappears
    prev_sock = os.environ.get("VIVAMEM_EMBED_SOCKET")
    prev_enc = os.environ.get("VIVAMEM_EMBED_ENCODE")
    try:
        os.environ["VIVAMEM_EMBED_SOCKET"] = os.path.join(tmp, "dead.sock")
        os.environ.pop("VIVAMEM_EMBED_ENCODE", None)
        _embed._DAEMON_HEALTH_CACHE.clear()
        m2 = fresh(os.path.join(tmp, "fb"))
        m2.remember("router gateway configuration", agent="claude-code", kind="decision")
        check("missing socket does not crash recall", len(m2.recall("router gateway", log=False)) >= 1)
        m2.close()
    finally:
        if prev_sock is None:
            os.environ.pop("VIVAMEM_EMBED_SOCKET", None)
        else:
            os.environ["VIVAMEM_EMBED_SOCKET"] = prev_sock
        if prev_enc is None:
            os.environ.pop("VIVAMEM_EMBED_ENCODE", None)
        else:
            os.environ["VIVAMEM_EMBED_ENCODE"] = prev_enc
        _embed._DAEMON_HEALTH_CACHE.clear()


def test_lessons_fts_recall(tmp):
    print("\n[22] Pillar 2: lessons_fts migration, recall_lessons scoping & memory_recall relevant_lessons")
    import json
    import subprocess

    m = fresh(tmp)
    n_fts = m.con.execute("SELECT COUNT(*) FROM lessons_fts").fetchone()[0]
    check("lessons_fts created cleanly by migration 008", n_fts == 0)
    l_dom = m.add_lesson("Usare valuta EUR e prodotto non tassabile per link checkout export",
                         agent="claude-code", scope="shopify-export")
    l_codex = m.add_lesson("Regola privata codex checkout export non condivisa",
                           agent="codex", scope="codex")
    l_cand = m.add_lesson("Lezione candidata checkout export non promossa",
                          agent="sleep-cycle", scope="global", candidate=True)
    m.add_lesson("Controllare pressione pneumatici rimorchio barca prima del viaggio",
                 agent="claude-code", scope="global")

    got_cc = m.recall_lessons("checkout export valuta EUR", agent="claude-code", limit=3)
    got_ids = [x["id"] for x in got_cc]
    check("domain lesson surfaced by recall_lessons, codex/candidate excluded",
          l_dom in got_ids and l_codex not in got_ids and l_cand not in got_ids,
          str(got_ids))
    got_cx = [x["id"] for x in m.recall_lessons("checkout export", agent="codex", limit=5)]
    check("codex can see its own scoped lesson", l_codex in got_cx, str(got_cx))
    check("unrelated query returns no spurious lessons",
          m.recall_lessons("bigliettoni viaggio Giappone Osaka dicembre", agent="claude-code") == [])

    # Trigger update check
    with m.write():
        m.con.execute("UPDATE lessons SET lesson=? WHERE id=?",
                      ("Nuova regola spedizioni DHL assicurata", l_dom))
    got_upd = [x["id"] for x in m.recall_lessons("spedizioni DHL assicurata", agent="claude-code")]
    check("UPDATE trigger synced lessons_fts", l_dom in got_upd, str(got_upd))
    m.close()

    # Subprocess check of server.memory_recall additive field
    root = Path(__file__).resolve().parent
    venv = root / ".venv" / "bin" / "python"
    py = str(venv) if venv.exists() else sys.executable
    snippet = """
import json, server
server.mem.remember("Configurato link checkout export multivaluta senza tasse", agent="claude-code", kind="decision")
server.mem.add_lesson("Verificare sempre tassazione export prima di emettere link checkout", agent="claude-code", scope="storefront-export")
r1 = json.loads(server.memory_recall("link checkout export", k=3, agent="", kind="", since_days=0, tier="curated", snippet_chars=300, session_id="", order="rank", mode="full", context_any_kind=False))
r2 = json.loads(server.memory_recall("ricetta torta mele forno", k=3, agent="", kind="", since_days=0, tier="curated", snippet_chars=300, session_id="", order="rank", mode="full", context_any_kind=False))
print(json.dumps({"r1_lessons": r1.get("relevant_lessons", []), "r2_has_lessons": "relevant_lessons" in r2}))
"""
    env = {**os.environ, "VIVAMEM_DB": os.path.join(tmp, "srv_les.db"),
           "VIVAMEM_STATE": os.path.join(tmp, "srv_les.md"),
           "VIVAMEM_NAMESPACE": "claude-code"}
    r = subprocess.run([py, "-c", snippet], env=env, capture_output=True, text=True, timeout=60, cwd=str(root))
    d = json.loads(r.stdout.strip().splitlines()[-1]) if r.returncode == 0 else {}
    check("server.memory_recall includes relevant_lessons only when relevant",
          r.returncode == 0 and len(d.get("r1_lessons", [])) == 1 and d.get("r2_has_lessons") is False,
          f"rc={r.returncode} d={d} err={r.stderr[-300:]}")


def test_bulk_archive_separation(tmp):
    print("\n[23] Pillar 3: archive_bulk splits old bulk rows into companion DB safely")
    from unittest.mock import patch
    m = fresh(tmp)
    now = time.time()
    cur_id = m.remember("Decisione curata permanente infrastruttura rete",
                        agent="claude-code", kind="decision", importance=0.9)
    old_ids = []
    with patch("time.time", return_value=now - 15 * 86400):
        for i in range(6):
            eid = m.remember_ex(
                f"[session-dump] Vecchio chunk log alpha-{i} configurazione tunnel " + ("x" * 6000),
                agent="claude-code", kind="event", tags=["session-dump"],
                importance=0.1, tier="bulk", session_id="sess-old-1",
                source_kind=("file" if i == 0 else "transcript"),
            )["episode_id"]
            old_ids.append(eid)
        rep_id = m.remember(
            "[sleep-report] ultimi contatori",
            agent="sleep-cycle", kind="event", tags=["sleep-report"],
            importance=0.3, tier="bulk",
        )
    recent_id = m.remember_ex(
        "[session-dump] Recente chunk log beta config tunnel",
        agent="claude-code", kind="event", tags=["session-dump"],
        importance=0.1, tier="bulk", session_id="sess-new-1", source_kind="transcript"
    )["episode_id"]
    # Referenza attiva su uno dei vecchi bulk: deve restare nel DB caldo!
    fr = m.assert_fact("TunnelNode", "STATO", "attivo", agent="claude-code",
                       source_episode_id=old_ids[0], source_kind="file")
    check("fixture fact created cleanly", fr.get("status") == "created", str(fr))

    rep = m.archive_bulk(older_than_days=7.0, vacuum=True)
    check("archive_bulk moves unreferenced old bulk rows only",
          rep["archived"] == 5 and rep["skipped_referenced"] >= 2
          and Path(m.bulk_db_path).exists()
          and rep["hot_size_kb_after"] < rep["hot_size_kb_before"],
          str(rep))
    check("unlock_delete restored to 0",
          (m.con.execute("SELECT value FROM meta WHERE key='unlock_delete'").fetchone() or ["0"])[0] == "0")
    check("curated, recent bulk, referenced old bulk, and sleep-report stay in hot DB",
          m.con.execute("SELECT COUNT(*) FROM episodes WHERE id=?", (cur_id,)).fetchone()[0] == 1
          and m.con.execute("SELECT COUNT(*) FROM episodes WHERE id=?", (recent_id,)).fetchone()[0] == 1
          and m.con.execute("SELECT COUNT(*) FROM episodes WHERE id=?", (old_ids[0],)).fetchone()[0] == 1
          and m.con.execute("SELECT COUNT(*) FROM episodes WHERE id=?", (rep_id,)).fetchone()[0] == 1)
    check("archived row removed from hot episodes + episodes_bulk_fts",
          m.con.execute("SELECT COUNT(*) FROM episodes WHERE id=?", (old_ids[1],)).fetchone()[0] == 0
          and m.con.execute("SELECT COUNT(*) FROM episodes_bulk_fts WHERE rowid=?", (old_ids[1],)).fetchone()[0] == 0)
    arch_ep = m.get_episode(old_ids[1])
    check("get_episode finds archived bulk episode transparently",
          arch_ep is not None and "alpha-1" in arch_ep["content"])
    tl = m.episode_timeline(old_ids[1], before=1, after=1)
    check("episode_timeline traverses across hot + bulk_archive",
          tl["anchor"]["id"] == old_ids[1] and (len(tl["before"]) + len(tl["after"])) >= 1,
          str(tl))
    res_bulk = m.recall("configurazione tunnel alpha", k=10, tier="bulk",
                        with_context=False, log=False)
    hit_ids = {r.id for r in res_bulk}
    check("recall(tier='bulk') searches both hot and archived chunks",
          old_ids[1] in hit_ids and old_ids[0] in hit_ids, str(hit_ids))
    res_sess = m.recall("tunnel", k=10, tier="bulk", session_id="sess-old-1",
                        with_context=False, log=False)
    check("session_id filter works across bulk_archive",
          old_ids[2] in {r.id for r in res_sess})
    st = m.stats()
    check("stats aggregates hot + archived bulk counts",
          st["episodes_bulk_archived"] == 5 and st["episodes_bulk"] >= 7, str(st))
    next_id = m.remember("Nuovo episodio dopo archival", agent="claude-code", kind="note")
    check("new episode ID strictly greater than max archived ID", next_id > max(old_ids))
    ic_hot = m.con.execute("PRAGMA integrity_check").fetchone()[0]
    ic_arch = m._bulk_con().execute("PRAGMA integrity_check").fetchone()[0]
    check("both hot and archive DBs pass integrity_check", ic_hot == "ok" and ic_arch == "ok")
    m.close()


def main():
    tests = [test_tiering, test_append_only, test_write_gate, test_retroactive,
             test_retract, test_entity_safety, test_merge_reversible,
             test_lessons, test_state_ranking, test_retrieval,
             test_redaction_and_ttl, test_aspect, test_health,
             test_lessons_shown_from_state, test_edges_recall_count,
             test_health_median_age, test_thread_concurrency,
             test_server_atomicity_and_caller, test_perf_regressions,
             test_asgi_complete_response, test_embed_rust_socket,
             test_lessons_fts_recall, test_bulk_archive_separation]
    for fn in tests:
        with tempfile.TemporaryDirectory() as tmp:
            try:
                fn(tmp)
            except Exception as e:
                global FAIL
                FAIL += 1
                import traceback
                print(f"  FAIL  {fn.__name__} ha sollevato: {e}")
                traceback.print_exc()
    print("\n" + "=" * 40)
    print(f"RESULT: {PASS} passed, {FAIL} failed")
    sys.exit(1 if FAIL else 0)


if __name__ == "__main__":
    main()
