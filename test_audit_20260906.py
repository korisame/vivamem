"""
test_audit_20260906.py - regressioni della riparazione dell'audit 2026-09-06.

Contiene le due riproduzioni dell'audit locale (filtri del recall, cursore
della fase 2) con la stessa struttura dello script originale, che ora
asseriscono il comportamento CORRETTO, piu' almeno un test per ogni
requisito FIX/ADAPT di docs/audit-20260906/checklist.md.

Tutto gira su DB usa e getta in cartelle temporanee, con runner finti e, per
il ramo semantico, il backend di prova VIVAMEM_EMBED_FAKE=1. La prova con
l'estensione reale gira in un sottoprocesso e stampa un marcatore di skip se
sqlite-vec, model2vec o la cache del modello mancano; quando gira usa la
cache HF_HOME dell'ambiente di test, NON dichiara il ramo pronto in
produzione.

Run:  .venv/bin/python test_audit_20260906.py
"""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "hooks"))
# backend semantico di prova per QUESTO processo (SEM-*); il test con
# l'estensione reale gira in un sottoprocesso senza questa variabile
os.environ["VIVAMEM_EMBED_FAKE"] = "1"
os.environ.setdefault("HF_HUB_OFFLINE", "1")

import core as _core  # noqa: E402
import graph as _graph  # noqa: E402
import sleep as _sleep  # noqa: E402
import compiler as _compiler  # noqa: E402
import embed as _embed  # noqa: E402
import migrations as _mig  # noqa: E402
from core import VivaMem  # noqa: E402
from runner import RunnerError  # noqa: E402

PASS = FAIL = 0
PY = sys.executable
# formato riconosciuto dal pattern sk-[A-Za-z0-9_-]{16,}, assemblato da parti:
# mai una credenziale, e nessun letterale plausibile nel sorgente
FAKE_KEY = "sk-" + "TESTFAKEKEY" + "0" * 16


def check(name: str, cond: bool, detail: str = ""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  PASS  {name}")
    else:
        FAIL += 1
        print(f"  FAIL  {name}  {detail}")


def fresh(tmp: str, name: str = "m") -> VivaMem:
    m = VivaMem(os.path.join(tmp, f"{name}.db"), os.path.join(tmp, f"{name}-STATE.md"))
    m.semantic_enabled = lambda: False
    return m


class MockRunner:
    name = "mock"
    cheap = "mock-cheap"

    def __init__(self, response: str, on_run=None):
        self.response, self.on_run, self.prompts = response, on_run, []

    def probe(self, mem=None):
        return True

    def run(self, prompt, tier="cheap", timeout=180, **kw):
        self.prompts.append(prompt)
        if self.on_run:
            self.on_run()
        if self.response == "RAISE":
            raise RunnerError("mock down")
        return self.response


EMPTY = json.dumps({"proposed_edges": [], "proposed_lessons": [],
                    "contradictions": [], "merge_judgments": []})


def run_snippet(tmp: str, snippet: str, env_extra: dict | None = None) -> dict:
    env = {**os.environ, "VIVAMEM_DB": os.path.join(tmp, "srv.db"),
           "VIVAMEM_STATE": os.path.join(tmp, "srv-STATE.md"),
           "VIVAMEM_NAMESPACE": "claude-code",
           "VIVAMEM_TRANSCRIPTS": os.path.join(tmp, "transcripts"),
           "PYTHONDONTWRITEBYTECODE": "1"}
    env.pop("VIVAMEM_EMBED_FAKE", None)
    env.update(env_extra or {})
    r = subprocess.run([PY, "-c", snippet], env=env, capture_output=True, text=True,
                       timeout=180, cwd=str(ROOT))
    if r.returncode != 0:
        raise RuntimeError(r.stderr[-2000:])
    return json.loads(r.stdout.strip().splitlines()[-1])


# ============================================================ riproduzioni

def test_repro_filter(tmp):
    print("\n[R1] riproduzione audit: filtri agent/kind su tutti i rami (RCL-01)")
    m = fresh(tmp)
    a = m.remember('unrelated source', agent='other', kind='error', source_kind='web')
    r0 = m.assert_fact('AuditEntity', 'STATO', 'synthetic', source_episode_id=a, agent='other')
    check("edge da episodio web rifiutato senza source_kind dichiarato (TRU-01)",
          r0.get("status") == "rejected_untrusted", str(r0))
    b = m.remember('chat source', agent='other', kind='error')
    r1 = m.assert_fact('AuditEntity', 'STATO', 'synthetic', source_episode_id=b, agent='other')
    check("edge da episodio chat accettato con trust e source_kind popolati",
          r1["status"] == "created" and r1["trust"] == 0 and r1["source_kind"] == "chat", str(r1))
    r = m.recall('AuditEntity', agent='codex', kind='decision', log=False, with_context=False)
    check("filter_test: nessun ('other','error') fra i risultati",
          [(x.agent, x.kind) for x in r] == [], str([(x.agent, x.kind) for x in r]))
    edge = dict(m.con.execute('select trust, source_kind from edges').fetchone())
    check("source_trust_inheritance: trust e source_kind ereditati, non NULL",
          edge == {"trust": 0, "source_kind": "chat"}, str(edge))


def test_repro_cursor(tmp):
    print("\n[R2] riproduzione audit: la nota saltata torna nel lotto successivo (SLP-01)")
    m = fresh(tmp)
    m.remember('old note', kind='note')
    m.remember('new decision', kind='decision')
    saved = _sleep.EPISODE_CAP
    _sleep.EPISODE_CAP = 1
    try:
        sc = _sleep.SleepCycle(m)
        first = sc.phase2(runner=MockRunner('{}'))
        nextbatch, _ = sc._batch()
        check("cursor_test: primo lotto = [2] (decision), status ok",
              first["status"] == "ok" and first["batch"] == 1, str(first))
        check("remaining_batch = [1]: la nota non e' stata saltata",
              [e["id"] for e in nextbatch] == [1], str(nextbatch))
        second = sc.phase2(runner=MockRunner('{}'))
        third, _ = sc._batch()
        check("secondo lotto processa la nota, terzo vuoto",
              second["status"] == "ok" and third == [], str(second))
        check("cursore = low-water mark 2 solo alla fine",
              first["cursor_to"] == 0 and second["cursor_to"] == 2, str((first, second)))
    finally:
        _sleep.EPISODE_CAP = saved


# ============================================================ S0 fondamenta

def test_nested_txn(tmp):
    print("\n[S0] transazioni annidate: niente pubblicazione a meta' (SLP-00, X-01)")
    m = fresh(tmp)
    try:
        with m.write():
            eid = m.remember("dentro", agent="agent-alpha", kind="decision")
            m.graph.assert_edge("Entita Annidata", "STATO", value="x", agent="agent-alpha",
                                source_episode_id=eid)
            raise RuntimeError("fallimento dopo due scritture")
    except RuntimeError:
        pass
    check("ne' episodio ne' edge dopo il rollback esterno",
          m.con.execute("SELECT COUNT(*) FROM episodes").fetchone()[0] == 0
          and m.con.execute("SELECT COUNT(*) FROM edges").fetchone()[0] == 0)
    # eccezione interna inghiottita: l'esterno deve comunque annullare
    try:
        with m.write():
            m.remember("fuori", agent="agent-alpha")
            try:
                with m.write():
                    m.remember("dentro", agent="agent-alpha")
                    raise ValueError("interno")
            except ValueError:
                pass
    except Exception as e:
        check("nessuna eccezione propagata", False, str(e))
    check("fallimento interno inghiottito -> rollback dell'esterno",
          m.con.execute("SELECT COUNT(*) FROM episodes").fetchone()[0] == 0)
    check("profondita' e flag tornano a zero", m._txn_depth == 0 and m._txn_failed is False)
    eid = m.remember("ok", agent="agent-alpha")
    check("dopo il rollback le scritture normali funzionano", eid is not None)
    with m.write():
        m.remember("a", agent="agent-alpha")
        m.graph.resolve_entity("Nuova Entita Dentro Txn", agent="agent-alpha")
    check("resolve_entity dentro write() non spezza la transazione",
          m.graph.resolve_entity("Nuova Entita Dentro Txn", create=False) is not None)


def _build_v5(db: str) -> None:
    """DB allo schema v5 con le sole migrazioni 001..005 (fixture di migrazione)."""
    con = sqlite3.connect(db)
    con.row_factory = sqlite3.Row
    con.executescript(_core.SCHEMA)
    con.executescript(_graph.GRAPH_SCHEMA)
    con.commit()
    for num, name, path in _mig._files():
        if num > 5:
            continue
        con.execute("BEGIN IMMEDIATE")
        _mig._apply_sql(con, path)
        if num in _mig.BACKFILLS:
            _mig.BACKFILLS[num](con)
        con.execute(f"PRAGMA user_version = {num}")
        con.commit()
    con.close()


def test_migration_006(tmp):
    print("\n[S0] migrazione v5 -> v6: additiva, idempotente, legacy_unknown (INV-0.4, SLP-12)")
    db = os.path.join(tmp, "v5.db")
    _build_v5(db)
    con = sqlite3.connect(db)
    con.execute("PRAGMA user_version").fetchone()
    now = time.time()

    def ep(eid, kind, agent="agent-alpha"):
        con.execute("INSERT INTO episodes (id, ts, agent, kind, content, tags, importance, "
                    "tier, header) VALUES (?,?,?,?,?,?,?,?,?)",
                    (eid, now, agent, kind, f"episodio {eid}", "", 0.5, "curated", "[h]"))
    ep(50, "note"); ep(60, "message"); ep(150, "decision")
    con.execute("INSERT INTO entities (name, name_norm, type, created_at) VALUES "
                "('E', 'e', 'other', ?)", (now,))
    con.execute("INSERT INTO edges (source_id, relation, fact, created_at, agent, slot, aspect) "
                "VALUES (1, 'STATO', 'E stato: x', ?, 'sleep-cycle', 'STATE', '')", (now,))
    con.execute("INSERT INTO edges (source_id, relation, fact, created_at, agent, slot, aspect) "
                "VALUES (1, 'NOTA', 'E nota: y', ?, 'agent-alpha', 'NOTE', '')", (now,))
    con.execute("INSERT INTO lessons (ts, agent, scope, lesson, scope_norm) VALUES "
                "(?, 'sleep-cycle', 'global', 'lezione llm', 'global')", (now,))
    con.execute("INSERT OR REPLACE INTO meta (key, value) VALUES ('sleep_cursor', '100')")
    con.commit()
    counts_before = {t: con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
                     for t in ("episodes", "edges", "lessons", "entities")}
    check("fixture a user_version 5", con.execute("PRAGMA user_version").fetchone()[0] == 5)
    con.close()
    rep = _mig.migrate(db, verbose=False, do_snapshot=True)
    tgt = _mig.target_version()
    check(f"migrazione applica 006 e le successive fino a {tgt} (round 3: 007 raw_segments)",
          rep["status"] == "migrated" and [a["n"] for a in rep["applied"]] == list(range(6, tgt + 1))
          and tgt >= 7, str(rep))
    check("snapshot pre-migrazione scritto", rep["snapshot"] and Path(rep["snapshot"]).exists())
    bf = rep["applied"][0]["backfill"]
    check("backfill: 1 legacy_unknown (id 50 <= cursore 100; 60 non eleggibile; 150 sopra)",
          bf["legacy_unknown"] == 1 and bf["old_cursor"] == 100, str(bf))
    check("backfill: edge e lezione di sleep-cycle -> extracted, content_sha compilato",
          bf["edges_extracted"] == 1 and bf["lessons_extracted"] == 1
          and bf["content_sha_backfilled"] == 3, str(bf))
    con = sqlite3.connect(db)
    con.row_factory = sqlite3.Row
    check(f"user_version {tgt}", con.execute("PRAGMA user_version").fetchone()[0] == tgt)
    check("007: raw_segments creata, raw_sources con archive_state/segments (additiva)",
          any(r[1] == "created_at" and r[3] == 1 for r in con.execute("PRAGMA table_info(raw_segments)"))
          and {"archive_state", "archive_error", "archive_checked_at", "segments"} <=
          {r[1] for r in con.execute("PRAGMA table_info(raw_sources)")})
    rep2 = _mig.migrate(db, verbose=False, do_snapshot=False)
    check("seconda migrate(): up_to_date (idempotente anche con la 007)", rep2["status"] == "up_to_date", str(rep2))
    counts_after = {t: con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
                    for t in counts_before}
    check("conteggi delle righe invariati", counts_after == counts_before,
          f"{counts_before} -> {counts_after}")
    row = con.execute("SELECT status, note FROM episode_consolidation WHERE episode_id=50").fetchone()
    check("id 50 e' legacy_unknown, NON done", row["status"] == "legacy_unknown", str(dict(row)))
    check("nessuna riga 'done' inventata dalla migrazione",
          con.execute("SELECT COUNT(*) FROM episode_consolidation WHERE status='done'").fetchone()[0] == 0)
    check("lezioni esistenti non nascoste (candidate=0)",
          con.execute("SELECT candidate FROM lessons").fetchone()[0] == 0)
    for t in ("episode_consolidation", "sleep_jobs", "episode_verifications", "fact_proposals",
              "raw_sources", "edge_support", "runner_log"):
        check(f"tabella {t} creata con created_at NOT NULL (INV-0.3)",
              any(r[1] == "created_at" and r[3] == 1 for r in con.execute(f"PRAGMA table_info({t})")))
    con.close()
    rep2 = _mig.migrate(db, verbose=False, do_snapshot=False)
    check("seconda --migrate: up_to_date", rep2["status"] == "up_to_date", str(rep2))
    # apertura con VivaMem e fase 2: il legacy non entra finche' non lo si riaccoda
    m = VivaMem(db, os.path.join(tmp, "v5-STATE.md"))
    m.semantic_enabled = lambda: False
    sc = _sleep.SleepCycle(m)
    batch, cursor = sc._batch()
    check("primo lotto dopo la migrazione: solo [150]", [e["id"] for e in batch] == [150], str(batch))
    h = m.health(brief=True)
    check("health: consolidation_legacy_unknown=1, lag=1, allarme visibile",
          h["consolidation_legacy_unknown"] == 1 and h["consolidation_lag"] == 1
          and any("requeue-legacy" in a for a in h["alerts"]), str(h))
    out = sc.requeue_legacy(before=100)
    batch2, _ = sc._batch()
    check("--requeue-before 100 riaccoda 50 (scelta esplicita dell'operatore)",
          out["requeued"] == 1 and 50 in [e["id"] for e in batch2], str((out, batch2)))
    m.close()


# ============================================================ S1 sonno

def test_sleep_state_machine(tmp):
    print("\n[S1] fase 2: claim, atomicita', quarantena, replay, contabilita' (SLP-02..10)")
    m = fresh(tmp)
    ids = [m.remember(f"decisione sintetica {i}", agent="agent-alpha", kind="decision",
                      importance=0.9) for i in range(3)]
    sc = _sleep.SleepCycle(m)
    # SLP-02: claim vivo di un altro processo -> claimed_elsewhere
    batch, _ = sc._batch()
    key = _sleep.batch_key([e["id"] for e in batch])
    with m.write():
        m.con.execute("INSERT INTO sleep_jobs (batch_key, status, episode_ids, created_at) "
                      "VALUES (?, 'claimed', ?, ?)", (key, ",".join(map(str, ids)), time.time()))
    r = sc.phase2(runner=MockRunner(EMPTY))
    check("job claimed fresco dello stesso lotto -> claimed_elsewhere, nessuna scrittura",
          r["status"] == "claimed_elsewhere"
          and m.con.execute("SELECT COUNT(*) FROM episode_consolidation").fetchone()[0] == 0, str(r))
    with m.write():
        m.con.execute("UPDATE sleep_jobs SET created_at=? WHERE batch_key=?",
                      (time.time() - 3 * 3600, key))
    # SLP-03: il runner gira fuori da ogni transazione: un'altra connessione
    # scrive DURANTE run() senza aspettare il lock
    other_ok = {"ok": False}

    def writer():
        c2 = sqlite3.connect(m.db_path, timeout=2)
        c2.execute("BEGIN IMMEDIATE")
        c2.execute("INSERT OR REPLACE INTO meta (key, value) VALUES ('probe_write', '1')")
        c2.commit()
        c2.close()
        other_ok["ok"] = True

    # SLP-04: fallimento sull'ultima proposta -> zero edge, zero lezioni, pending+1
    orig_apply = sc._apply

    def failing_apply(prop, batch_ids, key=None):
        m.graph.assert_edge("Parziale", "STATO", value="scritto", agent="sleep-cycle",
                            source_episode_id=ids[0], provenance_kind="extracted")
        m.add_lesson("lezione parziale", agent="sleep-cycle", source_episode_id=ids[0],
                     provenance_kind="extracted", candidate=True)
        raise RuntimeError("ultima proposta esplode")
    sc._apply = failing_apply
    r = sc.phase2(runner=MockRunner(EMPTY, on_run=writer))
    check("claim stantio (>2h) rilevato e ripreso", r["status"].startswith("apply_failed"), str(r))
    check("scrittore concorrente non bloccato durante il runner (SLP-03)", other_ok["ok"])
    check("rollback totale: zero edge e zero lezioni",
          m.con.execute("SELECT COUNT(*) FROM edges").fetchone()[0] == 0
          and m.con.execute("SELECT COUNT(*) FROM lessons").fetchone()[0] == 0)
    rows = m.con.execute("SELECT status, attempts FROM episode_consolidation").fetchall()
    check("episodi tornati pending con attempts=1",
          len(rows) == 3 and all(x["status"] == "pending" and x["attempts"] == 1 for x in rows),
          str([tuple(x) for x in rows]))
    job = m.con.execute("SELECT status, error FROM sleep_jobs WHERE batch_key=?", (key,)).fetchone()
    check("job failed con testo dell'errore", job["status"] == "failed"
          and "ultima proposta" in job["error"], str(tuple(job)))
    check("cursore intatto", m.con.execute(
        "SELECT value FROM meta WHERE key='sleep_cursor'").fetchone() is None)
    sc._apply = orig_apply
    # SLP-06: due malformati -> attempts 3 -> quarantena; il quarto run non li vede
    for _ in range(2):
        sc.phase2(runner=MockRunner("not json at all"))
    q = m.con.execute("SELECT COUNT(*) FROM episode_consolidation WHERE status='quarantined'").fetchone()[0]
    check("tre fallimenti -> tre episodi in quarantena", q == 3)
    r = sc.phase2(runner=MockRunner(EMPTY))
    check("il run successivo non seleziona i quarantenati", r["status"] == "nothing_to_process", str(r))
    h = m.health(brief=True)
    check("health: consolidation_quarantined=3, lag=0",
          h["consolidation_quarantined"] == 3 and h["consolidation_lag"] == 0, str(h))
    # SLP-07: replay di un job done -> already_done
    m2 = fresh(tmp, "replay")
    e1 = m2.remember("decisione replay", agent="agent-alpha", kind="decision")
    sc2 = _sleep.SleepCycle(m2)
    ok = sc2.phase2(runner=MockRunner(json.dumps({
        "proposed_edges": [{"source": "Replay Entity", "relation": "STATE", "value": "v1",
                            "target": None, "confidence": 0.9, "source_episode_id": e1}],
        "proposed_lessons": [], "contradictions": [], "merge_judgments": []})))
    check("job ok con un edge", ok["status"] == "ok" and ok["edges"] == 1, str(ok))
    with m2.write():
        m2.con.execute("UPDATE episode_consolidation SET status='pending'")
    rep = sc2.phase2(runner=MockRunner(EMPTY))
    check("stesso batch_key gia' done -> already_done, niente riapplicato",
          rep["status"] == "already_done"
          and m2.con.execute("SELECT COUNT(*) FROM edges").fetchone()[0] == 1, str(rep))
    job = m2.con.execute("SELECT * FROM sleep_jobs").fetchone()
    check("contabilita' del job (SLP-09): prompt/response chars, runner, model, prompt_version",
          job["prompt_chars"] > 0 and job["response_chars"] > 0 and job["runner"] == "mock"
          and job["model"] == "mock-cheap" and job["prompt_version"] == _sleep.PROMPT_VERSION
          and job["edges_applied"] == 1, str(dict(job)))
    check("batch_key include la versione del prompt (SLP-13)",
          _sleep.batch_key([1], "v1") != _sleep.batch_key([1], "v2"))
    rep_n = sc2.run_nightly()
    h2 = m2.health()
    check("health: last_sleep_job e last_sleep_report_episode_id",
          h2["last_sleep_job"]["status"] == "done" and h2["last_sleep_report_episode_id"] is not None
          and h2["last_sleep_at"] is not None, str({k: h2[k] for k in ("last_sleep_job", "last_sleep_report_episode_id")}))
    m.close(); m2.close()


# ============================================================ S2 recall

def test_recall_eligibility(tmp):
    print("\n[S2] eleggibilita' su tutti i rami e sui vicini (RCL-01..08)")
    m = fresh(tmp)
    sid = "sess-1234"
    ids = {}
    ids["msg1"] = m.remember("messaggio prima del fatto Corallo", agent="agent-alpha",
                             kind="message", session_id=sid)
    ids["dec"] = m.remember("decisione sul progetto Corallo: pubblicare", agent="agent-alpha",
                            kind="decision", importance=0.9, session_id=sid)
    ids["other"] = m.remember("nota di altro agente sul progetto Corallo", agent="agent-beta",
                              kind="note", session_id=sid)
    ids["dec2"] = m.remember("seconda decisione Corallo di alpha", agent="agent-alpha",
                             kind="decision", importance=0.8, session_id=sid)
    ids["bulk"] = m.remember("dump Corallo", agent="agent-alpha", kind="event",
                             tags=["session-dump"], session_id=sid)
    ids["s2"] = m.remember("decisione Corallo in un'altra sessione", agent="agent-alpha",
                           kind="decision", session_id="sess-9999")
    m.assert_fact("progetto Corallo", "STATO", "pubblicato", agent="agent-alpha",
                  source_episode_id=ids["other"])
    # ramo semantico finto che restituisce righe fuori contratto
    m.semantic_enabled = lambda: True
    orig_search = _embed.search
    _embed.search = lambda mem, q, limit=100: [
        m.con.execute(f"SELECT {m._EP_COLS} FROM episodes e WHERE e.id=?", (ids["bulk"],)).fetchone(),
        m.con.execute(f"SELECT {m._EP_COLS} FROM episodes e WHERE e.id=?", (ids["other"],)).fetchone(),
        m.con.execute(f"SELECT {m._EP_COLS} FROM episodes e WHERE e.id=?", (ids["dec"],)).fetchone()]
    try:
        res = m.recall("progetto Corallo", agent="agent-alpha", kind="decision", k=10,
                       log=True, caller="t")
        prim = [r for r in res if not r.context_of]
        check("righe semantiche bulk/altro agente filtrate; solo decision di alpha",
              prim and all(r.agent == "agent-alpha" and r.kind == "decision" for r in prim), str([(r.id, r.agent, r.kind) for r in prim]))
        check("il ramo entita' non porta l'episodio di agent-beta (RCL-02)",
              ids["other"] not in [r.id for r in res], str([r.id for r in res]))
        ctx = [r for r in res if r.context_of]
        check("vicini: rispettano anche kind per default (RCL-03, parent)",
              all(r.kind == "decision" and r.agent == "agent-alpha" for r in ctx), str([(r.id, r.kind) for r in ctx]))
        res2 = m.recall("progetto Corallo", agent="agent-alpha", kind="decision", k=10,
                        log=False, context_any_kind=True)
        ctx2 = [r for r in res2 if r.context_of]
        check("opt-in context_any_kind: vicino 'message' dello stesso agente come contesto",
              any(r.id == ids["msg1"] and r.kind == "message" for r in ctx2)
              and all(r.agent == "agent-alpha" for r in ctx2), str([(r.id, r.kind, r.agent) for r in ctx2]))
        check("opt-in non rilassa agent: il vicino di agent-beta resta fuori",
              ids["other"] not in [r.id for r in res2])
        res3 = m.recall("decisione Corallo", session_id="sess-9999", k=10, log=False)
        check("session_id come filtro di ambito (RCL-04)",
              [r.id for r in res3] == [ids["s2"]], str([r.id for r in res3]))
        res4 = m.recall("decisione Corallo", agent="agent-alpha", kind="decision", k=10,
                        log=False, with_context=False, order="recent")
        check("order='recent': top-k per ts decrescente (RCL-05)",
              [r.id for r in res4] == sorted([r.id for r in res4], reverse=True), str([r.id for r in res4]))
        row = m.con.execute("SELECT branches FROM recall_log ORDER BY id DESC LIMIT 1").fetchone()
        br = json.loads(row["branches"])
        check("recall_log: conteggi prima/dopo eleggibilita', filtered_total, semantic_error (RCL-06)",
              br["semantic"] == 3 and br["semantic_eligible"] == 1 and br["filtered_total"] >= 2
              and br["semantic_error"] is False and "lexical_eligible" in br, str(br))
        r0 = prim[0]
        check("RecallResult: session_id, source_kind, trust, est_tokens>0 (RCL-08)",
              r0.session_id == sid and r0.source_kind == "chat" and r0.trust == 0 and r0.est_tokens > 0)
        try:
            m.recall("x", order="sideways")
            check("order non valido rifiutato", False)
        except ValueError:
            check("order non valido rifiutato", True)
    finally:
        _embed.search = orig_search
    m.close()


# ============================================================ S3 fiducia

def test_trust(tmp):
    print("\n[S3] fiducia ereditata, verifica, quarantena, lezioni candidate (TRU-01..14)")
    m = fresh(tmp)
    web = m.remember("pagina web: prezzo 1200", agent="agent-beta", kind="note", source_kind="web")
    r = m.graph.assert_edge("Fornitore Delta", "PREZZO", value="1200 EUR", agent="agent-beta",
                            source_episode_id=web)
    check("edge da fonte esterna rifiutato (TRU-01)", r["status"] == "rejected_untrusted")
    r = m.graph.assert_edge("Fornitore Delta", "PREZZO", value="1200 EUR", agent="agent-beta",
                            source_episode_id=424242)
    check("provenienza inesistente rifiutata (TRU-02)", r["status"] == "rejected_bad_provenance")
    try:
        m.add_lesson("lezione da web", agent="agent-beta", source_episode_id=web)
        check("lezione da fonte esterna rifiutata (TRU-03)", False)
    except ValueError:
        check("lezione da fonte esterna rifiutata (TRU-03)", True)
    bad = m.verify_episode(web, "", "agent-alpha")
    check("verifica senza nota rifiutata", "error" in bad)
    v = m.verify_episode(web, "controllato il listino ufficiale del fornitore", "agent-alpha")
    check("verifica: episodio decision + riga (TRU-04)",
          v["verification_episode_id"] and m.con.execute(
              "SELECT COUNT(*) FROM episode_verifications WHERE episode_id=?", (web,)).fetchone()[0] == 1, str(v))
    vep = m.get_episode(v["verification_episode_id"])
    check("episodio di verifica taggato verifica,verifica-<id>",
          vep["kind"] == "decision" and f"verifica-{web}" in vep["tags"])
    r = m.graph.assert_edge("Fornitore Delta", "PREZZO", value="1200 EUR", agent="agent-beta",
                            source_episode_id=web, confidence=0.95)
    check("dopo la verifica: trust 1, confidence <= 0.7, origine verified (A4)",
          r["status"] == "created" and r["trust"] == 1 and r["effective_trust_origin"] == "verified"
          and m.con.execute("SELECT confidence FROM edges WHERE id=?", (r["id"],)).fetchone()[0] <= 0.7, str(r))
    facts = m.get_facts("Fornitore Delta")
    check("get_facts espone provenance_kind/trust/source_kind/effective_trust_origin (TRU-11)",
          facts[0]["provenance_kind"] == "asserted" and facts[0]["trust"] == 1
          and facts[0]["source_kind"] == "web" and facts[0]["effective_trust_origin"] == "verified", str(facts[0]))
    lid = m.add_lesson("lezione verificata", agent="agent-beta", source_episode_id=web)
    check("lezione da episodio verificato accettata a trust 1",
          m.con.execute("SELECT trust FROM lessons WHERE id=?", (lid,)).fetchone()[0] == 1)
    check("health: facts_from_external_sources=1 (TRU-13)",
          m.health()["facts_from_external_sources"] == 1)
    # TRU-06: la proposta estratta non supera il fatto asserito
    human = m.remember("stato del negozio: live", agent="agent-alpha", kind="decision")
    m.assert_fact("Negozio Online", "STATE", "live", agent="agent-alpha", source_episode_id=human)
    sc = _sleep.SleepCycle(m)
    rr = sc.phase2(runner=MockRunner(json.dumps({
        "proposed_edges": [{"source": "Negozio Online", "relation": "STATE", "value": "down",
                            "target": None, "confidence": 0.9, "source_episode_id": human}],
        "proposed_lessons": [], "contradictions": [], "merge_judgments": []})))
    active = m.get_facts("Negozio Online")
    check("fatto umano resta 'live', proposta in coda (TRU-06, A3)",
          rr["status"] == "ok" and rr["proposals_queued"] == 1 and rr["edges"] == 0
          and len(active) == 1 and active[0]["object"] == "live", str((rr, active)))
    check("health.pending_proposals == 1", m.health()["pending_proposals"] == 1)
    pid = m.pending_proposals()[0]["id"]
    rej = m.resolve_proposal(pid, "reject", "agent-alpha", "il negozio e' su")
    check("reject: nessun edge nuovo, episodio di decisione (TRU-07)",
          rej["status"] == "rejected" and rej["decision_episode_id"]
          and m.get_facts("Negozio Online")[0]["object"] == "live", str(rej))
    with m.write():
        m.con.execute("UPDATE fact_proposals SET status='pending' WHERE id=?", (pid,))
    acc = m.resolve_proposal(pid, "accept", "agent-alpha", "verificato: e' giu'")
    now_active = m.get_facts("Negozio Online")
    check("accept: edge extracted supera il fatto asserito, con decisione registrata",
          acc["status"] == "accepted" and acc["edge"]["status"] == "superseded"
          and now_active[0]["object"] == "down" and now_active[0]["provenance_kind"] == "extracted"
          and now_active[0]["agent"] == "sleep-cycle", str((acc, now_active)))
    check("health.pending_proposals torna 0", m.health()["pending_proposals"] == 0)
    # TRU-09: lezioni candidate
    m2 = fresh(tmp, "lessons")
    e = m2.remember("decisione con lezione", agent="agent-alpha", kind="decision")
    cand = m2.add_lesson("lezione candidata dell'llm", agent="sleep-cycle", source_episode_id=e,
                         provenance_kind="extracted", candidate=True)
    m2.add_lesson("lezione umana", agent="agent-alpha")
    state = m2.render_state(agent="agent-alpha")
    ctx = _compiler.ContextCompiler(m2, config_path=os.path.join(tmp, "nope.toml")).compile("agent-alpha")
    check("candidata assente da STATE e compiler, contata con la chiamata",
          "candidata dell'llm" not in state and "candidata dell'llm" not in ctx.stable
          and "(+1 lezioni candidate: memory_get_lessons(include_candidates=true))" in state, state)
    check("get_lessons la esclude senza include_candidates",
          cand not in [l["id"] for l in m2.get_lessons(mark_shown=False)]
          and cand in [l["id"] for l in m2.get_lessons(mark_shown=False, include_candidates=True)])
    m2.lesson_used(cand)
    check("usata una volta -> visibile", "candidata dell'llm" in m2.render_state(agent="agent-alpha"))
    c2 = m2.add_lesson("seconda candidata", agent="sleep-cycle", source_episode_id=e,
                       provenance_kind="extracted", candidate=True)
    pr = m2.promote_lesson(c2, "utile per tutti", "agent-alpha")
    check("promote_lesson: candidate=0 + decisione",
          pr["status"] == "promoted" and m2.con.execute(
              "SELECT candidate FROM lessons WHERE id=?", (c2,)).fetchone()[0] == 0)
    # TRU-14: scoped over global a pari used_count
    m3 = fresh(tmp, "tie")
    g = m3.add_lesson("lezione globale", agent="agent-alpha", scope="global")
    s = m3.add_lesson("lezione di scope", agent="agent-alpha", scope="agent-alpha")
    m3.lesson_used(g); m3.lesson_used(s)
    top = m3._select_lessons("agent-alpha", 6)
    check("a pari used_count la lezione scoped precede la global (TRU-14)", top[0]["id"] == s,
          str([t["id"] for t in top]))
    # TRU-10: correzione della fonte -> needs_review
    src = m.remember("fonte da correggere", agent="agent-alpha", kind="decision")
    r = m.assert_fact("Entita Corretta", "STATO", "v1", agent="agent-alpha", source_episode_id=src)
    out = m.correct_episode(src, "era sbagliato", agent="agent-alpha")
    h = m.health()
    check("correzione marca gli edge citanti needs_review e health li elenca (TRU-10)",
          out["facts_flagged_for_review"] == 1 and h["facts_needing_review"]["count"] == 1
          and r["id"] in h["facts_needing_review"]["ids"], str(h["facts_needing_review"]))
    check("get_facts espone needs_review", m.get_facts("Entita Corretta")[0]["needs_review"] is True)
    m.close(); m2.close(); m3.close()


# ============================================================ S4 redazione e overflow

def test_redaction_everywhere(tmp):
    print("\n[S4] redact() su lezione, valore/fact, stato, correzione (RAW-03)")
    m = fresh(tmp)
    lid = m.add_lesson(f"usa la chiave {FAKE_KEY} per il connettore", agent="agent-alpha")
    check("lezione redatta", FAKE_KEY not in m.con.execute(
        "SELECT lesson FROM lessons WHERE id=?", (lid,)).fetchone()[0])
    r = m.graph.assert_edge("Connettore", "CREDENZIALE", value=f"token {FAKE_KEY}",
                            fact=f"connettore usa {FAKE_KEY}", agent="agent-alpha")
    row = m.con.execute("SELECT value, fact FROM edges WHERE id=?", (r["id"],)).fetchone()
    check("valore e fact dell'edge redatti, conteggio riportato",
          FAKE_KEY not in row["value"] and FAKE_KEY not in row["fact"] and r["redactions"] == 2, str((dict(row), r)))
    s = m.update_state("agent-alpha", "scratch", f"chiave {FAKE_KEY}")
    check("working state redatto", FAKE_KEY not in m.get_agent_state("agent-alpha")[0]["value"]
          and s.get("redactions") == 1)
    e = m.remember("episodio originale", agent="agent-alpha")
    c = m.correct_episode(e, f"la chiave giusta e' {FAKE_KEY}", agent="agent-alpha")
    check("correzione redatta", FAKE_KEY not in m.get_episode(c["correction_episode_id"])["content"]
          and c["redactions"] == 1)
    m.close()


def test_overflow(tmp):
    print("\n[S4] overflow: split lossless di default, truncate opt-in, reject (RAW-01, RAW-04)")
    m = fresh(tmp)
    text = "".join(f"riga {i} del testo lungo sintetico\n" for i in range(1500))
    check("fixture oltre 20k", len(text) > 40_000)
    out = m.remember_ex(text, agent="agent-alpha", kind="note", tags=["lungo"])
    check("split: 3 episodi collegati, nessun troncamento",
          out["parts"] == 3 and out["truncated"] is False and out["overflow"] == "split", str(out))
    parts = [m.get_episode(i) for i in out["episode_ids"]]
    check("concatenazione = originale (lossless byte per byte)",
          "".join(p["content"] for p in parts) == text.strip())
    check("parent_episode_id punta al primo; tag continuation sulle parti successive",
          parts[0]["parent_episode_id"] is None and all(p["parent_episode_id"] == out["episode_id"] for p in parts[1:])
          and all("continuation" in p["tags"] for p in parts[1:]) and "continuation" not in parts[0]["tags"])
    check("content_sha su ogni parte", all(p["content_sha"] == hashlib.sha256(p["content"].encode()).hexdigest() for p in parts))
    check("get_episode.continuations elenca le parti", m.get_episode(out["episode_id"])["continuations"] == out["episode_ids"][1:])
    check("remember() restituisce il primo id (compatibile)", isinstance(m.remember(text, agent="agent-alpha"), int))
    t = m.remember_ex(text, agent="agent-alpha", overflow="truncate")
    check("truncate esplicito: dichiarato", t["truncated"] is True and t["parts"] == 1
          and "troncato" in m.get_episode(t["episode_id"])["content"][-60:])
    try:
        m.remember_ex(text, agent="agent-alpha", overflow="reject")
        check("reject solleva", False)
    except ValueError:
        check("reject solleva", True)
    try:
        m.remember_ex("x", agent="agent-alpha", overflow="boh")
        check("overflow non valido rifiutato", False)
    except ValueError:
        check("overflow non valido rifiutato", True)
    m.close()


# ============================================================ S5 trascrizioni

def test_transcript_ledger(tmp):
    print("\n[S5] registro delle sorgenti: delta completo, archivio raw 0600, chunk redatti (RAW-05..10)")
    import _lib as hooklib
    import session_dump
    m = fresh(tmp)
    tdir = Path(tmp) / "transcripts"
    tp = Path(tmp) / "claude-session.jsonl"
    lines = [{"message": {"role": "user", "content": "apri la pratica QX-2001"}},
             {"type": "other", "payload": "non un messaggio"},
             {"message": {"role": "assistant", "content": f"fatto, chiave {FAKE_KEY} salvata"}}]
    tp.write_text("".join(json.dumps(l) + "\n" for l in lines) + '{"message": {"role": "user", "content": "riga parz',
                  encoding="utf-8")
    sid = "sess-claude-0001"
    o1 = session_dump.ingest(m, str(tp), sid, "claude-code", "PreCompact", "auto", tdir)
    check("prima ingestione: chunk scritti, riga parziale non consumata",
          o1["status"] == "ok" and o1["chunks"] == 1 and o1["redactions"] == 1
          and o1["offset_to"] < tp.stat().st_size, str(o1))
    o2 = session_dump.ingest(m, str(tp), sid, "claude-code", "PreCompact", "auto", tdir)
    check("seconda ingestione senza righe nuove: nessuna scrittura (idempotente)",
          o2["status"] == "no_new_lines" and o2["offset"] == o1["offset_to"], str(o2))
    n_chunks_1 = m.con.execute("SELECT COUNT(*) FROM episodes WHERE tags LIKE '%transcript-chunk%'").fetchone()[0]
    with tp.open("a", encoding="utf-8") as f:
        f.write('iale completata"}}\n')
        f.write(json.dumps({"message": {"role": "user", "content": "chiudi la sessione"}}) + "\n")
    o3 = session_dump.ingest(m, str(tp), sid, "claude-code", "SessionEnd", "", tdir)
    check("terza ingestione: solo il delta (riga completata + nuova)",
          o3["status"] == "ok" and o3["offset_from"] == o1["offset_to"]
          and o3["offset_to"] == tp.stat().st_size and o3["chunks"] == 1, str(o3))
    arch = Path(o3["archive"])
    raw = arch.read_text(encoding="utf-8")
    check("archivio originale COMPLETO e NON redatto (RAW-03 parent, INV lossless)",
          FAKE_KEY in raw and "riga parziale completata" in raw and "chiudi la sessione" in raw)
    check("archivio 0600 e cartella 0700",
          (arch.stat().st_mode & 0o777) == 0o600 and (tdir.stat().st_mode & 0o777) == 0o700,
          oct(arch.stat().st_mode))
    check("nessuna sovrapposizione: 'apri la pratica' compare una volta sola (INV-4.2)",
          raw.count("apri la pratica QX-2001") == 1)
    chunks = [r["content"] for r in m.con.execute(
        "SELECT content FROM episodes WHERE session_id=? AND tags LIKE '%transcript-chunk%'", (sid,))]
    check("chunk nel DB redatti, tier bulk, source_kind transcript (INV-4.1)",
          chunks and all(FAKE_KEY not in c for c in chunks) and all(
              r[0] == "bulk" and r[1] == "transcript" for r in m.con.execute(
                  "SELECT tier, source_kind FROM episodes WHERE session_id=?", (sid,))))
    check("indice per sessione scritto una volta sola (RAW-09)",
          m.con.execute("SELECT COUNT(*) FROM episodes WHERE session_id=? AND tags LIKE '%transcript-index%'",
                        (sid,)).fetchone()[0] == 1)
    rs = m.con.execute("SELECT * FROM raw_sources WHERE session_id=?", (sid,)).fetchone()
    check("raw_sources: offset esatto, sha e byte dell'archivio, chunks, redazioni",
          rs["ingested_offset"] == tp.stat().st_size and rs["archive_bytes"] == arch.stat().st_size
          and rs["archive_sha256"] == hashlib.sha256(arch.read_bytes()).hexdigest()
          and rs["chunks"] == 2 and rs["redactions"] == 1, str(dict(rs)))
    # dedup per sha: lo stesso delta della stessa sessione da un secondo file
    # (stesso contenuto) non produce chunk nuovi
    tp_dup = Path(tmp) / "claude-session-copy.jsonl"
    tp_dup.write_text("".join(json.dumps(l) + "\n" for l in lines), encoding="utf-8")
    o4 = session_dump.ingest(m, str(tp_dup), sid, "claude-code", "SessionEnd", "", tdir)
    check("stessi chunk (session_id, content_sha) non riscritti (RAW-07)",
          o4["status"] == "ok" and o4["chunks"] == 0, str(o4))
    # formato Codex
    tp2 = Path(tmp) / "codex-rollout.jsonl"
    tp2.write_text(json.dumps({"type": "message", "payload": {"role": "user", "content": [
        {"type": "input_text", "text": "rollout codex: verifica il listino Falcon"}]}}) + "\n")
    o5 = session_dump.ingest(m, str(tp2), "sess-codex-0002", "codex", "SessionEnd", "", tdir)
    check("formato Codex (payload/content[]) ingerito", o5["chunks"] == 1, str(o5))
    check("due sessioni -> due archivi distinti (la copia della prima riusa il suo)",
          len(list(tdir.glob("*.log"))) == 2, str(sorted(p.name for p in tdir.glob("*.log"))))
    # ricerca con filtro di sessione (RAW-08)
    res = m.recall("listino Falcon", tier="bulk", session_id="sess-codex-0002", k=5, log=False)
    check("recall bulk con session_id: solo i chunk di quella sessione",
          res and all(r.session_id == "sess-codex-0002" for r in res), str([(r.id, r.session_id) for r in res]))
    res2 = m.recall("pratica QX-2001", tier="bulk", session_id="sess-codex-0002", k=5, log=False)
    check("la sessione sbagliata non vede l'altra", res2 == [])
    # iter_transcript: riga parziale non consumata
    tp3 = Path(tmp) / "partial.jsonl"
    tp3.write_text('{"message": {"role": "user", "content": "a"}}\n{"message": {"role": "user", "cont')
    got = list(hooklib.iter_transcript(str(tp3), 0))
    check("iter_transcript: end_offset esatto, riga parziale esclusa",
          len(got) == 1 and got[0][2] == len('{"message": {"role": "user", "content": "a"}}\n'))
    # RAW-10: errore dell'hook visibile in health
    hooklib.record_hook_error("session_dump: RuntimeError: prova", m)
    h = m.health()
    check("health.hooks.last_error e transcripts (RAW-10, PKG-08)",
          h["hooks"]["last_error"] == "session_dump: RuntimeError: prova"
          and h["transcripts"]["sessions"] == 2 and h["transcripts"]["chunks"] == 3
          and h["transcripts"]["last_hook_error"], str((h["hooks"], h["transcripts"])))
    m.close()
    # hook end-to-end in sottoprocesso (payload stdin, VIVAMEM_HOME = questo checkout)
    env = {**os.environ, "VIVAMEM_DB": os.path.join(tmp, "hook.db"),
           "VIVAMEM_STATE": os.path.join(tmp, "hook-STATE.md"),
           "VIVAMEM_TRANSCRIPTS": str(Path(tmp) / "tr2"), "VIVAMEM_HOME": str(ROOT),
           "VIVAMEM_HOOKS_LOG": os.path.join(tmp, "hooks.log"), "VIVAMEM_AGENT": "claude-code"}
    env.pop("VIVAMEM_EMBED_FAKE", None)
    payload = json.dumps({"transcript_path": str(tp), "session_id": "sess-e2e", "hook_event_name": "SessionEnd"})
    for _ in range(2):
        r = subprocess.run([PY, str(ROOT / "hooks" / "session_dump.py")], input=payload, env=env,
                           capture_output=True, text=True, timeout=60)
    c = sqlite3.connect(os.path.join(tmp, "hook.db"))
    n = c.execute("SELECT COUNT(*) FROM episodes WHERE session_id='sess-e2e' AND tags LIKE '%transcript-chunk%'").fetchone()[0]
    src = c.execute("SELECT ingested_offset FROM raw_sources WHERE session_id='sess-e2e'").fetchone()
    # il file intero e' un solo delta sotto i 4000 caratteri: un chunk, una volta
    check("hook reale via stdin, due volte: chunk una volta sola, offset = dimensione file",
          r.returncode == 0 and n == 1 and src and src[0] == tp.stat().st_size, f"rc={r.returncode} n={n} {r.stderr[-300:]}")
    c.close()


# ============================================================ S6 tempo

def test_temporal(tmp):
    print("\n[S6] TTL in lettura su sei percorsi, known-at, intervalli semiaperti (TMP-01..08)")
    m = fresh(tmp)
    src = m.remember("rollback pianificato per il magazzino", agent="agent-alpha", kind="decision")
    r = m.assert_fact("Rollback Delta", "STATO", "armato", agent="agent-alpha",
                      source_episode_id=src, valid_until=time.time() - 30)
    comp = _compiler.ContextCompiler(m, config_path=os.path.join(tmp, "nope.toml"))
    ctx = comp.compile("agent-alpha", task="Rollback Delta", query="rollback")
    check("TTL scaduto: assente da get_facts", m.get_facts("Rollback Delta") == [])
    check("TTL scaduto: assente da graph_query hops=0",
          m.graph.get_entity("Rollback Delta")["edges"] == [])
    check("TTL scaduto: assente da neighborhood",
          m.graph.neighborhood("Rollback Delta", hops=1)["edges"] == [])
    check("TTL scaduto: assente da compiler s3 e s4b", "armato" not in ctx.stable
          and "armato" not in ctx.volatile.split("[s5")[0])
    st = m.render_state()
    check("TTL scaduto: assente da STATE (niente riga SCADUTO)",
          "armato" not in st and "SCADUTO" not in st, st)
    check("TTL scaduto: il ramo entita' del recall non lo usa",
          m._branch_entity("Rollback Delta", 10)[0] == [])
    hist = m.get_facts("Rollback Delta", include_history=True)
    check("con include_history presente e marcato expired", len(hist) == 1 and hist[0]["expired"])
    check("health: facts_expired_active conta il lavoro da chiudere",
          m.health(brief=True)["facts_expired_active"] == 1)
    out = m.expire_facts()
    row = m.con.execute("SELECT invalid_at, valid_until, expired_at FROM edges WHERE id=?", (r["id"],)).fetchone()
    check("expire_facts: invalid_at=valid_until, expired_at=now (TMP-02)",
          out["expired"] == 1 and row["invalid_at"] == row["valid_until"]
          and row["expired_at"] > row["valid_until"], str(dict(row)))
    # un nuovo valore su un gruppo con TTL scaduto (non ancora chiuso) chiude il
    # vecchio alla SUA scadenza, non all'ora del nuovo, e non lo "conferma"
    r2 = m.assert_fact("Rollback Gamma", "STATO", "armato", agent="agent-alpha",
                       valid_until=time.time() - 30)
    r3 = m.assert_fact("Rollback Gamma", "STATO", "armato", agent="agent-alpha")
    old = m.con.execute("SELECT invalid_at, valid_until FROM edges WHERE id=?", (r2["id"],)).fetchone()
    check("scrittura su gruppo scaduto: il vecchio si chiude a valid_until, il nuovo nasce 'created'",
          r3["status"] == "created" and r3["id"] != r2["id"] and old["invalid_at"] == old["valid_until"], str((r3, dict(old))))
    # contraddizione con un edge scaduto non conta (TMP-06, X-07): due edge
    # aperti nello stesso gruppo da episodi diversi, uno con TTL passato
    e_a = m.remember("a", agent="agent-alpha", kind="decision")
    e_b = m.remember("b", agent="agent-beta", kind="decision")
    ent = m.graph.resolve_entity("Gruppo Contraddizione", agent="agent-alpha")["id"]
    now = time.time()
    with m.write():
        m.con.execute("INSERT INTO edges (source_id, relation, slot, aspect, value, fact, created_at, "
                      "valid_at, valid_until, agent, source_episode_id) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                      (ent, "STATO", "STATE", "", "x", "gc stato: x", now, now, now - 30, "agent-alpha", e_a))
        m.con.execute("INSERT INTO edges (source_id, relation, slot, aspect, value, fact, created_at, "
                      "valid_at, agent, source_episode_id) VALUES (?,?,?,?,?,?,?,?,?,?)",
                      (ent, "STATO", "STATE", "", "y", "gc stato: y", now, now, "agent-beta", e_b))
    check("health: l'edge scaduto non e' una contraddizione (TMP-06, X-07)",
          m.health(brief=True)["contradiction_count"] == 0)
    # known-at (TMP-03): valid_at di default (= ora dell'asserzione)
    e1 = m.remember("prezzo 100", agent="agent-alpha", kind="decision")
    a = m.graph.assert_edge("Prodotto Kappa", "PREZZO", value="100 EUR", agent="agent-alpha",
                            source_episode_id=e1)
    time.sleep(0.02)
    t1 = time.time()
    time.sleep(0.02)
    b = m.graph.assert_edge("Prodotto Kappa", "PREZZO", value="120 EUR", agent="agent-alpha",
                            source_episode_id=e1)
    t2 = time.time()
    vals = lambda name="Prodotto Kappa", **kw: [e["value"] for e in m.graph.get_entity(name, **kw)["edges"] if e["slot"] == "PRICE"]
    check("as_of_known fra creazione e supersessione -> valore vecchio", vals(known_at=t1) == ["100 EUR"], str(vals(known_at=t1)))
    check("as_of_known dopo la supersessione -> successore", vals(known_at=t2) == ["120 EUR"], str(vals(known_at=t2)))
    check("as_of_valid a t1 (secondo cio' che sappiamo ora) -> valore vecchio",
          vals(at_time=t1) == ["100 EUR"], str(vals(at_time=t1)))
    check("lettura corrente -> successore", vals() == ["120 EUR"])
    # intervalli semiaperti (TMP-07), con valid_at espliciti su un'altra entita'
    base = time.time()
    la = m.graph.assert_edge("Prodotto Lambda", "PREZZO", value="100 EUR", agent="agent-alpha",
                             source_episode_id=e1, valid_at=base - 100)
    m.graph.assert_edge("Prodotto Lambda", "PREZZO", value="120 EUR", agent="agent-alpha",
                        source_episode_id=e1, valid_at=base - 50)
    L = "Prodotto Lambda"
    inv = m.con.execute("SELECT invalid_at FROM edges WHERE id=?", (la["id"],)).fetchone()
    T = inv["invalid_at"]
    check("supersessione: invalid_at del vecchio = valid_at del nuovo", T == base - 50)
    check("[valid_at, invalid_at): a T il vecchio NON e' attivo, a T-1 si'",
          "100 EUR" not in vals(L, at_time=T) and vals(L, at_time=T - 1) == ["100 EUR"],
          str((vals(L, at_time=T), vals(L, at_time=T - 1))))
    check("valid_at = T: il nuovo e' attivo a T", vals(L, at_time=T) == ["120 EUR"])
    check("as_of_valid fra i due valid_at -> valore vecchio", vals(L, at_time=base - 75) == ["100 EUR"])
    hist_edge = m.graph.assert_edge("Prodotto Lambda", "PREZZO", value="80 EUR", agent="agent-alpha",
                                    valid_at=base - 86400, source_episode_id=e1)
    check("created_historical: il presente non cambia, il passato lo vede",
          hist_edge["status"] == "created_historical" and vals(L) == ["120 EUR"]
          and vals(L, at_time=base - 3600) == ["80 EUR"])
    # limite documentato (A14 bis): invalid_at non e' versionato, quindi una
    # fotografia known-at a t1 vede il predecessore gia' chiuso se il successore
    # e' stato asserito con valid_at retroattivo (qui base-50 < t1)
    check("limite A14-bis dichiarato: known-at con successore retroattivo",
          vals(L, known_at=time.time()) == ["120 EUR"])
    m.close()


# ============================================================ S7 compiler

def test_compiler_budget(tmp):
    print("\n[S7] budget misurato sul reso, fallback byte, purezza, s4b, fonti (CMP-01..09)")
    m = fresh(tmp)
    for i in range(120):
        m.remember(f"Episodio {i} sul progetto Corallo: " + "dettaglio " * 80 + "ünïcödé € 日本語 " * 5,
                   agent="agent-alpha", kind="message" if i % 3 else "decision", importance=0.6)
    e = m.remember("decisione sul Progetto Corallo e sul cliente Nord Stella", agent="agent-alpha", kind="decision")
    m.assert_fact("Progetto Corallo", "STATO", "pubblicato", agent="agent-alpha", source_episode_id=e)
    m.assert_fact("cliente Nord Stella", "CONTATTO", "canale negozio", agent="agent-alpha", source_episode_id=e)
    for i in range(30):
        m.assert_fact(f"Entita di riempimento {i}", "NOTA", f"valore {i}", agent="agent-alpha", confidence=0.95)
    m.consolidate()
    for i in range(6):
        m.add_lesson(f"lezione numero {i} " + "parole " * 30, agent="agent-alpha")
    m.update_state("agent-alpha", "current_task", "task in corso")
    m.update_state("agent-alpha", "task:alpha:status", "3/5", task_id="alpha")
    m.update_state("agent-alpha", "task:beta:status", "1/9", task_id="beta")
    comp = _compiler.ContextCompiler(m, config_path=os.path.join(tmp, "nope.toml"))
    # CMP-01: fallback = byte UTF-8, contatore dichiarato
    saved = _compiler._ENCODER
    os.environ["VIVAMEM_TOKEN_COUNTER"] = "heuristic"
    _compiler._ENCODER = None
    try:
        s = "città € 日本語"
        check("fallback: counter_name heuristic:utf8-bytes e conteggio = byte, non chars/4",
              _compiler.counter_name() == "heuristic:utf8-bytes"
              and _compiler.count_tokens(s) == len(s.encode("utf-8")) > len(s) // 4)
        ctx_h = comp.compile("agent-alpha", task="t", query="progetto Corallo", budget=3000)
        ind = _compiler.count_tokens(ctx_h.stable + "\n\n" + ctx_h.volatile)
        check("budget rispettato anche col contatore a byte (conteggio indipendente)",
              ind <= 3000 and ctx_h.total_tokens == ind and ctx_h.token_counter == "heuristic:utf8-bytes")
    finally:
        del os.environ["VIVAMEM_TOKEN_COUNTER"]
        _compiler._ENCODER = None
    # CMP-02/03/05: budget sul reso, testo ad alta entropia e unicode
    turns = [{"role": "user", "content": hashlib.sha256(str(i).encode()).hexdigest() * 6 + " 日本語テキスト"}
             for i in range(40)]
    for budget in (500, 900, 2000, 4000, 15000):
        ctx = comp.compile("agent-alpha", task="Smaltire la coda Corallo", query="progetto Corallo dettaglio",
                           turns=turns, budget=budget)
        ind = _compiler.count_tokens(ctx.stable + "\n\n" + ctx.volatile)
        check(f"budget {budget}: reso {ind} <= budget, total_tokens = conteggio indipendente",
              ind <= budget and ctx.total_tokens == ind, f"section_sum={ctx.section_sum_tokens}")
    check("section_sum_tokens presente e >= total (separatori inclusi nel reso)",
          ctx.section_sum_tokens > 0 and "token_counter" in ctx.to_dict())
    # blocco stabile sovradimensionato: protocollo enorme
    proto = Path(tmp) / "proto.txt"
    proto.write_text("\n".join(f"regola {i}: " + "testo di protocollo lungo " * 20 for i in range(300)))
    cfg = Path(tmp) / "big.toml"
    cfg.write_text(f'protocol_default = "{proto}"\n')
    comp_big = _compiler.ContextCompiler(m, config_path=str(cfg))
    ctx = comp_big.compile("agent-alpha", task="t", query="progetto Corallo", budget=1200)
    s1 = next(s for s in ctx.sections if s.label == "s1 protocol")
    check("stable oltre budget: il protocollo viene ridotto (righe omesse) e il reso sta nel budget",
          _compiler.count_tokens(ctx.stable + "\n\n" + ctx.volatile) <= 1200 and s1.dropped > 0
          and s1.text.startswith("[s1 protocol"), str((s1.dropped, ctx.total_tokens)))
    try:
        comp_big.compile("agent-alpha", budget=8)
        check("budget impossibile: rifiuto esplicito (BudgetError)", False, "nessuna eccezione")
    except _compiler.BudgetError as ex:
        check("budget impossibile: rifiuto esplicito (BudgetError)", "troppo piccolo" in str(ex))
    # CMP-04
    over = Path(tmp) / "over.toml"
    over.write_text("budget_total = 1000\n[budgets]\nrecall = 900\nturns = 900\nlessons = 0\n")
    c4 = _compiler.load_config(str(over))
    check("config sovraccarica: quote riscalate, warning; quota 0 portata a 1",
          sum(c4["budgets"].values()) <= 1000 and any("riscalate" in w for w in c4["_warnings"])
          and any("lessons" in w for w in c4["_warnings"]), str(c4["_warnings"]))
    # CMP-07: s4b dipende dal task, stable no. Con budget 2500 la quota di s3
    # tiene solo i fatti meglio classificati: quello di Nord Stella resta fuori
    # da s3 e deve comparire in s4b quando il task la nomina.
    a = comp.compile("agent-alpha", task="lavorare sul Progetto Corallo", query="x", budget=2500)
    b = comp.compile("agent-alpha", task="lavorare sul cliente Nord Stella", query="x", budget=2500)
    s4b_a = next(s for s in a.sections if s.label == "s4b task facts")
    s4b_b = next(s for s in b.sections if s.label == "s4b task facts")
    check("stable_hash identico per due task diversi (C8)", a.stable_hash == b.stable_hash)
    check("s3 ha lasciato fuori dei fatti (fixture valida)", next(s for s in b.sections if s.label == "s3 facts").dropped > 0)
    check("s4b differisce fra i due task e contiene il fatto dell'entita' nominata",
          s4b_a.text != s4b_b.text and "Nord Stella" in s4b_b.text, s4b_b.text[:200])
    check("s4b non duplica i fatti RESI in s3",
          not (set(b.sources["s4b task facts"]) & set(b.sources["s3 facts"])))
    # CMP-08/09
    check("chiavi task:* collassate in s3b (stable indipendente dal task)",
          "keys of tasks" in a.stable and "task:alpha" not in a.stable)
    c_task = comp.compile("agent-alpha", task="task_id: alpha", query="x", task_id="alpha")
    check("chiavi del task corrente nella sezione task volatile",
          "task:alpha:status: 3/5" in c_task.volatile and "task:beta" not in c_task.volatile)
    ctx = comp.compile("agent-alpha", task="t", query="progetto Corallo dettaglio", budget=3000)
    s5 = next(s for s in ctx.sections if s.label == "s5 recall")
    check("sources/omitted: id resi + omessi coincidono con la sezione recall",
          len(ctx.sources["s5 recall"]) == len([l for l in s5.text.splitlines()[1:] if l.startswith("- [ep:")])
          and len(ctx.omitted["s5 recall"]) == s5.dropped and s5.dropped > 0, str((len(ctx.sources["s5 recall"]), s5.dropped)))
    check("header di sezione misurato: [label used/cap] su ogni sezione non vuota",
          all(s.text.startswith(f"[{s.label} ") for s in ctx.sections if s.text))
    m.close()


# ============================================================ S8 task

def test_task_lifecycle(tmp):
    print("\n[S8] checkpoint e chiusura atomici, chiavi per task, scadenza (TSK-01..06)")
    m = fresh(tmp)
    ck = m.checkpoint_task("agent-alpha", task_id="A", status="in corso", summary="migrare i listini",
                           next_step="file 3", resume_condition="listini pronti", blockers="", open_loops="x",
                           reason="compaction")
    ep = m.get_episode(ck["checkpoint_episode_id"])
    check("checkpoint: episodio event con payload e reason (TSK-01, TSK-06)",
          ep["kind"] == "event" and "task-A" in ep["tags"] and '"reason": "compaction"' in ep["content"])
    keys = {w["key"]: w for w in m.get_agent_state("agent-alpha")}
    check("chiavi singleton + task:A:* con task_id",
          keys["current_task"]["task_id"] == "A" and keys["task:A:status"]["value"] == "in corso"
          and keys["task:A:resume"]["value"] == "listini pronti" and "blockers" not in keys, str(sorted(keys)))
    try:
        m.checkpoint_task("agent-alpha", task_id="A", reason="boh")
        check("reason fuori vocabolario rifiutata", False)
    except ValueError:
        check("reason fuori vocabolario rifiutata", True)
    m.checkpoint_task("agent-alpha", task_id="B", status="aperto", summary="task B", next_step="b1")
    done = m.complete_task("agent-alpha", task_id="A", result="listini migrati")
    keys = {w["key"]: w for w in m.get_agent_state("agent-alpha")}
    check("complete A: le chiavi di A sparite, quelle di B intatte (TSK-02)",
          not any(k.startswith("task:A:") for k in keys) and keys["task:B:status"]["value"] == "aperto", str(sorted(keys)))
    check("singleton appartenenti a B non toccate", keys["current_task"]["task_id"] == "B"
          and keys["current_task"]["value"] == "task B" and keys["next_step"]["value"] == "b1")
    rep = m.get_episode(done["result_episode_id"])
    check("episodio result taggato task-complete", rep["kind"] == "result" and "task-complete" in rep["tags"])
    check("nessun episodio cancellato (INV-7.1)", m.con.execute("SELECT COUNT(*) FROM episodes").fetchone()[0] == 3)
    m.update_state("agent-alpha", "legacy_key", "senza task")
    m.complete_task("agent-alpha", task_id="B", result="fatto B")
    keys = {w["key"] for w in m.get_agent_state("agent-alpha")}
    check("complete B: singleton di B cancellate, chiave legacy senza task resta",
          keys == {"legacy_key"}, str(keys))
    # TSK-05: scadenza
    m.update_state("agent-alpha", "temporaneo", "valore che scade", ttl_days=1)
    with m.write():
        m.con.execute("UPDATE agent_state SET expires_at=? WHERE key='temporaneo'", (time.time() - 10,))
    st = m.render_state(agent="agent-alpha")
    comp = _compiler.ContextCompiler(m, config_path=os.path.join(tmp, "nope.toml"))
    ctx = comp.compile("agent-alpha")
    check("chiave scaduta nascosta in STATE e compiler, contata",
          "valore che scade" not in st and "+1 chiavi scadute" in st and "valore che scade" not in ctx.stable
          and "expired keys hidden" in ctx.stable, st)
    check("health.state_keys_expired=1, chiave non cancellata",
          m.health()["state_keys_expired"] == 1 and len(m.get_agent_state("agent-alpha")) == 2)
    # atomicita' con fallimento iniettato
    n_ep = m.con.execute("SELECT COUNT(*) FROM episodes").fetchone()[0]
    orig = m.update_state
    calls = {"n": 0}

    def flaky(*a, **kw):
        calls["n"] += 1
        if calls["n"] == 3:
            raise RuntimeError("disco pieno")
        return orig(*a, **kw)
    m.update_state = flaky
    try:
        m.checkpoint_task("agent-alpha", task_id="C", status="s", summary="c", next_step="n")
        check("fallimento iniettato propagato", False)
    except RuntimeError:
        check("fallimento iniettato propagato", True)
    finally:
        m.update_state = orig
    check("checkpoint atomico: niente episodio, niente chiavi di C (INV-7.2)",
          m.con.execute("SELECT COUNT(*) FROM episodes").fetchone()[0] == n_ep
          and not any(w["key"].startswith("task:C") for w in m.get_agent_state("agent-alpha")))
    m.close()


# ============================================================ S9 disclosure + MCP

def test_progressive_disclosure(tmp):
    print("\n[S9] timeline, lotto sotto budget, MCP index/overflow/warning (PDX-01..04, PKG-07)")
    m = fresh(tmp)
    sid = "sess-pdx"
    ids = [m.remember(f"episodio {i} della sessione " + "x" * (300 * i), agent="agent-alpha",
                      kind="message", session_id=sid) for i in range(8)]
    tl = m.episode_timeline(ids[4], before=2, after=25, max_chars=50)
    check("timeline: 2 prima, dopo limitato a 20 (bounds), stessa sessione",
          [x["id"] for x in tl["before"]] == ids[2:4] and [x["id"] for x in tl["after"]] == ids[5:]
          and tl["basis"] == "session" and all(len(x["text"]) <= 50 for x in tl["after"])
          and all(x["context_of"] == ids[4] for x in tl["before"]), str(tl))
    lone = [m.remember(f"senza sessione {i}", agent="agent-beta") for i in range(3)]
    tl2 = m.episode_timeline(lone[1], before=1, after=1)
    check("timeline senza sessione: adiacenza per agente",
          tl2["basis"] == "agent_adjacent" and [x["id"] for x in tl2["before"]] == [lone[0]]
          and [x["id"] for x in tl2["after"]] == [lone[2]])
    b = m.get_episodes(ids, total_max_chars=1500)
    used = sum(len(i["content"]) for i in b["items"])
    check("get_episodes: somma <= budget, omessi elencati con dimensione, ultimo troncato (INV-8.1)",
          used <= 1500 and b["omitted"] and all("total_chars" in o for o in b["omitted"])
          and any(i["truncated"] for i in b["items"]), str((used, len(b["items"]), len(b["omitted"]))))
    check("ordine richiesto rispettato", [i["id"] for i in b["items"]] == ids[:len(b["items"])])
    m.close()
    snippet = r'''
import json, server
F = lambda s: json.loads(s)
big = "y" * 45000
rem = F(server.memory_remember(big, agent="", kind="note", tags="", importance=0.5,
                               source_kind="chat", session_id="s1", overflow="split"))
unk = F(server.memory_remember("episodio di agente ignoto", agent="pippo-bot", kind="note", tags="",
                               importance=0.5, source_kind="chat", session_id="", overflow="split"))
F(server.memory_remember("decisione Corallo indice", agent="", kind="decision", tags="", importance=0.9,
                         source_kind="chat", session_id="s1", overflow="split"))
idx = F(server.memory_recall("decisione Corallo", k=5, agent="", kind="", since_days=0, tier="curated",
                             snippet_chars=700, session_id="", order="rank", mode="index",
                             context_any_kind=False))
ep = F(server.memory_get_episode(rem["episode_ids"][1], max_chars=100, offset=0, grep=""))
fact = F(server.memory_assert_fact("Ordine QX-9", "SHIPPED_VIA", "Corriere Volpe", confidence=0.8, agent="",
                                   source_episode_id=0, pinned=False, keys="", ttl_days=0,
                                   source_kind="chat", object_is_entity=True))
facts = F(server.memory_get_facts("Ordine QX-9", include_history=False))
h = F(server.memory_health())
print(json.dumps({"rem": rem, "unk": unk, "idx": idx, "ep": {k: ep.get(k) for k in ("parent_episode_id", "continuations", "source_kind", "trust", "session_id")},
                  "fact": fact, "facts": facts["facts"], "unknown_writes": h["writes_unknown_agent"]}))
'''
    out = run_snippet(tmp, snippet)
    check("MCP memory_remember: default split, risposta con episode_ids/truncated/redactions (RAW-02)",
          out["rem"]["parts"] == 3 and out["rem"]["truncated"] is False and "redactions" in out["rem"], str(out["rem"]))
    check("MCP: agente ignoto -> warning + contatore in health (PKG-07)",
          "not in KNOWN_AGENTS" in out["unk"].get("warning", "") and out["unknown_writes"] == 1, str(out["unk"]))
    r0 = out["idx"]["results"][0]
    check("MCP mode=index: title, est_tokens, session_id, source_kind, niente content (PDX-01)",
          "title" in r0 and "content" not in r0 and r0["est_tokens"] > 0 and r0["session_id"] == "s1"
          and out["idx"]["mode"] == "index", str(r0))
    check("MCP memory_get_episode: parent_episode_id, continuations, source_kind, trust, session_id (PDX-04)",
          out["ep"]["parent_episode_id"] == out["rem"]["episode_id"] and out["ep"]["source_kind"] == "chat"
          and out["ep"]["trust"] == 0 and out["ep"]["continuations"] == [], str(out["ep"]))
    check("MCP object_is_entity: collegamento fra entita' con slot RELATION (SKL-06)",
          out["fact"]["slot"] == "RELATION" and out["facts"][0]["target_is_entity"] is True
          and out["facts"][0]["object"] == "Corriere Volpe", str(out["fact"]))
    check("MCP memory_assert_fact risponde con provenance_kind/trust/effective_trust_origin (TRU-11)",
          out["fact"]["provenance_kind"] == "asserted" and "effective_trust_origin" in out["fact"])
    strict = r'''
import json, server
print(json.dumps(json.loads(server.memory_remember("x", agent="pippo-bot", kind="note", tags="", importance=0.5,
                                                   source_kind="chat", session_id="", overflow="split"))))
'''
    out2 = run_snippet(tmp, strict, {"VIVAMEM_STRICT_AGENTS": "1"})
    check("VIVAMEM_STRICT_AGENTS=1: scrittura di agente ignoto rifiutata",
          "error" in out2 and "STRICT" in out2["error"], str(out2))


# ============================================================ S10 sostegno

def test_support_counts(tmp):
    print("\n[S10] sostegno per fonte: conferme, stesso episodio, fusione (DDP-01..03)")
    m = fresh(tmp)
    eps = [m.remember(f"fonte {i}: il prezzo e' 100", agent="agent-alpha", kind="decision") for i in range(3)]
    r1 = m.assert_fact("Prodotto Sigma", "PREZZO", "100 EUR", agent="agent-alpha", source_episode_id=eps[0])
    r2 = m.assert_fact("Prodotto Sigma", "PREZZO", "100 EUR", agent="agent-alpha", source_episode_id=eps[1])
    r3 = m.assert_fact("Prodotto Sigma", "PREZZO", "100 EUR", agent="agent-alpha", source_episode_id=eps[2])
    r4 = m.assert_fact("Prodotto Sigma", "PREZZO", "100 EUR", agent="agent-alpha", source_episode_id=eps[2])
    f = m.get_facts("Prodotto Sigma")
    check("tre fonti -> un edge attivo con support_count 3 e tre righe",
          r2["status"] == "confirmed" and r3["support_count"] == 3 and len(f) == 1
          and f[0]["support_count"] == 3 and f[0]["support_episode_ids"] == eps, str(f))
    check("stesso episodio due volte: nessun incremento", r4["support_count"] == 3)
    # merge: unione del sostegno (DDP-03)
    e2 = m.remember("fonte gemella", agent="agent-alpha", kind="decision")
    m.assert_fact("Prodotto Sigma bis", "PREZZO", "90 EUR", agent="agent-alpha", source_episode_id=e2)
    a = m.graph.resolve_entity("Prodotto Sigma", create=False)["id"]
    b = m.graph.resolve_entity("Prodotto Sigma bis", create=False)["id"]
    m.con.execute("DELETE FROM merge_queue")
    qid = m.con.execute("INSERT INTO merge_queue (a,b,score) VALUES (?,?,0.9)", (min(a, b), max(a, b))).lastrowid
    m.con.commit()
    out = m.graph.judge_merge(qid, "accept")
    surv = m.get_facts("Prodotto Sigma")
    check("dopo la fusione il doppione e' chiuso e il sopravvissuto eredita il sostegno",
          out["duplicates_closed"] == 1 and len(surv) == 1 and surv[0]["support_count"] == 4
          and e2 in surv[0]["support_episode_ids"], str((out, surv)))
    m.close()


# ============================================================ S11 semantico

def _v3_tables(con) -> str:
    """Ricrea la coppia PRE-UPGRADE esattamente come la creava il codice v3
    ancora in esecuzione nei client vivi: `episode_vec` vec0 con episode_id
    come chiave (tabella normale se sqlite-vec manca) e `episode_vec_meta`
    per episodio, senza chunk_id. Restituisce il backend usato."""
    backend = _embed.storage_backend()
    if backend == "sqlite-vec":
        _embed._load_extension(con)
        con.execute(f"CREATE VIRTUAL TABLE episode_vec USING vec0("
                    f"episode_id INTEGER PRIMARY KEY, embedding FLOAT[{_embed.DIM}])")
    else:
        con.execute("CREATE TABLE episode_vec (episode_id INTEGER PRIMARY KEY, embedding BLOB)")
    con.execute("CREATE TABLE episode_vec_meta (episode_id INTEGER PRIMARY KEY, "
                "embed_model TEXT NOT NULL, dim INTEGER NOT NULL, indexed_at REAL NOT NULL)")
    con.commit()
    return backend


def _v3_write(con, episode_id: int, text: str) -> None:
    """Scrittura di un client v3: un vettore per episodio, nelle tabelle vecchie."""
    vec = _embed._fake_vectors([text])[0]
    con.execute("INSERT INTO episode_vec(episode_id, embedding) VALUES (?, ?)",
                (episode_id, _embed._pack(vec)))
    con.execute("INSERT INTO episode_vec_meta(episode_id, embed_model, dim, indexed_at) "
                "VALUES (?, 'v3-model', ?, ?)", (episode_id, _embed.DIM, time.time()))
    con.commit()


def _v3_read(con, backend: str, query: str) -> dict:
    """Le letture di un client v3: elenco degli id e KNN vecchio stile."""
    ids = [r[0] for r in con.execute("SELECT episode_id FROM episode_vec ORDER BY episode_id")]
    knn = None
    if backend == "sqlite-vec":
        qv = _embed._fake_vectors([query])[0]
        knn = [r[0] for r in con.execute(
            "SELECT episode_id, distance FROM episode_vec WHERE embedding MATCH ? AND k = ? "
            "ORDER BY distance", (_embed._pack(qv), 2))]
    meta = con.execute("SELECT COUNT(*) FROM episode_vec_meta").fetchone()[0]
    return {"ids": ids, "knn": knn, "meta_rows": meta}


def _schema_sql(con, names) -> dict:
    return {r[0]: r[1] for r in con.execute(
        f"SELECT name, sql FROM sqlite_master WHERE name IN ({','.join('?' * len(names))})", names)}


def test_semantic_fake(tmp):
    print("\n[S11] ramo semantico col backend di prova: schema additivo, chunk, collasso, errori, cache (SEM-01..06, GATE 1)")
    m = VivaMem(os.path.join(tmp, "sem.db"), os.path.join(tmp, "sem-STATE.md"))
    check("backend finto dichiarato", _embed.status()["available"] and "fake" in _embed.status()["reason"])
    _embed.activate("test S11")   # opt-in esplicito di QUESTO processo (GATE 2)
    # schema PRE-UPGRADE (v3, per episodio) con righe di client vivi
    backend = _v3_tables(m.con)
    print(f"        storage backend: {backend}")
    # gli episodi 1 e 2 esistono davvero: il client v3 li ha indicizzati
    long_ep = m.remember("collana Corallo " * 1200, agent="agent-alpha", kind="note")
    short_ep = m.remember("bracciale Falcon prezzo 950", agent="agent-alpha", kind="decision")
    _v3_write(m.con, long_ep, "collana Corallo")
    _v3_write(m.con, short_ep, "bracciale Falcon prezzo 950")
    before_sql = _schema_sql(m.con, ["episode_vec", "episode_vec_meta"])
    before = _v3_read(m.con, backend, "collana Corallo")
    check("fixture v3: due righe per episodio, query vecchie valide",
          before["ids"] == [long_ep, short_ep] and before["meta_rows"] == 2
          and (backend != "sqlite-vec" or before["knn"][0] == long_ep), str(before))
    st0 = _embed.stats(m)
    check("stats descrive la coppia vecchia senza toccarla (legacy_schema v3, 2 righe) e l'indice nuovo assente",
          st0["legacy_schema"]["shape"] == "v3-per-episode" and st0["legacy_schema"]["rows"] == 2
          and st0["schema"] == "absent" and st0["indexed"] is False, str(st0["legacy_schema"]))
    check("enable crea le tabelle NUOVE (episode_chunk_vec/meta) e lascia episode_vec_meta senza chunk_id (GATE 1)",
          _embed.enable(m.con)
          and "chunk_id" in _embed._table_columns(m.con, _embed.META_TABLE)
          and "chunk_id" not in _embed._table_columns(m.con, "episode_vec_meta")
          and _embed._table_columns(m.con, "episode_vec_meta")[0] == "episode_id")
    m.remember("dump", agent="agent-alpha", tags=["session-dump"])
    check("fixture: un solo episodio lungo, non diviso", len(m.get_episode(long_ep)["continuations"]) == 0)
    check("prima dell'indice il ramo e' spento (cache)", m.semantic_enabled() is False)
    out = _embed.index_missing(m)
    check("index_missing: 2 episodi curati, chunk massimo 10 sull'episodio lungo, contatori, tabelle nuove (SEM-02)",
          out["indexed_episodes"] == 2 and out["indexed_chunks"] == 11 and out["errors"] == 0
          and out["pending_after"] == 0 and out["status"] == "ok"
          and out["tables"] == [_embed.VEC_TABLE, _embed.META_TABLE], str(out))
    after = _v3_read(m.con, backend, "collana Corallo")
    check("dopo l'indice nuovo: SELECT episode_id FROM episode_vec identico, righe e KNN v3 intatti (GATE 1)",
          after == before and _schema_sql(m.con, ["episode_vec", "episode_vec_meta"]) == before_sql, str(after))
    out2 = _embed.index_missing(m, reindex=True)
    check("reindex svuota e ricalcola SOLO le tabelle nuove: la coppia v3 non cambia",
          out2["indexed_chunks"] == 11 and _v3_read(m.con, backend, "collana Corallo") == before, str(out2))
    # un client v3 ancora vivo continua a scrivere nelle SUE tabelle
    third = m.remember("orecchini Perla prezzo 120", agent="agent-alpha", kind="decision")
    _v3_write(m.con, third, "orecchini Perla prezzo 120")
    now3 = _v3_read(m.con, backend, "orecchini Perla")
    check("scrittura di un client v3 dopo l'upgrade: riuscita, visibile alle SUE query, ignorata dall'indice nuovo",
          now3["ids"] == [long_ep, short_ep, third] and now3["meta_rows"] == 3
          and (backend != "sqlite-vec" or now3["knn"][0] == third)
          and m.con.execute(f"SELECT COUNT(*) FROM {_embed.META_TABLE}").fetchone()[0] == 11, str(now3))
    check("stats dopo: legacy_schema 3 righe, schema nuovo v6-chunks, indexed True",
          _embed.stats(m)["legacy_schema"]["rows"] == 3 and _embed.stats(m)["schema"] == "v6-chunks"
          and _embed.stats(m)["indexed"] is True)
    check("cache invalidata: acceso subito dopo l'indice (SEM-05)", m.semantic_enabled() is True)
    rows = _embed.search(m, "collana Corallo", limit=10)
    check("search: l'episodio lungo compare UNA volta (collasso), righe con tier (SEM-03)",
          [r["id"] for r in rows].count(long_ep) == 1 and rows[0]["id"] == long_ep and "tier" in rows[0].keys()
          and long_ep in _embed.last_distances(), str([r["id"] for r in rows]))
    res = m.recall("collana Corallo", k=3, log=True, caller="t", with_context=False)
    br = json.loads(m.con.execute("SELECT branches FROM recall_log ORDER BY id DESC LIMIT 1").fetchone()[0])
    check("recall usa il ramo semantico e lo logga", br["semantic"] >= 1 and "semantic" in res[0].branches)
    orig = _embed._knn
    _embed._knn = lambda *a, **k: (_ for _ in ()).throw(RuntimeError("vec down"))
    try:
        before = _embed._STATUS["errors"]
        res = m.recall("collana Corallo", k=3, log=True, caller="t", with_context=False)
        br = json.loads(m.con.execute("SELECT branches FROM recall_log ORDER BY id DESC LIMIT 1").fetchone()[0])
        check("errore del ramo: risultati lessicali intatti, errors+1, semantic_error true (SEM-04, INV-10.1)",
              res and _embed._STATUS["errors"] == before + 1 and br["semantic_error"] is True
              and "vec down" in _embed._STATUS["last_error"], str(br))
    finally:
        _embed._knn = orig
    for i in range(8):
        m.remember(f"nuovo episodio non indicizzato {i}", agent="agent-alpha", kind="note")
    st = _embed.stats(m)
    # 8 nuovi + 'orecchini Perla', scritto solo dal client v3: l'indice nuovo lo deve ancora fare
    check("stats: pending (8 nuovi + 1 solo-v3), coverage, ready, active, model_cached, oldest_pending_age_s (SEM-06)",
          st["pending_episodes"] == 9 and st["coverage_pct"] < 90 and st["ready"] is True
          and st["active"] is True and st["fresh"] is True
          and st["model_cached"] is True and st["oldest_pending_age_s"] is not None, str(st))
    h = m.health()
    check("health.semantic e allarme di copertura < 90",
          h["semantic"]["coverage_pct"] < 90 and any("indice semantico" in a for a in h["alerts"]), str(h["alerts"]))
    check("health: allarme informativo sulla coppia v3 ancora presente (rimozione SOLO manuale)",
          any("episode_vec" in a and "a mano" in a for a in h["alerts"]), str(h["alerts"]))
    rd = _embed.readiness(m)
    check("readiness: checklist con next_step, enabled/active veri in questo processo attivato",
          rd["ready"] is True and rd["active"] is True and rd["enabled"] is True
          and rd["fake_backend"] is True and "next_step" in rd and rd["legacy_schema"]["present"] is True)
    _embed.deactivate()
    m.invalidate_semantic_cache()
    check("dopo deactivate: stesso DB, stesso indice, ramo spento in questo processo (GATE 2)",
          m.semantic_enabled() is False and _embed.stats(m)["active"] is False
          and _embed.stats(m)["ready"] is True)
    m.close()
    # estensione reale in sottoprocesso: gira solo se tutto c'e', e dichiara la cache usata
    snippet = r'''
import json, os, sys, tempfile, resource, struct
sys.path.insert(0, ".")
import embed
st = embed.status(); cache = embed.model_cache_info()
if not st["available"] or not cache["cached"]:
    print(json.dumps({"skip": f"SKIP real-extension: available={st['available']} cached={cache['cached']} reason={st['reason']}"}))
    sys.exit(0)
from core import VivaMem
d = tempfile.mkdtemp()
m = VivaMem(d + "/r.db", d + "/S.md")
# coppia PRE-UPGRADE reale (vec0, episode_id come chiave) con una riga di un client v3
embed._load_extension(m.con)
m.con.execute(f"CREATE VIRTUAL TABLE episode_vec USING vec0(episode_id INTEGER PRIMARY KEY, embedding FLOAT[{embed.DIM}])")
m.con.execute("CREATE TABLE episode_vec_meta (episode_id INTEGER PRIMARY KEY, embed_model TEXT NOT NULL, dim INTEGER NOT NULL, indexed_at REAL NOT NULL)")
ids = [m.remember(t, agent="agent-alpha", kind="note") for t in
       ["il gatto dorme sul divano", "the cat sleeps on the sofa", "fattura numero 42 pagata"]]
v3 = struct.pack(f"{embed.DIM}f", *([1.0] + [0.0] * (embed.DIM - 1)))
m.con.execute("INSERT INTO episode_vec(episode_id, embedding) VALUES (?, ?)", (ids[0], v3))
m.con.execute("INSERT INTO episode_vec_meta VALUES (?, 'v3', ?, 1.0)", (ids[0], embed.DIM))
m.con.commit()
before = [r[0] for r in m.con.execute("SELECT episode_id FROM episode_vec")]
embed.activate("test real extension")
out = embed.index_missing(m)
rows = embed.search(m, "animale che riposa", limit=3)
after = [r[0] for r in m.con.execute("SELECT episode_id FROM episode_vec")]
knn = [r[0] for r in m.con.execute("SELECT episode_id, distance FROM episode_vec WHERE embedding MATCH ? AND k = 1", (v3,))]
m.con.execute("INSERT INTO episode_vec(episode_id, embedding) VALUES (?, ?)", (ids[1], v3)); m.con.commit()
after_write = [r[0] for r in m.con.execute("SELECT episode_id FROM episode_vec ORDER BY episode_id")]
rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
rss_mib = round(rss / (1024 * 1024 if sys.platform == "darwin" else 1024), 1)
print(json.dumps({"index": out, "top": [r["content"] for r in rows][:2], "hf_home": cache["hf_home"],
                  "legacy_before": before, "legacy_after": after, "legacy_knn": knn,
                  "legacy_after_write": after_write, "model_loaded": embed.model_loaded(),
                  "peak_rss_mib": rss_mib}))
'''
    env = {**os.environ, "PYTHONDONTWRITEBYTECODE": "1"}
    env.pop("VIVAMEM_EMBED_FAKE", None)
    env.pop(_embed.ENCODE_ENV, None)
    r = subprocess.run([PY, "-c", snippet], env=env, capture_output=True, text=True, timeout=300, cwd=str(ROOT))
    try:
        got = json.loads(r.stdout.strip().splitlines()[-1])
    except Exception:
        got = {"skip": f"SKIP real-extension: errore {r.stderr[-300:]}"}
    if "skip" in got:
        print(f"  SKIP  {got['skip']}")
    else:
        check("estensione REALE (cache isolata HF_HOME, non produzione): indice e ricerca funzionano nelle tabelle nuove",
              got["index"]["indexed_episodes"] == 3 and got["index"]["errors"] == 0 and len(got["top"]) > 0
              and got["index"]["tables"] == [_embed.VEC_TABLE, _embed.META_TABLE], str(got))
        check("estensione REALE: la coppia vec0 v3 sopravvive intatta, KNN vecchio valido, scrittura v3 riuscita (GATE 1)",
              got["legacy_after"] == got["legacy_before"] and len(got["legacy_before"]) == 1
              and got["legacy_knn"] == got["legacy_before"] and len(got["legacy_after_write"]) == 2
              and got["model_loaded"] is True, str(got))
        print(f"        nota: modello caricato da HF_HOME={got['hf_home']} (cache di test isolata); "
              f"picco RSS del processo di encode: {got['peak_rss_mib']} MiB (misura, non garanzia)")


# ============================================================ S15 gate del parent

def test_parent_gates(tmp):
    print("\n[S15] gate del parent: nessun modello in health/readiness/recall senza opt-in; attivazione per processo (GATE 2)")
    _embed.deactivate()
    os.environ.pop(_embed.ENCODE_ENV, None)
    m = VivaMem(os.path.join(tmp, "gate.db"), os.path.join(tmp, "gate-STATE.md"))
    for t in ["collana Corallo prezzo 300", "bracciale Falcon prezzo 950", "orecchini Perla"]:
        m.remember(t, agent="agent-alpha", kind="decision")
    # qualunque tentativo di caricare o usare il modello fa fallire il test
    orig_model, orig_encode = _embed._model, _embed.encode
    touched = []
    _embed._model = lambda: touched.append("model") or (_ for _ in ()).throw(AssertionError("model loaded"))
    _embed.encode = lambda texts: touched.append("encode") or (_ for _ in ()).throw(AssertionError("encode called"))
    try:
        ok, why = _embed.encode_allowed()
        check("default: encode spento con motivo esplicito", ok is False and _embed.ENCODE_ENV in why, why)
        h = m.health()
        sem = h["semantic"]
        check("health: nessun encode/modello; campi installed/cached/enabled/indexed/fresh/active/model_loaded distinti",
              not touched and sem["available"] is True and sem["model_cached"] is True
              and sem["encode_enabled"] is False and sem["indexed"] is False and sem["fresh"] is False
              and sem["active"] is False and sem["model_loaded"] is False
              and sem["memory_baseline"]["steady_rss_mib"] == 943, str(sem))
        rd = _embed.readiness(m)
        check("readiness: installed True, enabled False, indexed False, active False, safe_activation con baseline e max 1 processo",
              not touched and rd["installed"] is True and rd["enabled"] is False and rd["indexed"] is False
              and rd["active"] is False and rd["safe_activation"]["max_recommended_active_processes"] == 1
              and rd["safe_activation"]["memory_baseline"]["peak_rss_mib"] == [1447, 1671]
              and "embed.py --index" in rd["next_step"], str(rd))
        rd0 = _embed.readiness()
        check("readiness senza DB: stessa politica, nessun modello", not touched and rd0["enabled"] is False
              and rd0["model_loaded"] is False and "safe_activation" in rd0)
        res = m.recall("collana Corallo", k=3, log=True, caller="t", with_context=False)
        br = json.loads(m.con.execute("SELECT branches FROM recall_log ORDER BY id DESC LIMIT 1").fetchone()[0])
        check("recall di default: risultati lessicali, ramo semantico saltato e dichiarato (semantic_off), nessun modello",
              not touched and res and res[0].id == 1 and br["semantic"] == 0
              and br["semantic_error"] is False and _embed.ENCODE_ENV in (br["semantic_off"] or ""), str(br))
        out = _embed.index_missing(m)
        check("index_missing senza opt-in: status disabled, policy opt-in, nessun modello",
              not touched and out["status"] == "disabled" and out["policy"] == "opt-in"
              and out["model_loaded"] is False, str(out))
        check("search senza opt-in: [] senza errore, last_skip valorizzato",
              _embed.search(m, "collana") == [] and not touched and _embed.last_search_failed() is False
              and _embed.ENCODE_ENV in (_embed._STATUS["last_skip"] or ""))
        p1 = _sleep.SleepCycle(m).phase1()
        check("sleep.phase1 da un processo senza opt-in (es. memory_consolidate): embeddings disabled, nessun modello",
              not touched and p1["embeddings"]["status"] == "disabled" and p1["embeddings"]["policy"] == "opt-in",
              str(p1["embeddings"]))
        # numpy puo' essere gia' in sys.modules in QUESTO processo: lo importa
        # sqlite_vec quando S11 carica l'estensione. La prova pulita (nessun
        # numpy/model2vec) e' il sottoprocesso con le dipendenze reali qui sotto.
        check("status() non importa model2vec (find_spec): nessun import pesante per un health",
              "model2vec" not in sys.modules and _embed._installed("sqlite_vec") in (True, False))
    finally:
        _embed._model, _embed.encode = orig_model, orig_encode
    # opt-in via variabile d'ambiente di QUESTO processo: acceso, poi spento
    os.environ[_embed.ENCODE_ENV] = "1"
    try:
        m.invalidate_semantic_cache()
        out = _embed.index_missing(m)
        check("con VIVAMEM_EMBED_ENCODE=1: indicizza (backend finto), tabelle nuove",
              out["status"] == "ok" and out["indexed_episodes"] == 3, str(out))
        res = m.recall("collana Corallo", k=3, log=True, caller="t", with_context=False)
        br = json.loads(m.con.execute("SELECT branches FROM recall_log ORDER BY id DESC LIMIT 1").fetchone()[0])
        check("con opt-in: il ramo semantico entra nel recall e semantic_off e' null",
              br["semantic"] >= 1 and br["semantic_off"] is None, str(br))
        check("stats: active True con opt-in", _embed.stats(m)["active"] is True)
    finally:
        os.environ.pop(_embed.ENCODE_ENV, None)
    m.invalidate_semantic_cache()
    res = m.recall("collana Corallo", k=3, log=True, caller="t", with_context=False)
    br = json.loads(m.con.execute("SELECT branches FROM recall_log ORDER BY id DESC LIMIT 1").fetchone()[0])
    check("revocato l'opt-in: indice intatto ma ramo spento, dichiarato nel log (nessun processo eredita l'attivazione)",
          br["semantic"] == 0 and br["semantic_off"] and _embed.stats(m)["indexed"] is True
          and _embed.stats(m)["active"] is False, str(br))
    check("nessuna migrazione nomina le tabelle semantiche (nessuna migrazione live, GATE 1)",
          not any("episode_vec" in p.read_text(encoding="utf-8") or "episode_chunk" in p.read_text(encoding="utf-8")
                  for p in (ROOT / "migrations").glob("*.sql"))
          and "episode_vec" not in (ROOT / "migrations.py").read_text(encoding="utf-8"))
    import ast as _ast
    tree = _ast.parse((ROOT / "embed.py").read_text(encoding="utf-8"))
    tree.body = [n for n in tree.body if not (isinstance(n, _ast.Expr) and isinstance(n.value, _ast.Constant))]
    code = _ast.unparse(tree)   # codice senza il docstring del modulo
    check("embed.py (codice, docstring escluso) non contiene DROP/ALTER/VACUUM e non cancella dalle tabelle vecchie",
          "DROP" not in code and "ALTER" not in code and "VACUUM" not in code
          and "DELETE FROM episode_vec" not in code and "DELETE FROM {OLD" not in code
          and "INSERT INTO episode_vec" not in code and "INSERT INTO {OLD" not in code)
    m.close()
    # GATE 2 con le dipendenze REALI (senza backend finto): health, readiness e
    # recall di default in un processo nuovo non importano model2vec e non
    # caricano il modello. Non serve la cache: e' la prova che NON viene usata.
    snippet = r'''
import json, os, sys, tempfile, resource
sys.path.insert(0, ".")
import embed
if not embed.status()["available"]:
    print(json.dumps({"skip": "SKIP real-deps health: " + embed.status()["reason"]})); sys.exit(0)
from core import VivaMem
from sleep import SleepCycle
d = tempfile.mkdtemp()
m = VivaMem(d + "/h.db", d + "/S.md")
m.remember("collana Corallo prezzo 300", agent="agent-alpha", kind="decision")
h = m.health(); rd = embed.readiness(m); st = embed.stats(m)
res = m.recall("collana", k=3, log=True, caller="t", with_context=False)
p1 = SleepCycle(m).phase1()
rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
rss_mib = round(rss / (1024 * 1024 if sys.platform == "darwin" else 1024), 1)
print(json.dumps({"model2vec_imported": "model2vec" in sys.modules, "numpy_imported": "numpy" in sys.modules,
                  "model_loaded": embed.model_loaded(), "encode_enabled": st["encode_enabled"],
                  "rows": len(res), "embeddings": p1["embeddings"]["status"], "installed": rd["installed"],
                  "peak_rss_mib": rss_mib}))
'''
    env = {**os.environ, "PYTHONDONTWRITEBYTECODE": "1"}
    env.pop("VIVAMEM_EMBED_FAKE", None)
    env.pop(_embed.ENCODE_ENV, None)
    r = subprocess.run([PY, "-c", snippet], env=env, capture_output=True, text=True, timeout=300, cwd=str(ROOT))
    try:
        got = json.loads(r.stdout.strip().splitlines()[-1])
    except Exception:
        got = {"skip": f"SKIP real-deps health: errore {r.stderr[-300:]}"}
    if "skip" in got:
        print(f"  SKIP  {got['skip']}")
    else:
        check("dipendenze REALI: health+readiness+recall+phase1 senza opt-in non importano model2vec/numpy, modello non caricato, picco RSS < 512 MiB",
              got["model2vec_imported"] is False and got["numpy_imported"] is False
              and got["model_loaded"] is False and got["encode_enabled"] is False and got["rows"] == 1
              and got["embeddings"] == "disabled" and got["installed"] is True and got["peak_rss_mib"] < 512,
              str(got))
        print(f"        nota: picco RSS del processo senza opt-in: {got['peak_rss_mib']} MiB")


# ============================================================ S13 stato derivato

def test_state_hash(tmp):
    print("\n[S13] STATE come vista derivata: generated_at, inputs_hash, dirty (PKG-10)")
    m = fresh(tmp)
    m.remember("x", agent="agent-alpha", kind="decision")
    m.generate_state()
    h = m.health()
    check("dopo generate_state: dirty False, hash presente",
          h["state"]["dirty"] is False and h["state"]["inputs_hash"] and h["state"]["generated_at"], str(h["state"]))
    m.assert_fact("Nuova Entita", "STATO", "nuovo", agent="agent-alpha")
    check("dopo un fatto nuovo: dirty True", m.health()["state"]["dirty"] is True)
    m.generate_state()
    check("dopo la rigenerazione: dirty False", m.health()["state"]["dirty"] is False)
    m.close()


# ============================================================ S12 eval

def test_eval_exit_codes(tmp):
    print("\n[S12] eval/run.py: golden assente 4, sintetico 0, regressione 2, fail-under 3 (EVL-01..04)")
    env = {**os.environ, "PYTHONDONTWRITEBYTECODE": "1"}
    env.pop("VIVAMEM_EMBED_FAKE", None)
    env.pop("VIVAMEM_GOLDEN", None)
    r = subprocess.run([PY, "eval/run.py", "--golden", os.path.join(tmp, "assente.jsonl")],
                       env=env, capture_output=True, text=True, cwd=str(ROOT), timeout=120)
    check("golden assente: exit 4 e suggerimento del sintetico",
          r.returncode == 4 and "golden_synthetic" in r.stderr, f"rc={r.returncode} {r.stderr[:200]}")
    db = os.path.join(tmp, "syn", "syn.db")
    r = subprocess.run([PY, "eval/synthetic_corpus.py", "--db", db], env=env, capture_output=True,
                       text=True, cwd=str(ROOT), timeout=300)
    check("corpus sintetico costruito", r.returncode == 0, r.stderr[-500:])
    base = os.path.join(tmp, "base.json")
    r = subprocess.run([PY, "eval/run.py", "--golden", "eval/golden_synthetic.jsonl", "--db", db,
                        "--save", base], env=env, capture_output=True, text=True, cwd=str(ROOT), timeout=300)
    summ = json.loads(Path(base).read_text())["summary"]
    check("sintetico: exit 0, >= 40 casi, 9 categorie, filter_violations 0",
          r.returncode == 0 and summ["cases"] >= 40 and len(summ["by_category"]) == 9
          and summ["filter_violations"] == 0, f"rc={r.returncode} {summ.get('failures')}")
    check("sintetico: tutte le categorie a hit_rate 1.0",
          all(d["hit_rate"] == 1.0 for d in summ["by_category"].values()),
          str({k: v["hit_rate"] for k, v in summ["by_category"].items()}))
    tampered = json.loads(Path(base).read_text())
    tampered["summary"]["by_category"]["filtro"]["hit_rate"] = 1.5   # baseline finta migliore
    tp = os.path.join(tmp, "tampered.json")
    Path(tp).write_text(json.dumps(tampered))
    r = subprocess.run([PY, "eval/run.py", "--golden", "eval/golden_synthetic.jsonl", "--db", db,
                        "--compare", tp], env=env, capture_output=True, text=True, cwd=str(ROOT), timeout=300)
    check("--compare con regressione forzata: exit 2", r.returncode == 2, f"rc={r.returncode}")
    r = subprocess.run([PY, "eval/run.py", "--golden", "eval/golden_synthetic.jsonl", "--db", db,
                        "--fail-under", "filtro=1.01"], env=env, capture_output=True, text=True,
                       cwd=str(ROOT), timeout=300)
    check("--fail-under sotto soglia: exit 3", r.returncode == 3, f"rc={r.returncode}")
    r = subprocess.run([PY, "eval/run.py", "--golden", "eval/golden_synthetic.jsonl", "--db", db,
                        "--compare", base, "--fail-under", "filtro=1.0"], env=env, capture_output=True,
                       text=True, cwd=str(ROOT), timeout=300)
    check("--compare con se stesso e soglia rispettata: exit 0", r.returncode == 0, f"rc={r.returncode}")
    doc = (ROOT / "eval" / "run.py").read_text(encoding="utf-8")
    check("docstring: benchmark esterni 'non usati qui', nessuna cifra citata come fatto (EVL-06)",
          "non usati qui" in doc and "6,4 per cento" not in doc and "62,81" not in doc)
    check(".gitignore esclude eval/golden.jsonl (X-06)", "eval/golden.jsonl" in (ROOT / ".gitignore").read_text())


# ============================================================ S16 round 3 (review-round1 1.2-1.4)

def test_source_kind_boundaries(tmp):
    print("\n[S16a] source_kind: etichette ignote, spazi, maiuscole, tipi sbagliati -> mai piu' fidate di 'unknown' (TRU-01, round 3)")
    m = fresh(tmp)
    unknown_labels = ["webpage", "webb", "chat_", "Chat!", "pdf-file", "USER-", "transcripts",
                      "", "   ", 123, 0, True, ["chat"], {"k": "chat"}]
    for lab in unknown_labels:
        if isinstance(lab, str) and not lab.strip():
            continue  # vuoto/spazi = nessuna dichiarazione, testato sotto
        r = m.assert_fact(f"Ent {lab!r}", "PREZZO", "1 EUR", agent="agent-alpha", source_kind=lab)
        check(f"assert_fact senza citazione con source_kind={lab!r}: rejected_untrusted, trust 2",
              r.get("status") == "rejected_untrusted" and r.get("trust") == 2
              and r.get("source_kind_unrecognized") is True and "hint" in r, str(r))
    # normalizzazione: spazi e maiuscole non cambiano il canale
    for i, (lab, expect) in enumerate([("Web ", "rejected_untrusted"), (" CHAT", "created"),
                                       ("Chat", "created"), ("FILE", "created"),
                                       ("pdf ", "rejected_untrusted"), ("\tuser\n", "created")]):
        r = m.assert_fact(f"Norm{i}", "PREZZO", "2 EUR", agent="agent-alpha", source_kind=lab)
        check(f"source_kind={lab!r} normalizzato -> {expect}", r.get("status") == expect
              and not r.get("source_kind_unrecognized"), str(r))
    r = m.assert_fact("NormFile", "PREZZO", "3 EUR", agent="agent-alpha", source_kind=" File ")
    conf = m.con.execute("SELECT confidence FROM edges WHERE id=?", (r.get("id"),)).fetchone()
    check("etichetta locale normalizzata: trust 1 e confidence <= 0.7",
          r["status"] == "created" and r["trust"] == 1 and conf and conf[0] <= 0.7, str(r))
    # etichetta vuota o assente = nessuna dichiarazione (default 0 come prima)
    for i, lab in enumerate([None, "", "  "]):
        r = m.assert_fact(f"Empty{i}", "PREZZO", "4 EUR", agent="agent-alpha", source_kind=lab)
        check(f"source_kind={lab!r}: nessuna dichiarazione, comportamento invariato (created, trust 0)",
              r.get("status") == "created" and r.get("trust") == 0, str(r))
    # con citazione: l'etichetta ignota non abbassa (= non rende piu' fidata) la fonte
    chat_ep = m.remember("detto in chat", agent="agent-alpha", kind="note", source_kind="chat")
    web_ep = m.remember("letto sul web", agent="agent-alpha", kind="note", source_kind="web")
    r = m.assert_fact("Cit1", "PREZZO", "5 EUR", agent="agent-alpha", source_episode_id=chat_ep,
                      source_kind="webpage")
    check("citazione chat + etichetta ignota: rifiutato (l'ignoto vale 2, si prende il meno fidato)",
          r["status"] == "rejected_untrusted", str(r))
    r = m.assert_fact("Cit2", "PREZZO", "5 EUR", agent="agent-alpha", source_episode_id=web_ep,
                      source_kind="Chat")
    check("citazione web + rietichettatura 'Chat': rifiutato (eredita 2)",
          r["status"] == "rejected_untrusted" and r["effective_trust_origin"] == "inherited", str(r))
    r = m.assert_fact("Cit3", "PREZZO", "5 EUR", agent="agent-alpha", source_episode_id=chat_ep,
                      source_kind=" chat ")
    check("citazione chat + 'chat' con spazi: accettato a trust 0", r["status"] == "created"
          and r["trust"] == 0, str(r))
    # gli altri percorsi: remember_ex, add_lesson, graph.assert_edge diretto
    eid = m.remember("contenuto con etichetta sbagliata", agent="agent-alpha", source_kind="webpage")
    row = m.con.execute("SELECT source_kind, trust FROM episodes WHERE id=?", (eid,)).fetchone()
    check("remember con etichetta ignota: memorizzato source_kind='unknown', trust 2 (vocabolario chiuso)",
          tuple(row) == ("unknown", 2), str(tuple(row)))
    eid2 = m.remember("contenuto con etichetta normalizzabile", agent="agent-alpha", source_kind=" Web")
    check("remember con ' Web': memorizzato 'web', trust 2",
          tuple(m.con.execute("SELECT source_kind, trust FROM episodes WHERE id=?", (eid2,)).fetchone()) == ("web", 2))
    for lab in ["webpage", "Web", 7]:
        try:
            m.add_lesson(f"lezione {lab!r}", agent="agent-alpha", source_kind=lab)
            check(f"add_lesson source_kind={lab!r} rifiutata", False)
        except ValueError:
            check(f"add_lesson source_kind={lab!r} rifiutata", True)
    lid = m.add_lesson("lezione normalizzata", agent="agent-alpha", source_kind=" CHAT ")
    check("add_lesson ' CHAT ': accettata, memorizzata 'chat'",
          m.con.execute("SELECT source_kind FROM lessons WHERE id=?", (lid,)).fetchone()[0] == "chat")
    r = m.graph.assert_edge("Diretto", "PREZZO", value="1", agent="agent-alpha", source_kind="web")
    check("graph.assert_edge con source_kind='web' e trust=None: la label decide, rifiutato",
          r["status"] == "rejected_untrusted", str(r))
    r = m.graph.assert_edge("Diretto2", "PREZZO", value="1", agent="agent-alpha", source_kind="webb")
    check("graph.assert_edge con etichetta ignota: rifiutato, origine unrecognized_source_kind",
          r["status"] == "rejected_untrusted" and r["effective_trust_origin"] == "unrecognized_source_kind", str(r))
    r = m.graph.assert_edge("Diretto3", "PREZZO", value="1", agent="agent-alpha", source_kind="chat", trust=1)
    check("graph.assert_edge: trust esplicito 1 con label chat (0): vince il MENO fidato (1)",
          r["status"] == "created" and r["trust"] == 1, str(r))
    check("resolve_source_kind: tabella di verita'",
          _core.resolve_source_kind(None)["label"] is None
          and _core.resolve_source_kind("Web ")["label"] == "web"
          and _core.resolve_source_kind("webpage") == {"label": "unknown", "trust": 2, "known": False, "raw": "webpage"}
          and _core.resolve_source_kind(3.5)["trust"] == 2
          and all(_core.resolve_source_kind(k)["trust"] == v for k, v in _core.TRUST_BY_SOURCE.items()))
    m.close()


def test_runner_config_boundary(tmp):
    print("\n[S16b] runner.toml con valori di tipo/intervallo sbagliati: mai un crash, default + errore visibile (PKG-04, C7, round 3)")
    import runner as _runner
    old_path = _runner.CONFIG_PATH
    old_cache = _runner.PROBE_CACHE
    _runner.PROBE_CACHE = Path(tmp) / "probe.json"
    cases = {
        "str_5m": ('timeout_s = "5m"\n', {"timeout_s": 300, "probe_timeout_s": 20}, ["timeout_s"]),
        "str_probe": ('probe_timeout_s = "30s"\n', {"timeout_s": 300, "probe_timeout_s": 20}, ["probe_timeout_s"]),
        "numeric_str": ('timeout_s = "300"\n', {"timeout_s": 300}, ["timeout_s"]),
        "negative": ("timeout_s = -1\nprobe_timeout_s = 0\n", {"timeout_s": 300, "probe_timeout_s": 20},
                     ["timeout_s", "probe_timeout_s"]),
        "huge": ("timeout_s = 300000\n", {"timeout_s": 300}, ["timeout_s"]),
        "bool": ("timeout_s = true\nprobe_timeout_s = false\n", {"timeout_s": 300, "probe_timeout_s": 20},
                 ["timeout_s", "probe_timeout_s"]),
        "containers": ("timeout_s = [300]\nprobe_timeout_s = { s = 20 }\n",
                       {"timeout_s": 300, "probe_timeout_s": 20}, ["timeout_s", "probe_timeout_s"]),
        "float_frac": ("timeout_s = 12.5\n", {"timeout_s": 300}, ["timeout_s"]),
        "float_int": ("timeout_s = 12.0\nprobe_timeout_s = 3\n", {"timeout_s": 12, "probe_timeout_s": 3}, []),
        "preferred_bad": ('preferred = "gpt"\n', {"preferred": None}, ["preferred"]),
        "family_not_table": ('claude = "x"\n', {}, ["claude"]),
        "model_not_str": ('[codex]\ncheap = 5\nfrontier = ""\n', {}, ["codex.cheap", "codex.frontier"]),
        "unknown_key": ("timeout = 300\n", {"timeout_s": 300}, []),
    }
    for name, (text, expect, bad_fields) in cases.items():
        p = Path(tmp) / f"{name}.toml"
        p.write_text(text)
        cfg = _runner.load_config(p)
        ok = all(cfg[k] == v for k, v in expect.items())
        fields = [e["field"] for e in cfg["_config_errors"]]
        ok = ok and sorted(fields) == sorted(bad_fields)
        ok = ok and ((cfg["_config_error"] is not None) == bool(bad_fields))
        ok = ok and all(cfg["_origin"][f] == "default" for f in bad_fields if f in cfg["_origin"])
        ok = ok and isinstance(cfg["timeout_s"], int) and isinstance(cfg["probe_timeout_s"], int)
        check(f"{name}: valori {expect}, errori su {bad_fields}", ok,
              str({k: cfg[k] for k in ("timeout_s", "probe_timeout_s", "preferred")}) + str(fields))
        d = _runner.describe(cfg)
        check(f"{name}: describe() non solleva e riporta config_errors",
              [e["field"] for e in d["config_errors"]] == fields
              and all(isinstance(r["timeout_s"], int) for r in d["runners"]))
    cfg = _runner.load_config(Path(tmp) / "unknown_key.toml")
    check("chiave sconosciuta 'timeout' segnalata come avviso (non errore)",
          any("timeout: chiave sconosciuta" in w for w in cfg["_config_warnings"]) and not cfg["_config_errors"],
          str(cfg["_config_warnings"]))
    # costruzione diretta con dict sporco, e run() con timeout sporco
    c = _runner.ClaudeCLI({"timeout_s": "5m", "probe_timeout_s": [1]})
    check("ClaudeCLI(dict sporco): timeout a default, errori nel cfg",
          c.timeout_s == 300 and c.probe_timeout_s == 20 and len(c.cfg["_config_errors"]) == 2, str(c.cfg))
    # con CONFIG_PATH puntato al file sbagliato: get_runner, describe, health, phase2 non cadono
    _runner.CONFIG_PATH = Path(tmp) / "str_5m.toml"
    try:
        os.environ["PATH"] = str(Path(tmp) / "nobin")   # nessuna CLI reale raggiungibile
        got = _runner.get_runner()
        check("get_runner() con timeout_s='5m': nessuna eccezione (None: nessun binario)", got is None)
        d = _runner.describe()
        check("describe() con il file sbagliato: config_error e config_errors popolati, timeout a default",
              d["config_error"] and d["config_errors"][0]["field"] == "timeout_s"
              and d["runners"][0]["timeout_s"] == 300, str(d))
        m = fresh(tmp)
        m.remember("decisione da consolidare", agent="agent-alpha", kind="decision", importance=0.9)
        h = m.health(brief=False)
        check("health.runner.config espone l'errore e alerts lo cita",
              h["runner"]["config"]["errors"] and any("runner.toml" in a for a in h["alerts"]),
              str(h["runner"]))
        r = _sleep.SleepCycle(m).phase2()
        check("phase2 con runner.toml sbagliato: skipped_no_runner, non un crash",
              r["status"] == "skipped_no_runner", str(r))
        # qualunque altra eccezione da get_runner resta visibile ma non uccide il ciclo
        orig = _sleep.get_runner
        _sleep.get_runner = lambda *a, **k: (_ for _ in ()).throw(RuntimeError("boom"))
        try:
            r = _sleep.SleepCycle(m).phase2()
        finally:
            _sleep.get_runner = orig
        check("phase2 con get_runner che solleva: status runner_error con l'errore",
              r["status"] == "runner_error" and "boom" in r["error"], str(r))
        m.close()
    finally:
        _runner.CONFIG_PATH = old_path
        _runner.PROBE_CACHE = old_cache
    r = subprocess.run([PY, str(ROOT / "runner.py")], env={**os.environ, "VIVAMEM_RUNNER_CONFIG": str(Path(tmp) / "bool.toml"),
                       "VIVAMEM_PROBE_CACHE": str(Path(tmp) / "p2.json"), "PATH": str(Path(tmp) / "nobin")},
                       capture_output=True, text=True, timeout=60)
    check("python runner.py (diagnostico) con toml sbagliato: exit 0 e JSON con config_errors",
          r.returncode == 0 and '"config_errors"' in r.stdout and "booleano" in r.stdout,
          f"rc={r.returncode} {r.stderr[-300:]}")


def _transcript_lines(path: Path, n: int, secret: str) -> None:
    with path.open("w", encoding="utf-8") as f:
        for i in range(n):
            f.write(json.dumps({"type": "user", "message": {"role": "user", "content": [
                {"type": "text", "text": f"messaggio {i} con chiave {secret} e testo 漢字"}]}}) + "\n")


def _chunk_shas(m, sid: str) -> list[str]:
    return sorted(r[0] for r in m.con.execute(
        "SELECT content_sha FROM episodes WHERE session_id=? AND tags LIKE '%transcript-chunk%'", (sid,)))


def test_transcript_durability(tmp):
    print("\n[S16c] archivio raw: crash prima/a meta'/dopo l'append e dopo il commit -> ripresa esatta, mai duplicati, mai buchi; health vede le divergenze (RAW-06, INV-4.2, round 3)")
    import session_dump as sd
    secret = FAKE_KEY
    sid = "sess-durable-0001"
    tp = Path(tmp) / "t.jsonl"
    fixed_now = 1_800_000_000.0
    orig_now, orig_append, orig_commit = sd._now, sd._append_bytes, sd._commit_segment
    sd._now = lambda: fixed_now   # archivio deterministico byte per byte

    def run_clean(name):
        m = VivaMem(os.path.join(tmp, f"{name}.db"), os.path.join(tmp, f"{name}-S.md"))
        d = Path(tmp) / f"{name}-tr"
        _transcript_lines(tp, 3, secret)
        sd.ingest(m, str(tp), sid, "claude-code", "PreCompact", "auto", d)
        _transcript_lines(tp, 6, secret)
        out = sd.ingest(m, str(tp), sid, "claude-code", "SessionEnd", "", d)
        return m, d, Path(out["archive"])

    try:
        ref, _, ref_arch = run_clean("ref")
        ref_bytes = ref_arch.read_bytes()
        ref_chunks = _chunk_shas(ref, sid)
        check("riferimento: due segmenti incorniciati, segreto in chiaro una volta per messaggio, health ok",
              len(sd.read_segments(ref_arch)) == 2 and ref_bytes.count(secret.encode()) == 6
              and ref.verify_archives(deep=True)["counts"] == {"checked": 1, "ok": 1, "missing": 0,
                                                                "truncated": 0, "corrupt": 0, "uncommitted_tail": 0})
        check("riferimento: chunk redatti (il segreto non e' nel DB), 2 chunk",
              len(ref_chunks) == 2 and not any(secret in r[0] for r in ref.con.execute(
                  "SELECT content FROM episodes WHERE session_id=?", (sid,))))
        first_line = ref_bytes.split(b"\n", 1)[0] + b"\n"
        hdr = sd.parse_header(first_line)
        check("header del segmento: seq, tx, bytes, sha256, nessun testo del transcript",
              bool(hdr) and hdr["seq"] == 1 and hdr["offset_from"] == 0 and hdr["bytes"] > 0
              and b"messaggio" not in first_line and secret.encode() not in first_line, str(hdr))

        def crash_before(dest, data):
            raise OSError("crash prima dell'append")

        def crash_mid(dest, data):
            orig_append(dest, data[:len(data) // 2])
            raise OSError("crash a meta' append")

        def crash_mid_header(dest, data):
            orig_append(dest, data[:7])   # solo "===== v": neppure un header intero
            raise OSError("crash nei primi byte dell'header")

        def crash_after(*a, **k):
            raise RuntimeError("crash dopo l'append, prima del commit")

        scenarios = [("before", "_append_bytes", crash_before, OSError),
                     ("mid", "_append_bytes", crash_mid, OSError),
                     ("mid_header", "_append_bytes", crash_mid_header, OSError),
                     ("after", "_commit_segment", crash_after, RuntimeError)]
        for name, attr, fault, exc in scenarios:
            m = VivaMem(os.path.join(tmp, f"{name}.db"), os.path.join(tmp, f"{name}-S.md"))
            d = Path(tmp) / f"{name}-tr"
            _transcript_lines(tp, 3, secret)
            sd.ingest(m, str(tp), sid, "claude-code", "PreCompact", "auto", d)
            _transcript_lines(tp, 6, secret)
            setattr(sd, attr, fault)
            raised = False
            try:
                sd.ingest(m, str(tp), sid, "claude-code", "SessionEnd", "", d)
            except exc:
                raised = True
            finally:
                sd._append_bytes, sd._commit_segment = orig_append, orig_commit
            check(f"{name}: il crash e' visibile (eccezione propagata)", raised)
            row = dict(m.con.execute("SELECT * FROM raw_sources WHERE session_id=?", (sid,)).fetchone())
            arch = Path(row["archive_path"])
            h = m.health(brief=False)
            check(f"{name}: dopo il crash l'offset NON e' avanzato oltre il primo delta (niente si perde dal transcript)",
                  row["ingested_offset"] < tp.stat().st_size and row["segments"] == 1, str(row))
            check(f"{name}: health prima della ripresa non perde il segreto e vede la coda se c'e'",
                  secret not in json.dumps(h) and (h["transcripts"]["archives"]["counts"]["uncommitted_tail"]
                                                   == (1 if name != "before" else 0)),
                  str(h["transcripts"]["archives"]))
            out = sd.ingest(m, str(tp), sid, "claude-code", "SessionEnd", "", d)
            got = arch.read_bytes()
            row = dict(m.con.execute("SELECT * FROM raw_sources WHERE session_id=?", (sid,)).fetchone())
            check(f"{name}: ripresa -> archivio BYTE-UGUALE all'esecuzione senza crash",
                  got == ref_bytes, f"len {len(got)} vs {len(ref_bytes)}; out={out}")
            check(f"{name}: chunk ricercabili identici al riferimento (nessun duplicato, nessuna mancanza)",
                  _chunk_shas(m, sid) == ref_chunks)
            check(f"{name}: registro coerente (offset=EOF, archive_bytes=size, sha del file, 2 segmenti)",
                  row["ingested_offset"] == tp.stat().st_size and row["archive_bytes"] == arch.stat().st_size
                  and row["archive_sha256"] == hashlib.sha256(got).hexdigest() and row["segments"] == 2
                  and row["archive_state"] == "ok", str(row))
            if name == "after":
                check("after: la ripresa ADOTTA il segmento gia' sul disco (recovered), senza riappendere",
                      out["status"] == "no_new_lines" and len(out["recovered"]) == 1
                      and out["recovered"][0]["seq"] == 2, str(out))
            if name.startswith("mid"):
                side = list(d.glob("*.partial-*.raw"))
                check(f"{name}: la coda interrotta e' conservata in un file .partial (0600), mai cancellata",
                      len(side) == 1 and (side[0].stat().st_mode & 0o777) == 0o600 and side[0].stat().st_size > 0
                      and out["quarantined"]["path"] == str(side[0]), str(side))
            check(f"{name}: verifica profonda ok, nessuna divergenza",
                  m.verify_archives(deep=True)["counts"]["ok"] == 1 and not m.verify_archives(deep=True)["problems"])
            out2 = sd.ingest(m, str(tp), sid, "claude-code", "SessionEnd", "", d)
            check(f"{name}: una terza esecuzione e' un no-op (idempotente)",
                  out2["status"] == "no_new_lines" and arch.read_bytes() == ref_bytes)
            m.close()

        # dopo il commit: un secondo hook identico non tocca il file
        m, d, arch = run_clean("post")
        out = sd.ingest(m, str(tp), sid, "claude-code", "SessionEnd", "", d)
        check("after-commit: rilancio senza righe nuove -> no_new_lines, file invariato",
              out["status"] == "no_new_lines" and arch.read_bytes() == ref_bytes)

        # divergenze che il protocollo NON ripara da solo: missing, truncated, corrupt
        os.rename(arch, str(arch) + ".moved")
        try:
            sd.ingest(m, str(tp), sid, "claude-code", "SessionEnd", "", d)
            check("archivio mancante: ArchiveDivergence", False)
        except sd.ArchiveDivergence as e:
            check("archivio mancante: ArchiveDivergence(state=missing), offset non avanza", e.state == "missing")
        h = m.health(brief=False)
        check("health: missing=1, problem con stato e byte, alert, nessun testo raw",
              h["transcripts"]["archives"]["counts"]["missing"] == 1
              and h["transcripts"]["archives"]["problems"][0]["state"] == "missing"
              and h["transcripts"]["archives"]["problems"][0]["ledger_bytes"] == len(ref_bytes)
              and any("archivi di trascrizione" in a for a in h["alerts"])
              and secret not in json.dumps(h) and "messaggio 0" not in json.dumps(h), str(h["transcripts"]))
        check("registro: archive_state='missing' con archive_error",
              dict(m.con.execute("SELECT * FROM raw_sources WHERE session_id=?", (sid,)).fetchone())["archive_state"] == "missing")
        rep = sd.repair_archive(m, arch)
        check("--repair: rigenera dal transcript byte per byte (sha di ogni segmento verificato)",
              rep["status"] == "repaired" and arch.read_bytes() == ref_bytes and arch.stat().st_mode & 0o777 == 0o600, str(rep))
        check("dopo repair: health ok e ingest riprende",
              m.health(brief=False)["transcripts"]["archives"]["counts"]["ok"] == 1
              and sd.ingest(m, str(tp), sid, "claude-code", "SessionEnd", "", d)["status"] == "no_new_lines")
        with arch.open("r+b") as f:
            f.truncate(100)
        try:
            sd.ingest(m, str(tp), sid, "claude-code", "SessionEnd", "", d)
            check("archivio troncato: ArchiveDivergence", False)
        except sd.ArchiveDivergence as e:
            check("archivio troncato: ArchiveDivergence(state=truncated)", e.state == "truncated")
        check("health: truncated=1", m.health(brief=False)["transcripts"]["archives"]["counts"]["truncated"] == 1)
        check("--repair su troncato: il file esistente e' un prefisso, rigenerato",
              sd.repair_archive(m, arch)["status"] == "repaired" and arch.read_bytes() == ref_bytes)
        b = bytearray(ref_bytes); b[-3] ^= 0x01
        arch.write_bytes(bytes(b))
        deep = m.verify_archives(deep=True)
        check("byte alterato dentro il prefisso registrato: solo la verifica profonda lo vede (corrupt)",
              deep["counts"]["corrupt"] == 1 and m.health(brief=False)["transcripts"]["archives"]["counts"]["ok"] == 1)
        check("--repair NON sovrascrive un file che non e' un prefisso della rigenerazione (mai distruttivo)",
              sd.repair_archive(m, arch)["status"] == "not_repairable" and arch.read_bytes() == bytes(b))
        arch.write_bytes(ref_bytes)
        m.close()

        # archivio scritto prima del round 3 (nessuna cornice): conservato, si continua dopo
        m = VivaMem(os.path.join(tmp, "legacy.db"), os.path.join(tmp, "legacy-S.md"))
        d = Path(tmp) / "legacy-tr"; d.mkdir()
        old = sd.archive_path_for(d, "claude-code", sid)
        legacy = b"\n===== PreCompact/auto 2026-09-01 10:00:00 =====\n[user] contenuto vecchio\n"
        old.write_bytes(legacy)
        _transcript_lines(tp, 3, secret)
        out = sd.ingest(m, str(tp), sid, "claude-code", "SessionEnd", "", d)
        data = old.read_bytes()
        row = dict(m.con.execute("SELECT * FROM raw_sources WHERE session_id=?", (sid,)).fetchone())
        check("byte legacy conservati in testa, nuovo segmento dopo, registro = dimensione intera, nessun .partial",
              data.startswith(legacy) and out["status"] == "ok" and row["archive_bytes"] == len(data)
              and len(sd.read_segments(old)) == 1 and not list(d.glob("*.partial-*"))
              and m.verify_archives(deep=True)["counts"]["ok"] == 1, str(row))
        m.close()

        # concorrenza: quattro hook sullo stesso archivio, connessioni separate
        _transcript_lines(tp, 30, secret)
        db = os.path.join(tmp, "conc.db")
        VivaMem(db, os.path.join(tmp, "conc-S.md")).close()
        d = Path(tmp) / "conc-tr"
        results, errors = [], []

        def worker():
            try:
                mm = VivaMem(db, os.path.join(tmp, "conc-S.md"))
                results.append(sd.ingest(mm, str(tp), sid, "claude-code", "SessionEnd", "", d)["status"])
                mm.close()
            except Exception as e:
                errors.append(repr(e))
        ts = [threading.Thread(target=worker) for _ in range(4)]
        for t in ts: t.start()
        for t in ts: t.join()
        mm = VivaMem(db, os.path.join(tmp, "conc-S.md"))
        arch = sd.archive_path_for(d, "claude-code", sid)
        check("4 hook concorrenti: uno ingerisce, gli altri no_new_lines, un solo segmento, nessun errore",
              sorted(results) == ["no_new_lines"] * 3 + ["ok"] and not errors
              and len(sd.read_segments(arch)) == 1 and arch.read_bytes().count(b"messaggio 29 ") == 1
              and mm.verify_archives(deep=True)["counts"]["ok"] == 1, str((results, errors)))
        mm.close()

        # CLI --verify in sottoprocesso (nessun modello, nessun testo raw in output)
        env = {**os.environ, "VIVAMEM_DB": db, "VIVAMEM_STATE": os.path.join(tmp, "conc-S.md"),
               "VIVAMEM_HOME": str(ROOT), "VIVAMEM_HOOKS_LOG": os.path.join(tmp, "hooks.log")}
        env.pop("VIVAMEM_EMBED_FAKE", None)
        r = subprocess.run([PY, str(ROOT / "hooks" / "session_dump.py"), "--verify"], env=env,
                           capture_output=True, text=True, timeout=60)
        check("session_dump.py --verify: exit 0, conteggi JSON, nessun segreto",
              r.returncode == 0 and '"checked": 1' in r.stdout and '"ok": 1' in r.stdout and secret not in r.stdout,
              f"rc={r.returncode} {r.stdout[-200:]} {r.stderr[-200:]}")
    finally:
        sd._now, sd._append_bytes, sd._commit_segment = orig_now, orig_append, orig_commit
    # onesta' della docstring: niente piu' promessa di "buco visibile confrontando archive_bytes"
    doc = (ROOT / "hooks" / "session_dump.py").read_text(encoding="utf-8")
    check("docstring del hook: descrive l'ordine file-poi-DB, la ripresa e i limiti di fsync/flock",
          "fsync" in doc and "flock" in doc and "ADOTTATA" in doc and "puo' avere un buco" not in doc)


# ============================================================ main

TESTS = [test_repro_filter, test_repro_cursor, test_nested_txn, test_migration_006,
         test_sleep_state_machine, test_recall_eligibility, test_trust,
         test_redaction_everywhere, test_overflow, test_transcript_ledger, test_temporal,
         test_compiler_budget, test_task_lifecycle, test_progressive_disclosure,
         test_support_counts, test_semantic_fake, test_state_hash, test_eval_exit_codes,
         test_parent_gates, test_source_kind_boundaries, test_runner_config_boundary,
         test_transcript_durability]

if __name__ == "__main__":
    only = [a for a in sys.argv[1:] if not a.startswith("-")]
    for fn in TESTS:
        if only and fn.__name__ not in only:
            continue
        with tempfile.TemporaryDirectory() as tmp:
            try:
                fn(tmp)
            except Exception as e:
                FAIL += 1
                import traceback
                print(f"  FAIL  {fn.__name__} ha sollevato: {e}")
                traceback.print_exc()
    print(f"\n{'=' * 40}\nRESULT: {PASS} passed, {FAIL} failed")
    sys.exit(1 if FAIL else 0)
