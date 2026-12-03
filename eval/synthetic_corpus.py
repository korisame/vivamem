"""
eval/synthetic_corpus.py - corpus SINTETICO e deterministico per la misura di
contratto (EVL-03).

Costruisce un DB usa e getta con episodi italiani e inglesi, fatti con TTL e
supersessione, storia known-at, sessioni, agenti, una trascrizione ingerita
via hook e un segreto finto da redigere. Nessun dato reale: nomi, clienti,
prodotti e chiavi sono inventati (C10).

Ogni riga notevole viene etichettata in meta con chiave "syn:<nome>" = id,
cosi' eval/golden_synthetic.jsonl puo' riferirsi a "@nome" invece che a numeri.

Uso:
  .venv/bin/python eval/synthetic_corpus.py --db /tmp/syn.db [--transcripts DIR]
Poi:
  .venv/bin/python eval/run.py --golden eval/golden_synthetic.jsonl --db /tmp/syn.db
"""

from __future__ import annotations

import json
import os
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "hooks"))

DAY = 86400
# Chiave FINTA per il caso 'redazione': formato riconosciuto dal pattern
# sk-[A-Za-z0-9_-]{16,}, assemblata da parti (nessun letterale plausibile nel
# sorgente). Non e' mai stata una credenziale. Il golden cerca il marcatore
# generico "sk-SYNTH", non la chiave intera.
FAKE_KEY = "sk-" + "SYNTH" + "FAKEKEY" + "0" * 14
SESSION_A = "syn-session-aaaa1111"
SESSION_B = "syn-session-bbbb2222"


def build(db: str, transcripts_dir: str | None = None) -> dict:
    from core import VivaMem
    mem = VivaMem(db_path=db, state_path=str(Path(db).parent / "STATE.md"))
    labels: dict[str, int] = {}

    def tag(name: str, eid: int) -> int:
        labels[name] = eid
        mem.con.execute("INSERT OR REPLACE INTO meta (key, value) VALUES (?, ?)",
                        (f"syn:{name}", str(eid)))
        mem.con.commit()
        return eid

    R = mem.remember
    # ---- episodi italiani (morfologia, lessico) ----------------------------
    tag("decisione-oro", R("Decisione: non compriamo oro usato da privati, manca la "
                           "licenza di compro oro. Vale per tutti i canali.",
                           agent="agent-alpha", kind="decision", importance=0.9,
                           tags=["policy", "oro"]))
    tag("quotazione-corallo", R("Quotata collana Corallo Rosso 18kt alla cliente "
                                "Nord Stella: 4200 EUR, valida 24 ore, spedizione "
                                "assicurata inclusa.", agent="agent-alpha",
                                kind="decision", importance=0.9,
                                tags=["quotazione", "corallo"]))
    tag("errore-spedizione", R("Errore: il corriere Volpe Express ha consegnato il "
                               "pacco QX-2001 all'indirizzo sbagliato; riaperta la "
                               "pratica.", agent="agent-beta", kind="error",
                               importance=0.8, tags=["spedizione"]))
    tag("nota-volo", R("Volo ZZ7781 Bologna-Istanbul riprotetto alle 14:35, "
                       "bagaglio campionario 23 kg autorizzato al banco.",
                       agent="agent-beta", kind="note", importance=0.6,
                       tags=["viaggio"]))
    tag("risultato-tema", R("Risultato: il tema del negozio online Progetto Corallo "
                            "e' stato pubblicato, versione 3.4.1, nessun errore in "
                            "console.", agent="agent-alpha", kind="result",
                            importance=0.7, tags=["progetto-corallo"]))
    tag("messaggio-cliente", R("Messaggio della cliente Nord Stella: chiede foto del "
                               "bracciale Tigre in luce naturale e il peso in "
                               "grammi.", agent="agent-alpha", kind="message",
                               importance=0.5))
    # ---- episodi inglesi ---------------------------------------------------
    tag("en-decision-pricing", R("Decision: marketplace listings for the Falcon "
                                 "bracelet start at 950 EUR; never accept offers "
                                 "below 900 EUR.", agent="agent-beta",
                                 kind="decision", importance=0.9,
                                 tags=["pricing", "falcon"]))
    tag("en-note-shipping", R("Shipping note: insured parcels to Kazakhstan need "
                              "the customs form B-12 attached outside the box.",
                              agent="agent-beta", kind="note", importance=0.6))
    tag("en-error-sync", R("Error: nightly inventory sync for warehouse Delta "
                           "failed with timeout after 300 seconds.",
                           agent="agent-alpha", kind="error", importance=0.8))
    # ---- rumore ------------------------------------------------------------
    for i in range(24):
        R(f"nota di servizio {i}: riunione settimanale, nessuna decisione presa, "
          f"argomento {['caffe', 'parcheggio', 'ferie', 'stampante'][i % 4]}",
          agent="agent-gamma", kind="note", importance=0.2)
    # ---- filtro per agente/kind: stesso argomento, autori diversi ----------
    tag("codex-decision-corallo", R("Decisione di agent-beta: il magazzino Corallo "
                                    "passa al conteggio settimanale.",
                                    agent="agent-beta", kind="decision",
                                    importance=0.8, tags=["progetto-corallo"]))
    tag("alpha-error-corallo", R("Errore di agent-alpha sul magazzino Corallo: "
                                 "conteggio duplicato nel foglio.",
                                 agent="agent-alpha", kind="error", importance=0.8,
                                 tags=["progetto-corallo"]))
    # ---- sessioni (contiguita' e filtro session_id) ------------------------
    tag("sess-a-1", R("[sessione A] apertura: revisione listino Falcon",
                      agent="agent-alpha", kind="message", session_id=SESSION_A))
    tag("sess-a-2", R("[sessione A] decisione: listino Falcon aggiornato a 950 EUR",
                      agent="agent-alpha", kind="decision", importance=0.8,
                      session_id=SESSION_A))
    tag("sess-a-3", R("[sessione A] chiusura: listino Falcon inviato al cliente",
                      agent="agent-alpha", kind="message", session_id=SESSION_A))
    tag("sess-b-1", R("[sessione B] decisione: listino Falcon NON aggiornato, "
                      "attesa conferma", agent="agent-beta", kind="decision",
                      importance=0.8, session_id=SESSION_B))
    # ---- episodio recente vs vecchio (since_days) --------------------------
    # ts e' immutabile per trigger: l'episodio "vecchio" si inserisce
    # direttamente con la data di 400 giorni fa (INSERT, non UPDATE).
    from core import content_sha
    old_ts = time.time() - 400 * DAY
    old_txt = "Inventario magazzino Delta: 120 pezzi, conteggio di primavera."
    with mem.write():
        cur = mem.con.execute(
            "INSERT INTO episodes (ts, agent, kind, content, tags, importance, tier, "
            "header, source_kind, trust, content_sha) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            (old_ts, "agent-alpha", "note", old_txt, "", 0.5, "curated",
             mem.compose_header(old_ts, "agent-alpha", "note", []), "chat", 0,
             content_sha(old_txt)))
        old = cur.lastrowid
    tag("vecchio-inventario", old)
    tag("nuovo-inventario", R("Inventario magazzino Delta: 98 pezzi, conteggio di "
                              "questa settimana.", agent="agent-alpha", kind="note"))
    # ---- redazione ---------------------------------------------------------
    tag("segreto-redatto", R(f"Configurazione del connettore Delta: la chiave api "
                             f"sintetica e' {FAKE_KEY} e va ruotata ogni mese.",
                             agent="agent-alpha", kind="note", importance=0.6))
    # ---- fonte esterna (trust 2) -------------------------------------------
    tag("web-esterno", R("Pagina web del fornitore Delta: prezzo listino 1200 EUR",
                         agent="agent-beta", kind="note", source_kind="web"))

    # ---- fatti: supersessione, TTL, known-at --------------------------------
    now = time.time()
    a = mem.assert_fact("Progetto Corallo", "STATO", "in sviluppo", agent="agent-alpha",
                        source_episode_id=labels["risultato-tema"])
    b = mem.assert_fact("Progetto Corallo", "STATO", "pubblicato", agent="agent-alpha",
                        source_episode_id=labels["risultato-tema"])
    # storia sintetica: il primo stato era valido e noto da 30 giorni, superato
    # 10 giorni fa; il secondo e' noto da 10 giorni
    mem.con.execute("UPDATE edges SET valid_at=?, created_at=?, invalid_at=?, "
                    "expired_at=? WHERE id=?",
                    (now - 30 * DAY, now - 30 * DAY, now - 10 * DAY, now - 10 * DAY,
                     a["id"]))
    mem.con.execute("UPDATE edges SET valid_at=?, created_at=? WHERE id=?",
                    (now - 10 * DAY, now - 10 * DAY, b["id"]))
    mem.con.commit()
    mem.assert_fact("bracciale Falcon", "PREZZO", "950 EUR", agent="agent-beta",
                    source_episode_id=labels["en-decision-pricing"])
    mem.assert_fact("rollback magazzino Delta", "STATO", "armato", agent="agent-alpha",
                    valid_until=now - 60)
    mem.assert_fact("cliente Nord Stella", "CONTATTO", "canale: messaggi negozio",
                    agent="agent-alpha", source_episode_id=labels["messaggio-cliente"])
    mem.assert_fact("Volo ZZ7781", "ORARIO", "14:35", agent="agent-beta",
                    source_episode_id=labels["nota-volo"])
    mem.add_lesson("Quotazioni oro valide al massimo 24 ore, poi ri-quotare",
                   agent="agent-alpha", scope="global")

    # ---- trascrizione via hook (chunk bulk + archivio raw) ------------------
    tdir = Path(transcripts_dir or (Path(db).parent / "transcripts"))
    tpath = Path(db).parent / "syn-transcript-A.jsonl"
    lines = [
        {"message": {"role": "user", "content": "Riepiloga il listino Falcon e la "
                                                "quotazione Corallo."}},
        {"message": {"role": "assistant", "content": "Listino Falcon 950 EUR; "
                                                     "quotazione Corallo 4200 EUR "
                                                     "valida 24 ore. Chiave di test "
                                                     f"{FAKE_KEY} da ruotare."}},
        {"message": {"role": "user", "content": "Perfetto, chiudi la sessione."}},
    ]
    tpath.write_text("".join(json.dumps(l) + "\n" for l in lines), encoding="utf-8")
    import session_dump
    out = session_dump.ingest(mem, str(tpath), SESSION_A, "agent-alpha", "SessionEnd",
                              transcripts_dir=tdir)
    chunk = mem.con.execute(
        "SELECT id FROM episodes WHERE session_id=? AND tags LIKE '%transcript-chunk%' "
        "ORDER BY id LIMIT 1", (SESSION_A,)).fetchone()
    tag("chunk-sessione-a", chunk[0])
    tpath_b = Path(db).parent / "syn-transcript-B.jsonl"
    tpath_b.write_text(json.dumps({"message": {"role": "user", "content":
                                  "Sessione B: listino Falcon in attesa, niente "
                                  "quotazione Corallo."}}) + "\n", encoding="utf-8")
    session_dump.ingest(mem, str(tpath_b), SESSION_B, "agent-beta", "SessionEnd",
                        transcripts_dir=tdir)
    chunk_b = mem.con.execute(
        "SELECT id FROM episodes WHERE session_id=? AND tags LIKE '%transcript-chunk%' "
        "ORDER BY id LIMIT 1", (SESSION_B,)).fetchone()
    tag("chunk-sessione-b", chunk_b[0])
    mem.consolidate()
    mem.close()
    return {"db": db, "labels": labels, "transcripts_dir": str(tdir),
            "ingest": out}


if __name__ == "__main__":
    db = sys.argv[sys.argv.index("--db") + 1] if "--db" in sys.argv else None
    if not db:
        print("uso: synthetic_corpus.py --db /percorso/syn.db [--transcripts DIR]",
              file=sys.stderr)
        sys.exit(2)
    tdir = sys.argv[sys.argv.index("--transcripts") + 1] if "--transcripts" in sys.argv else None
    for suffix in ("", "-wal", "-shm"):
        p = Path(db + suffix)
        if p.exists():
            p.unlink()
    Path(db).parent.mkdir(parents=True, exist_ok=True)
    print(json.dumps(build(db, tdir), indent=1, ensure_ascii=False, default=str))
