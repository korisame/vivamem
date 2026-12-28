"""
vivamem_mcp - server MCP della memoria condivisa VivaMem 3.

Avvio:
  python server.py                    # stdio (Claude Code, Codex, Cowork)
  python server.py --http --port 8765 # HTTP, SOLO su 127.0.0.1

Env:
  VIVAMEM_DB        percorso del database (default ~/.vivamem/memory.db)
  VIVAMEM_STATE     percorso di STATE.md  (default ~/.vivamem/STATE.md)
  VIVAMEM_NAMESPACE nome dell'agente consumatore (obbligatorio in scrittura)

Nota sulle annotazioni: in v2 due tool mentivano al modello. memory_recall era
readOnlyHint=True e scriveva access_count a ogni chiamata; memory_get_state era
readOnlyHint=True, riscriveva un file su disco e dichiarava "~1-2 KB" mentre ne
produceva 8,7. Un'annotazione falsa e' peggio di un'annotazione assente, perche'
il modello dimensiona costo e sicurezza della chiamata su di essa.
"""

from __future__ import annotations

import json
import os
import sys

from mcp.server.fastmcp import FastMCP
from pydantic import Field

from compiler import ContextCompiler
from core import VivaMem, redact

mcp = FastMCP("vivamem_mcp")
mem = VivaMem()
compiler = ContextCompiler(mem)

NAMESPACE = os.environ.get("VIVAMEM_NAMESPACE", "").strip()
# Agenti noti: una scrittura da un consumatore non configurato finiva sotto
# 'unknown' e poteva rigenerare lo STATE globale. PKG-07 (frame A9): un nome
# sconosciuto in scrittura produce un `warning` nella risposta e un contatore
# in memory_health(); con VIVAMEM_STRICT_AGENTS=1 viene rifiutato. Le etichette
# restano ATTRIBUZIONE, non controllo di accesso (C11).
KNOWN_AGENTS = {"claude-code", "codex", "hermes", "openclaw", "cowork", "n8n", "sleep-cycle", "antigravity", "studio"}
STRICT_AGENTS = os.environ.get("VIVAMEM_STRICT_AGENTS", "").strip() == "1"


def _agent(a: str, write: bool = False) -> str:
    name = a.strip() or NAMESPACE
    if not name:
        if write:
            raise ValueError(
                "agente non identificato: passa 'agent' oppure configura "
                "VIVAMEM_NAMESPACE nel server MCP di questo consumatore. In "
                "un archivio condiviso da cinque agenti, una scrittura senza "
                "attribuzione non e' recuperabile.")
        return "unknown"
    if write and name not in KNOWN_AGENTS:
        if STRICT_AGENTS:
            raise ValueError(
                f"agente '{name}' non in KNOWN_AGENTS e VIVAMEM_STRICT_AGENTS=1: "
                f"scrittura rifiutata. Agenti noti: {sorted(KNOWN_AGENTS)}")
        try:
            with mem.write():
                mem.con.execute(
                    "INSERT INTO meta (key, value) VALUES ('writes_unknown_agent', '1') "
                    "ON CONFLICT(key) DO UPDATE SET value = CAST(CAST(value AS INTEGER) + 1 AS TEXT)")
        except Exception:
            pass
    return name


def _warn_unknown(payload, agent_name: str):
    """Appende `warning` alle risposte di scrittura con agente sconosciuto."""
    if isinstance(payload, dict) and agent_name and agent_name not in KNOWN_AGENTS:
        payload = dict(payload)
        payload["warning"] = (payload.get("warning", "") + " " if payload.get("warning")
                              else "") + f"agent '{agent_name}' not in KNOWN_AGENTS"
    return payload


def _j(x) -> str:
    return json.dumps(x, ensure_ascii=False, indent=1, default=str)


def _iso_ts(s: str, field_name: str):
    """'YYYY-MM-DD' -> fine di quel giorno in secondi epoch locali, o errore."""
    import time as _t
    try:
        return _t.mktime(_t.strptime(s.strip(), "%Y-%m-%d")) + 86399
    except ValueError:
        raise ValueError(f"{field_name} deve essere una data ISO 'YYYY-MM-DD', "
                         f"es. '2026-07-15'")


def _err(e: Exception) -> str:
    if isinstance(e, ValueError):
        msg, _ = redact(str(e))
        return _j({"error": f"ValueError: {msg}"})
    try:
        safe_ctx, _ = redact(str(e))
        sys.stderr.write(f"[vivamem_mcp] {type(e).__name__}: {safe_ctx[:240]}\n")
    except Exception:
        pass
    return _j({"error": f"{type(e).__name__}: errore interno"})


SNIPPET_CHARS = 700
EPISODE_MAX_CHARS = 8000
GREP_MAX_BLOCKS = 20


def _snippet(content: str, limit: int) -> dict:
    if limit <= 0 or len(content) <= limit:
        return {"content": content}
    return {"content": content[:limit], "truncated": True,
            "full_chars": len(content)}


# ------------------------------------------------------------------ scrittura

@mcp.tool(annotations={"title": "Salva episodio", "readOnlyHint": False,
                       "destructiveHint": False, "idempotentHint": False})
def memory_remember(
    content: str = Field(..., description="Testo raw da archiviare (non riassumere; oltre 20k chars usa overflow)"),
    agent: str = Field("", description="Agente scrivente (vuoto = namespace)"),
    kind: str = Field("note", description="note|message|event|decision|error|result"),
    tags: str = Field("", description="Tag CSV, es. 'acme,storefront'"),
    importance: float = Field(0.5, description="0..1 (>=0.8 decisioni/accordi)", ge=0, le=1),
    source_kind: str = Field("chat", description="chat|user (t0) | file|command|repo (t1) | web|email|dm|pdf|transcript (t2: richiede verify); altro->unknown"),
    session_id: str = Field("", description="Id sessione per recupero contiguo"),
    overflow: str = Field("split", description="Oltre 20k chars: split|truncate|reject"),
) -> str:
    """Archivia un episodio append-only (con redazione segreti best-effort).
    Ritorna episode_id, episode_ids (se split), truncated, redactions."""
    try:
        a = _agent(agent, write=True)
        out = mem.remember_ex(content, agent=a, kind=kind,
                              tags=[t.strip() for t in tags.split(",") if t.strip()],
                              importance=importance, source_kind=source_kind,
                              session_id=session_id or None,
                              overflow=overflow or "split")
        return _j(_warn_unknown(out, a))
    except Exception as e:
        return _err(e)


@mcp.tool(annotations={"title": "Correggi episodio", "readOnlyHint": False,
                       "destructiveHint": False})
def memory_correct_episode(
    episode_id: int = Field(..., description="Id episodio da correggere"),
    correction: str = Field(..., description="Errore rilevato e valore corretto"),
    agent: str = Field("", description="Vuoto = namespace"),
) -> str:
    """Appende un episodio di correzione collegato all'originale (archivio append-only)."""
    try:
        a = _agent(agent, write=True)
        return _j(_warn_unknown(mem.correct_episode(episode_id, correction,
                                                    agent=a), a))
    except Exception as e:
        return _err(e)


@mcp.tool(annotations={"title": "Verifica episodio esterno", "readOnlyHint": False,
                       "destructiveHint": False})
def memory_verify_episode(
    episode_id: int = Field(..., description="Id episodio esterno (trust 2) controllato"),
    note: str = Field(..., description="Esito e metodo di verifica (obbligatoria)"),
    agent: str = Field("", description="Vuoto = namespace"),
) -> str:
    """Promuove un episodio esterno da trust 2 a trust 1 (max conf 0.7),
    abilitando l'estrazione di fatti/lezioni e registrando decision + verifica."""
    try:
        a = _agent(agent, write=True)
        return _j(_warn_unknown(mem.verify_episode(episode_id, note, a), a))
    except Exception as e:
        return _err(e)


# ------------------------------------------------------------------ lettura

@mcp.tool(annotations={"title": "Ricerca memoria", "readOnlyHint": False,
                       "destructiveHint": False, "idempotentHint": True})
def memory_recall(
    query: str = Field(..., description="Domanda o parole chiave (stemming automatico)"),
    k: int = Field(5, description="Numero risultati", ge=1, le=25),
    agent: str = Field("", description="Filtro agente (vuoto = tutti)"),
    kind: str = Field("", description="Filtro kind (vuoto = tutti)"),
    since_days: float = Field(0, description="Solo ultimi N giorni (0 = tutti)"),
    tier: str = Field("curated", description="curated (default) | bulk (dump sessione)"),
    snippet_chars: int = Field(SNIPPET_CHARS, description=f"Taglio snippet (0 = intero, default {SNIPPET_CHARS})", ge=0, le=20000),
    session_id: str = Field("", description="Filtro sessione (vuoto = tutte)"),
    order: str = Field("rank", description="rank (rilevanza) | recent (piu' recenti)"),
    mode: str = Field("full", description="full (snippet) | index (metadati + titolo 120 char)"),
    context_any_kind: bool = Field(False, description="True = vicini di contesto anche di kind diverso"),
) -> str:
    """Retrieval multi-ramo RRF (BM25, grafo, recenza, semantico se attivo) con
    filtri stretti su tutti i rami e vicini. Ritorna snippet, coverage,
    est_tokens e confidence lessicale (alta|media|bassa). Logga telemetria."""
    tier_eff = "bulk" if tier == "bulk" else "curated"
    caller_ns = _agent("")
    try:
        res, conf, cov = mem.recall_with_confidence(
            query, k=k, agent=agent or None, kind=kind or None,
            since_days=since_days or None,
            tier=tier_eff, caller=caller_ns,
            session_id=session_id or None, order=order or "rank",
            context_any_kind=bool(context_any_kind))
    except Exception as e:
        return _err(e)
    rel_lessons: list[dict] = []
    rel_facts: list[dict] = []
    rel_briefs: list[dict] = []
    if tier_eff == "curated":
        lesson_agent = (agent or "").strip() or (
            caller_ns if caller_ns and caller_ns != "unknown" else None)
        try:
            rel_lessons = [
                {"id": l["id"], "scope": l["scope"], "lesson": l["lesson"],
                 "coverage": l["coverage"]}
                for l in mem.recall_lessons(query, agent=lesson_agent, limit=3)
            ]
        except Exception:
            rel_lessons = []
        try:
            rel_facts = mem.recall_facts(query, limit=4)
        except Exception:
            rel_facts = []
        try:
            import briefs as _briefs
            b = _briefs.get_entity_brief(mem, query)
            if b and (b.get("fact_count", 0) + b.get("rel_count", 0)) >= 1:
                rel_briefs.append({
                    "entity_id": b["entity_id"],
                    "name": b["name"],
                    "type": b["type"],
                    "brief_md": b["brief_md"],
                })
        except Exception:
            rel_briefs = []
    if not res:
        empty_payload = {
            "results": [], "confidence": conf, "max_coverage": cov,
            "order": order, "mode": mode, "session_id": session_id or None,
            "hint": "Nessun match nel tier curato. Prova parole diverse, "
                    "graph_query(entita) se cerchi un fatto, oppure "
                    "tier='bulk' per i dump di sessione.",
        }
        if rel_lessons:
            empty_payload["relevant_lessons"] = rel_lessons
        if rel_facts:
            empty_payload["relevant_facts"] = rel_facts
        if rel_briefs:
            empty_payload["relevant_briefs"] = rel_briefs
        return _j(empty_payload)
    out = []
    for r in res:
        d = {"id": r.id, "ts": r.ts, "agent": r.agent, "kind": r.kind,
             "tags": r.tags, "score": r.score, "coverage": r.coverage,
             "branches": r.branches, "est_tokens": r.est_tokens,
             "session_id": r.session_id, "source_kind": r.source_kind,
             "trust": r.trust}
        if r.context_of:
            d["context_of"] = r.context_of
        if mode == "index":
            d.pop("tags", None)
            d["title"] = " ".join(r.content.split())[:120]
        else:
            d.update(_snippet(r.content, snippet_chars))
        out.append(d)
    payload = {"results": out, "confidence": conf, "max_coverage": cov,
               "order": order, "mode": mode, "session_id": session_id or None}
    if rel_lessons:
        payload["relevant_lessons"] = rel_lessons
    if rel_facts:
        payload["relevant_facts"] = rel_facts
    if rel_briefs:
        payload["relevant_briefs"] = rel_briefs
    if conf == "bassa":
        payload["warning"] = (
            "SOSTEGNO DEBOLE: nessun episodio contiene la maggior parte dei "
            "termini della domanda. Probabilmente la risposta non e' in "
            "archivio. NON affermarla come nota: dillo all'utente, o verifica "
            "altrove prima di rispondere.")
    if any(o.get("truncated") for o in out):
        payload["hint"] = ("Risultati troncati: testo integrale con "
                           "memory_get_episode(id, offset=...).")
    return _j(payload)


@mcp.tool(annotations={"title": "Leggi episodio", "readOnlyHint": True,
                       "idempotentHint": True})
def memory_get_episode(
    episode_id: int = Field(..., description="Id episodio"),
    max_chars: int = Field(EPISODE_MAX_CHARS, description=f"Max caratteri (0 = tutto, default {EPISODE_MAX_CHARS})", ge=0, le=200000),
    offset: int = Field(0, description="Offset caratteri per paginazione", ge=0),
    grep: str = Field("", description="Filtra righe contenenti la stringa (+3 righe contesto)"),
) -> str:
    """Legge un episodio raw paginato o filtrato con grep, incluse source_kind,
    trust, session_id e catene parent/continuations."""
    try:
        ep = mem.get_episode(episode_id)
        if not ep:
            return _j({"error": f"Episodio {episode_id} inesistente"})
        content = ep["content"]
        ep["total_chars"] = len(content)
        for key in ("source_kind", "trust", "session_id", "parent_episode_id",
                    "continuations"):
            ep.setdefault(key, None)
        if grep.strip():
            lines = content.splitlines()
            needle = grep.strip().lower()
            keep: set[int] = set()
            for i, ln in enumerate(lines):
                if needle in ln.lower():
                    keep.update(range(max(0, i - 3), min(len(lines), i + 4)))
            ep["grep_matches"] = sum(1 for ln in lines if needle in ln.lower())
            if not keep:
                ep["content"] = ""
                ep["hint"] = "Nessuna riga contiene la stringa."
                return _j(ep)
            chunks, prev, blocks = [], None, 0
            for i in sorted(keep):
                if prev is not None and i > prev + 1:
                    blocks += 1
                    if blocks >= GREP_MAX_BLOCKS:
                        chunks.append(f"[... altri {ep['grep_matches'] - blocks} "
                                      f"blocchi: affina il grep]")
                        break
                    chunks.append("[...]")
                chunks.append(lines[i])
                prev = i
            text = "\n".join(chunks)
            # max_chars vale anche qui: prima il ramo grep lo ignorava e poteva
            # restituire quasi l'intero dump da 16 KB.
            if max_chars and len(text) > max_chars:
                text = text[:max_chars] + "\n[... troncato]"
            ep["content"] = text
            return _j(ep)
        if offset:
            content = content[offset:]
        if max_chars and len(content) > max_chars:
            ep["content"] = content[:max_chars]
            ep["truncated"] = True
            ep["next_offset"] = offset + max_chars
            ep["hint"] = f"Troncato: continua con offset={offset + max_chars} o filtra con grep."
        else:
            ep["content"] = content
        return _j(ep)
    except Exception as e:
        return _err(e)


@mcp.tool(annotations={"title": "Cerca nei dump di sessione", "readOnlyHint": False,
                       "idempotentHint": True})
def memory_search_transcripts(
    query: str = Field(..., description="Testo da cercare nei dump bulk"),
    k: int = Field(5, ge=1, le=20),
    session_id: str = Field("", description="Filtro sessione (vuoto = tutte)"),
) -> str:
    """Cerca nei dump di sessione (tier bulk, chunk redatti). Ogni risultato
    include archive_path verso il file originale completo."""
    try:
        res = mem.recall(query, k=k, tier="bulk", with_context=False,
                         session_id=session_id or None, caller=_agent(""))
        sids = sorted({r.session_id for r in res if r.session_id})
        archives: dict[str, str] = {}
        if sids:
            ph = ",".join("?" for _ in sids)
            for row in mem.con.execute(
                f"SELECT session_id, archive_path FROM raw_sources "
                f"WHERE session_id IN ({ph}) ORDER BY updated_at DESC, id DESC",
                sids,
            ):
                archives.setdefault(row["session_id"], row["archive_path"])
        manifest_cache: dict = {}
        items = []
        for r in res:
            ap = archives.get(r.session_id) if r.session_id else None
            info = (mem.resolve_archive_path(ap, manifest_cache=manifest_cache)
                    if ap else None)
            items.append({
                "episode_id": r.id, "id": r.id, "ts": r.ts, "agent": r.agent,
                "score": r.score, "session_id": r.session_id,
                "archive_path": ap,
                "storage_kind": info["storage_kind"] if info else None,
                "resolved_path": info["resolved_path"] if info else None,
                "tar_member": info["tar_member"] if info else None,
                "content": r.content[:900],
            })
        return _j({"results": items, "session_id": session_id or None})
    except Exception as e:
        return _err(e)


@mcp.tool(annotations={"title": "Intorno di un episodio", "readOnlyHint": True,
                       "idempotentHint": True})
def memory_episode_timeline(
    anchor_id: int = Field(..., description="Id episodio centrale"),
    before: int = Field(3, description="Episodi precedenti (max 20)", ge=0, le=20),
    after: int = Field(3, description="Episodi successivi (max 20)", ge=0, le=20),
    max_chars: int = Field(160, description="Taglio preview per riga", ge=20, le=2000),
) -> str:
    """Indice compatto degli episodi vicini (stessa sessione o agente)."""
    try:
        return _j(mem.episode_timeline(anchor_id, before=before, after=after,
                                       max_chars=max_chars))
    except Exception as e:
        return _err(e)


@mcp.tool(annotations={"title": "Leggi piu' episodi sotto budget", "readOnlyHint": True,
                       "idempotentHint": True})
def memory_get_episodes(
    ids: str = Field(..., description="Id CSV in ordine di priorita' (max 50)"),
    total_max_chars: int = Field(8000, description="Budget totale caratteri", ge=100, le=200000),
    per_item_max_chars: int = Field(0, description="Taglio per item (0 = nessuno)", ge=0),
) -> str:
    """Legge un batch di episodi sotto budget totale (riporta eventuali omitted/truncated)."""
    try:
        idl = [int(x) for x in ids.split(",") if x.strip()]
        return _j(mem.get_episodes(idl, total_max_chars=total_max_chars,
                                   per_item_max_chars=per_item_max_chars))
    except Exception as e:
        return _err(e)


# --------------------------------------------------------------------- fatti

@mcp.tool(annotations={"title": "Asserisci fatto", "readOnlyHint": False,
                       "destructiveHint": False})
def memory_assert_fact(
    subject: str = Field(..., description="Nome entita'"),
    predicate: str = Field(..., description="Slot noto (STATE|VERSION|OWNER|CONTACT|PRICE|LOCATION|ROUTING|POLICY|DEADLINE|IDENTIFIER|URL|ROLE|QUANTITY|CREDENTIAL_REF|NOTE) o relazione"),
    object: str = Field(..., description="Valore atomico (<=160 chars)"),
    confidence: float = Field(0.8, ge=0, le=1),
    agent: str = Field("", description="Vuoto = namespace"),
    source_episode_id: int = Field(0, description="Id episodio provenance (0 = nessuno)"),
    pinned: bool = Field(False, description="True = sempre visibile in STATE"),
    keys: str = Field("", description="Chiavi forti CSV, es. 'telefono=+39...,sku=...'"),
    ttl_days: float = Field(0, description="Scadenza in giorni (0 = permanente)"),
    source_kind: str = Field("chat", description="chat|user|file|command|repo|web|email|dm|pdf (trust effettivo = max con source_episode)"),
    object_is_entity: bool = Field(False, description="True = collega subject->object come entita' (slot RELATION)"),
) -> str:
    """Upsert temporale: chiude il valore precedente nello stesso slot invece di
    cancellarlo. Rifiuta valori >160 chars, source_episode mancanti o fonti
    esterne (trust 2) non verificate."""
    try:
        import time as _t
        kd = {}
        for part in keys.split(","):
            if "=" in part:
                a, b = part.split("=", 1)
                if a.strip() and b.strip():
                    kd[a.strip()] = b.strip()
        ag = _agent(agent, write=True)
        r = mem.assert_fact(subject, predicate, object, confidence=confidence,
                            agent=ag,
                            source_episode_id=source_episode_id or None,
                            pinned=pinned, keys=kd or None,
                            valid_until=(_t.time() + ttl_days * 86400)
                            if ttl_days else None,
                            source_kind=source_kind,
                            object_is_entity=bool(object_is_entity))
        return _j(_warn_unknown(r, ag))
    except Exception as e:
        return _err(e)


@mcp.tool(annotations={"title": "Leggi fatti", "readOnlyHint": True,
                       "idempotentHint": True})
def memory_get_facts(
    subject: str = Field(..., description="Nome o alias/chiave entita'"),
    include_history: bool = Field(False, description="True = include fatti chiusi/scaduti"),
) -> str:
    """Restituisce i fatti attivi (o storici) di un'entita' con provenance e support."""
    try:
        return _j({"facts": mem.get_facts(subject, include_history=include_history)})
    except Exception as e:
        return _err(e)


@mcp.tool(annotations={"title": "Giudica proposta dell'LLM", "readOnlyHint": False,
                       "destructiveHint": False})
def memory_resolve_proposal(
    proposal_id: int = Field(..., description="Id proposta (da memory_health)"),
    decision: str = Field(..., description="accept | reject"),
    reason: str = Field("", description="Motivazione"),
    agent: str = Field("", description="Vuoto = namespace"),
) -> str:
    """Approva o rifiuta una proposta LLM in conflitto con un fatto esistente."""
    try:
        a = _agent(agent, write=True)
        return _j(_warn_unknown(mem.resolve_proposal(proposal_id, decision, a,
                                                     reason), a))
    except Exception as e:
        return _err(e)


@mcp.tool(annotations={"title": "Ritratta fatto", "readOnlyHint": False,
                       "destructiveHint": False})
def memory_retract_fact(
    edge_id: int = Field(..., description="Id fatto (da memory_get_facts)"),
    reason: str = Field(..., description="Motivo della ritrattazione (obbligatorio)"),
    agent: str = Field("", description="Vuoto = namespace"),
) -> str:
    """Chiude un fatto errato (imposta invalid_at) e registra un episodio decision."""
    try:
        a = _agent(agent, write=True)
        with mem.write():
            out = mem.graph.retract_edge(edge_id, reason)
            if "error" not in out:
                mem.remember(f"[RITRATTAZIONE fatto {edge_id}] {out.get('fact','')} "
                             f"-- motivo: {reason}",
                             agent=a, kind="decision",
                             tags=["ritrattazione"], importance=0.7)
        return _j(_warn_unknown(out, a))
    except Exception as e:
        return _err(e)


# ------------------------------------------------------------------- lezioni

@mcp.tool(annotations={"title": "Salva lezione", "readOnlyHint": False})
def memory_add_lesson(
    lesson: str = Field(..., description="Regola riusabile ('quando X, fai Y')"),
    agent: str = Field("", description="Vuoto = namespace"),
    scope: str = Field("global", description="global o nome agente/dominio"),
    source_kind: str = Field("chat", description="chat|user|file|command|repo (fonti esterne rifiutate)"),
) -> str:
    """Salva una lezione riusabile condivisa (con redazione segreti)."""
    try:
        a = _agent(agent, write=True)
        return _j(_warn_unknown({"lesson_id": mem.add_lesson(
            lesson, agent=a, scope=scope, source_kind=source_kind)}, a))
    except Exception as e:
        return _err(e)


@mcp.tool(annotations={"title": "Leggi lezioni", "readOnlyHint": False,
                       "idempotentHint": True})
def memory_get_lessons(
    scope: str = Field("", description="Filtro scope/dominio (vuoto = global + pertinenti)"),
    limit: int = Field(20, ge=1, le=100),
    include_candidates: bool = Field(False, description="True = include candidate notturne non promosse"),
) -> str:
    """Lezioni attive ordinate per used_count. Incrementa shown_count."""
    try:
        return _j({"lessons": mem.get_lessons(scope=scope or None, limit=limit,
                                              include_candidates=include_candidates)})
    except Exception as e:
        return _err(e)


@mcp.tool(annotations={"title": "Promuovi lezione candidata", "readOnlyHint": False})
def memory_promote_lesson(
    lesson_id: int = Field(..., description="Id lezione candidata"),
    reason: str = Field(..., description="Motivo promozione (obbligatorio)"),
    agent: str = Field("", description="Vuoto = namespace"),
) -> str:
    """Promuove una lezione candidata rendendola attiva in STATE/compiler."""
    try:
        a = _agent(agent, write=True)
        return _j(_warn_unknown(mem.promote_lesson(lesson_id, reason, a), a))
    except Exception as e:
        return _err(e)


@mcp.tool(annotations={"title": "Lezione utile", "readOnlyHint": False})
def memory_lesson_used(
    lesson_id: int = Field(..., description="Id lezione applicata"),
    episode_id: int = Field(0, description="Episodio applicazione (0 = nessuno)"),
) -> str:
    """Registra che una lezione e' stata applicata (incrementa used_count)."""
    try:
        return _j(mem.lesson_used(lesson_id, episode_id or None))
    except Exception as e:
        return _err(e)


@mcp.tool(annotations={"title": "Ritira lezione", "readOnlyHint": False})
def memory_retire_lesson(
    lesson_id: int = Field(...),
    reason: str = Field(..., description="Motivo ritiro (obbligatorio)"),
    agent: str = Field(""),
) -> str:
    """Disattiva una lezione superata senza cancellarla (episodio decision)."""
    try:
        a = _agent(agent, write=True)
        with mem.write():
            out = mem.retire_lesson(lesson_id, reason)
            if "error" not in out:
                mem.remember(f"[LEZIONE RITIRATA L{lesson_id}] {reason}",
                             agent=a, kind="decision",
                             tags=["lezione-ritirata"], importance=0.6)
        return _j(_warn_unknown(out, a))
    except Exception as e:
        return _err(e)


# --------------------------------------------------------------------- stato

@mcp.tool(annotations={"title": "Stato (warm layer)", "readOnlyHint": True,
                       "idempotentHint": True})
def memory_get_state(
    agent: str = Field("", description="Agente o vuoto per namespace/globale"),
) -> str:
    """Snapshot compatto a inizio sessione (fatti, lezioni, recenti, working
    state dell'agente e puntatori ep:N). Funzione pura (nessuna scrittura)."""
    try:
        return mem.render_state(agent=agent.strip() or NAMESPACE or None)
    except Exception as e:
        return _err(e)


@mcp.tool(annotations={"title": "Aggiorna working state", "readOnlyHint": False,
                       "idempotentHint": True})
def update_state(
    agent: str = Field("", description="Agente proprietario (vuoto = namespace)"),
    key: str = Field(..., description="current_task|open_loops|blockers|next_step|scratch o custom"),
    value: str = Field(..., description="Valore (vuoto = elimina chiave)"),
    task_id: str = Field("", description="Id task proprietario"),
    ttl_days: float = Field(0, description="Scadenza giorni (0 = mai)"),
) -> str:
    """Aggiorna il working state persistente dell'agente."""
    try:
        a = _agent(agent, write=True)
        return _j(_warn_unknown(mem.update_state(
            a, key, value, task_id=task_id or None, ttl_days=ttl_days or None), a))
    except Exception as e:
        return _err(e)


@mcp.tool(annotations={"title": "Checkpoint di un task", "readOnlyHint": False,
                       "destructiveHint": False})
def memory_task_checkpoint(
    task_id: str = Field("", description="Id task (vuoto = 'default')"),
    status: str = Field("", description="Stato sintetico"),
    summary: str = Field("", description="Riassunto (diventa current_task)"),
    next_step: str = Field("", description="Prossimo passo"),
    resume_condition: str = Field("", description="Condizione per riprendere"),
    blockers: str = Field("", description="Blocchi aperti"),
    open_loops: str = Field("", description="Punti aperti"),
    ttl_days: float = Field(0, description="Scadenza chiavi in giorni (0 = mai)"),
    reason: str = Field("manual", description="compaction|session_end|manual"),
    agent: str = Field("", description="Vuoto = namespace"),
) -> str:
    """Salva in transazione un task incompleto (episodio event + chiavi working state)."""
    try:
        a = _agent(agent, write=True)
        return _j(_warn_unknown(mem.checkpoint_task(
            a, task_id=task_id or "default", status=status, summary=summary,
            next_step=next_step, resume_condition=resume_condition,
            blockers=blockers, open_loops=open_loops,
            ttl_days=ttl_days or None, reason=reason or "manual"), a))
    except Exception as e:
        return _err(e)


@mcp.tool(annotations={"title": "Chiudi un task", "readOnlyHint": False,
                       "destructiveHint": False})
def memory_task_complete(
    task_id: str = Field("", description="Id task (vuoto = 'default')"),
    result: str = Field(..., description="Esito finale e file toccati (obbligatorio)"),
    facts_note: str = Field("", description="Promemoria fatti gia' asseriti"),
    agent: str = Field("", description="Vuoto = namespace"),
) -> str:
    """Chiude atomicamente un task: scrive episodio result e pulisce le sole
    chiavi di working state del task."""
    try:
        a = _agent(agent, write=True)
        return _j(_warn_unknown(mem.complete_task(
            a, task_id=task_id or "default", result=result,
            facts_note=facts_note), a))
    except Exception as e:
        return _err(e)


# --------------------------------------------------------------------- grafo

@mcp.tool(annotations={"title": "Interroga il grafo", "readOnlyHint": True})
def graph_query(
    entity: str = Field(..., description="Nome, alias o chiave entita'"),
    hops: int = Field(1, description="0 = sola entita', 1-3 = vicini collegati", ge=0, le=3),
    as_of_valid: str = Field("", description="ISO YYYY-MM-DD (valid time)"),
    as_of_known: str = Field("", description="ISO YYYY-MM-DD (transaction time)"),
) -> str:
    """Knowledge graph bi-temporale con provenance [ep:id]. as_of_valid filtra
    la validita' nel mondo; as_of_known filtra cio' che era noto a quella data."""
    try:
        ts = _iso_ts(as_of_valid, "as_of_valid") if as_of_valid.strip() else None
        ks = _iso_ts(as_of_known, "as_of_known") if as_of_known.strip() else None
        if hops == 0:
            out = mem.graph.get_entity(entity, include_edges=True, at_time=ts,
                                       known_at=ks)
            return _j(out or {"error": f"Entita' '{entity}' non trovata"})
        out = mem.graph.neighborhood(entity, hops=hops, at_time=ts, known_at=ks)
        if not out["entities"]:
            return _j({"error": f"Entita' '{entity}' non trovata"})
        return _j(out)
    except Exception as e:
        return _err(e)


@mcp.tool(annotations={"title": "Storia di un fatto", "readOnlyHint": True})
def memory_timeline(
    entity: str = Field(..., description="Nome entita'"),
    slot: str = Field("", description="Filtro slot, es. STATE|PRICE (vuoto = tutti)"),
) -> str:
    """Cronologia completa dei fatti di un'entita', inclusi quelli chiusi."""
    try:
        hit = mem.graph.resolve_entity(entity, create=False)
        if not hit:
            return _j({"error": f"Entita' '{entity}' non trovata"})
        fam = mem.graph._family(hit["id"])
        ph = ",".join("?" * len(fam))
        sql = (f"SELECT e.id, e.slot, e.aspect, e.relation, e.value, e.confidence, "
               f"e.valid_at, e.invalid_at, e.valid_until, e.created_at, "
               f"e.expired_at, e.agent, e.source_episode_id, e.provenance_kind, "
               f"e.trust, e.source_kind, e.support_count, e.needs_review "
               f"FROM edges e WHERE e.source_id IN ({ph})")
        params = list(fam)
        if slot.strip():
            sql += " AND e.slot = ?"
            params.append(slot.strip().upper())
        sql += " ORDER BY e.valid_at ASC, e.id ASC"
        rows = []
        for r in mem.con.execute(sql, params):
            d = dict(r)
            d["support_episode_ids"] = mem.graph.support_episode_ids(d["id"])
            rows.append(d)
        return _j({"entity": hit["name"], "history": rows})
    except Exception as e:
        return _err(e)


@mcp.tool(annotations={"title": "Risolvi fusione entita'", "readOnlyHint": False})
def memory_resolve_merge(
    queue_id: int = Field(..., description="Id fusione (da memory_health)"),
    decision: str = Field(..., description="accept | reject | distinct"),
) -> str:
    """Giudica una fusione entita' in coda (accept reversibile, reject, distinct)."""
    try:
        return _j(mem.graph.judge_merge(queue_id, decision=decision))
    except Exception as e:
        return _err(e)


@mcp.tool(annotations={"title": "Revoca alias entita'", "readOnlyHint": False})
def memory_revoke_alias(
    alias: str = Field(..., description="Alias da rimuovere"),
    entity_id: int = Field(0, description="Id entita' (0 = tutte)"),
) -> str:
    """Rimuove un alias entita' errato."""
    try:
        return _j(mem.graph.revoke_alias(alias, entity_id or None))
    except Exception as e:
        return _err(e)


# ------------------------------------------------------------------ diagnosi

@mcp.tool(annotations={"title": "Igiene dell'archivio", "readOnlyHint": True,
                       "idempotentHint": True})
def memory_health() -> str:
    """Metriche di salute, code (merges/proposals), anomalie e stato semantico."""
    try:
        return _j(mem.health())
    except Exception as e:
        return _err(e)


@mcp.tool(annotations={"title": "Statistiche", "readOnlyHint": True,
                       "idempotentHint": True})
def memory_stats() -> str:
    """Dimensioni e contatori dell'archivio."""
    try:
        return _j(mem.stats())
    except Exception as e:
        return _err(e)


@mcp.tool(annotations={"title": "Dossier vivo entita'", "readOnlyHint": True,
                       "idempotentHint": True})
def memory_entity_brief(
    entity: str = Field(..., description="Nome o ID dell'entita'"),
) -> str:
    """Restituisce il dossier vivo dell'entita' con fatti, relazioni e open_loops."""
    try:
        import briefs as _briefs
        b = _briefs.get_entity_brief(mem, entity)
        if not b:
            return _j({"found": False, "entity": entity})
        return _j({"found": True, **b})
    except Exception as e:
        return _err(e)


@mcp.tool(annotations={"title": "Radar scadenze e attese", "readOnlyHint": True,
                       "idempotentHint": True})
def memory_radar(
    include_closed: bool = Field(False, description="True = include voci chiuse/scadute"),
    limit: int = Field(15, description="Numero massimo di voci", ge=1, le=100),
) -> str:
    """Elenca scadenze, preventivi a termine, follow-up aperti e contraddizioni."""
    try:
        import radar as _radar
        return _j(_radar.list_radar(mem, include_closed=include_closed, limit=limit))
    except Exception as e:
        return _err(e)


@mcp.tool(annotations={"title": "Chiudi voce radar", "readOnlyHint": False,
                       "destructiveHint": False})
def memory_close_loop(
    loop_id: int = Field(..., description="Id voce in open_loops (da memory_radar)"),
    status: str = Field("done", description="done | dismissed"),
    reason: str = Field("", description="Motivazione chiusura"),
    agent: str = Field("", description="Vuoto = namespace"),
) -> str:
    """Chiude o archivia una scadenza / follow-up dal radar."""
    try:
        import radar as _radar
        a = _agent(agent, write=True)
        return _j(_warn_unknown(_radar.close_loop(mem, loop_id, status, reason, a), a))
    except Exception as e:
        return _err(e)


@mcp.tool(annotations={"title": "Risolvi fusione lezioni", "readOnlyHint": False,
                       "destructiveHint": False})
def memory_resolve_lesson_merge(
    merge_id: int = Field(..., description="Id proposta in lesson_merges"),
    decision: str = Field(..., description="accept | reject"),
    reason: str = Field("", description="Motivazione"),
    agent: str = Field("", description="Vuoto = namespace"),
) -> str:
    """Approva o rifiuta una fusione di lezioni simili proposta dall'evoluzione."""
    try:
        import lessons_evo as _le
        a = _agent(agent, write=True)
        return _j(_warn_unknown(_le.resolve_lesson_merge(mem, merge_id, decision, a, reason), a))
    except Exception as e:
        return _err(e)


@mcp.tool(annotations={"title": "Consolidazione (sleep cycle)", "readOnlyHint": False})
def memory_consolidate(
    deep: bool = Field(False, description="True = include fase 2 LLM; False = solo fase 1 deterministica"),
) -> str:
    """Esegue il consolidamento (decay, pin, TTL, STATE; fase 2 LLM se deep=True)."""
    try:
        from sleep import SleepCycle
        sc = SleepCycle(mem)
        return _j(sc.run_nightly() if deep else sc.phase1())
    except Exception as e:
        return _err(e)


@mcp.tool(annotations={"title": "Compila contesto", "readOnlyHint": True,
                       "idempotentHint": True})
def compile_context(
    agent: str = Field("", description="Agente target (vuoto = namespace)"),
    task: str = Field("", description="Task corrente"),
    query: str = Field("", description="Query per la sezione recall (vuoto = nessuno)"),
    turns_json: str = Field("", description='Turni come array JSON [{"role":"user","content":"..."}]'),
    budget: int = Field(15000, description="Budget token totale (sul testo reso)", ge=500, le=100000),
    task_id: str = Field("", description="Id task corrente (include task:<id>:*)"),
) -> str:
    """Compila contesto deterministico sotto budget: 'stable' (cacheable) +
    'volatile' (task/recall/turni), con total_tokens, sources e omitted."""
    try:
        turns = json.loads(turns_json) if turns_json.strip() else []
        if not isinstance(turns, list):
            return _j({"error": "turns_json deve essere un array JSON"})
    except json.JSONDecodeError as e:
        return _j({"error": f"turns_json non e' JSON valido: {e}"})
    try:
        ctx = compiler.compile(_agent(agent), task=task or None,
                               query=query or None, turns=turns, budget=budget,
                               task_id=task_id or None)
        return _j(ctx.to_dict())
    except Exception as e:
        return _err(e)


if __name__ == "__main__":
    from pathlib import Path as _Path
    _default_sock = _Path.home() / ".vivamem" / "embed.sock"
    _default_db = (_Path.home() / ".vivamem" / "memory.db").resolve()
    if (os.environ.get("VIVAMEM_EMBED_FAKE", "").strip() != "1"
            and not os.environ.get("VIVAMEM_EMBED_SOCKET", "").strip()
            and _default_sock.exists()
            and _Path(mem.db_path).resolve() == _default_db):
        os.environ["VIVAMEM_EMBED_SOCKET"] = str(_default_sock)
        mem.invalidate_semantic_cache()
    if "--http" in sys.argv:
        import local_http_service
        host_env = os.environ.get("VIVAMEM_HTTP_HOST", "127.0.0.1")
        try:
            host = local_http_service.validate_loopback_host(host_env)
        except ValueError as e:
            sys.stderr.write(f"error: {e}\n")
            raise SystemExit(2)
        port_val = os.environ.get("VIVAMEM_HTTP_PORT", "").strip()
        if "--port" in sys.argv:
            idx = sys.argv.index("--port")
            if idx + 1 >= len(sys.argv):
                sys.stderr.write("error: --port richiede un numero di porta\n")
                raise SystemExit(2)
            port_val = sys.argv[idx + 1]
        try:
            port = local_http_service.validate_port(port_val or str(local_http_service.PORT))
        except ValueError as e:
            sys.stderr.write(f"error: {e}\n")
            raise SystemExit(2)
        # Delega sempre al servizio autenticato (LocalBearerAuth + Studio gateway).
        local_http_service.main(host=host, port=port, mcp_obj=mcp, mem_obj=mem)
    else:
        mcp.run(transport="stdio")
