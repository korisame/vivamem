"""
vivamem_mcp - MCP server per la memoria condivisa VivaMem.

Avvio:
  python server.py                    # stdio (Claude Desktop, MCP clients)
  python server.py --http --port 8765 # streamable HTTP (n8n, agenti remoti)

Env:
  VIVAMEM_DB    percorso del database (default ~/.vivamem/memory.db)
  VIVAMEM_STATE percorso di STATE.md  (default ~/.vivamem/STATE.md)
"""

from __future__ import annotations

import json
import os
import sys

from mcp.server.fastmcp import FastMCP
from pydantic import Field

from compiler import ContextCompiler
from core import VivaMem

mcp = FastMCP("vivamem_mcp")
mem = VivaMem()
compiler = ContextCompiler(mem)

# D16: per-consumer namespace. Set VIVAMEM_NAMESPACE (e.g. 'sales',
# 'travel', 'codex') in the MCP server config of each consumer: empty
# `agent` params default to it. Entities/edges stay SHARED (one world model).
NAMESPACE = os.environ.get("VIVAMEM_NAMESPACE", "").strip()


def _agent(a: str) -> str:
    return a.strip() or NAMESPACE or "unknown"


def _j(x) -> str:
    return json.dumps(x, ensure_ascii=False, indent=1, default=str)


@mcp.tool(annotations={"title": "Salva episodio", "readOnlyHint": False,
                       "destructiveHint": False, "idempotentHint": False})
def memory_remember(
    content: str = Field(..., description="Testo raw da archiviare (messaggio, evento, decisione). Non riassumere: l'archivio e' lossless."),
    agent: str = Field("", description="Nome agente scrivente, es. 'agent-a', 'worker', 'n8n' (vuoto = namespace del server)"),
    kind: str = Field("note", description="note|message|event|decision|error|result"),
    tags: str = Field("", description="Tag separati da virgola, es. 'sales,product-42'"),
    importance: float = Field(0.5, description="0..1; usa >=0.8 per decisioni e accordi", ge=0, le=1),
) -> str:
    """Archivia un episodio nell'archivio permanente (append-only, mai compattato).
    Restituisce l'id, citabile come provenance nei fatti."""
    eid = mem.remember(content, agent=_agent(agent), kind=kind,
                       tags=[t.strip() for t in tags.split(",") if t.strip()],
                       importance=importance)
    return _j({"episode_id": eid})


# D19: tag di episodi "bulk" (dump lossless, checkpoint raw) esclusi dal
# recall di default: sono la rete di sicurezza, non contesto da rileggere.
BULK_TAGS = ["raw", "session-dump", "auto-checkpoint"]
SNIPPET_CHARS = 700          # ~200 token a risultato
EPISODE_MAX_CHARS = 8000     # ~2.3k token a pagina


def _snippet(content: str, limit: int) -> dict:
    """Tronca il contenuto e annota come recuperare il resto."""
    if limit <= 0 or len(content) <= limit:
        return {"content": content}
    return {"content": content[:limit],
            "truncated": True, "full_chars": len(content)}


@mcp.tool(annotations={"title": "Ricerca memoria", "readOnlyHint": True})
def memory_recall(
    query: str = Field(..., description="Parole chiave da cercare (BM25 full-text)"),
    k: int = Field(5, description="Numero risultati", ge=1, le=25),
    agent: str = Field("", description="Filtra per agente (vuoto = tutti)"),
    kind: str = Field("", description="Filtra per tipo (vuoto = tutti)"),
    since_days: float = Field(0, description="Solo episodi degli ultimi N giorni (0 = tutti)"),
    only_namespace: bool = Field(False, description="True = limita al namespace di questo server (default: memoria condivisa tra tutti gli agenti)"),
    include_raw: bool = Field(False, description="True = includi anche i dump bulk (tag raw/session-dump/auto-checkpoint), di default esclusi"),
    snippet_chars: int = Field(SNIPPET_CHARS, description=f"Taglio per risultato in caratteri (0 = contenuto intero). Default {SNIPPET_CHARS}: il dettaglio si recupera con memory_get_episode", ge=0, le=20000),
) -> str:
    """Recupera gli episodi raw piu' rilevanti. Ranking: pertinenza testuale +
    recenza + importanza + frequenza d'uso. Ogni recall rafforza la memoria
    (segnale usato dalla consolidazione). I risultati sono SNIPPET sotto budget:
    per il testo integrale usa memory_get_episode(id)."""
    res = mem.recall(query, k=k,
                     agent=(agent or (NAMESPACE if only_namespace else None)) or None,
                     kind=kind or None, since_days=since_days or None,
                     exclude_tags=None if include_raw else BULK_TAGS)
    if not res:
        return _j({"results": [], "hint": "Nessun match. Prova keyword diverse o memory_get_state."})
    out = []
    for r in res:
        d = vars(r).copy()
        d.update(_snippet(d["content"], snippet_chars))
        out.append(d)
    payload = {"results": out}
    if any(o.get("truncated") for o in out):
        payload["hint"] = "Risultati troncati: testo integrale con memory_get_episode(id, offset=...)."
    return _j(payload)


@mcp.tool(annotations={"title": "Leggi episodio", "readOnlyHint": True, "idempotentHint": True})
def memory_get_episode(
    episode_id: int = Field(..., description="Id dell'episodio (da recall o da puntatori ep:N in STATE.md)"),
    max_chars: int = Field(EPISODE_MAX_CHARS, description=f"Massimo caratteri restituiti (0 = tutto, sconsigliato sui dump). Default {EPISODE_MAX_CHARS}", ge=0, le=200000),
    offset: int = Field(0, description="Offset in caratteri per paginare episodi lunghi", ge=0),
    grep: str = Field("", description="Se valorizzato: invece del testo integrale restituisce solo le righe che contengono la stringa (case-insensitive), con 3 righe di contesto attorno"),
) -> str:
    """Restituisce un episodio raw dato il suo id. Gli episodi lunghi vengono
    paginati (max_chars/offset) o filtrati (grep) per non gonfiare il contesto:
    l'archivio resta integro, cambia solo quanto ne carichi."""
    ep = mem.get_episode(episode_id)
    if not ep:
        return _j({"error": f"Episodio {episode_id} inesistente"})
    content = ep["content"]
    ep["total_chars"] = len(content)
    if grep.strip():
        lines = content.splitlines()
        needle = grep.strip().lower()
        keep: set[int] = set()
        for i, ln in enumerate(lines):
            if needle in ln.lower():
                keep.update(range(max(0, i - 3), min(len(lines), i + 4)))
        if not keep:
            ep["content"] = ""
            ep["grep_matches"] = 0
            ep["hint"] = "Nessuna riga contiene la stringa: riprova con grep diverso o senza grep (paginato)."
            return _j(ep)
        chunks, prev = [], None
        for i in sorted(keep):
            if prev is not None and i > prev + 1:
                chunks.append("[...]")
            chunks.append(lines[i])
            prev = i
        ep["content"] = "\n".join(chunks)
        ep["grep_matches"] = sum(1 for ln in lines if needle in ln.lower())
        return _j(ep)
    if offset:
        content = content[offset:]
    if max_chars and len(content) > max_chars:
        ep["content"] = content[:max_chars]
        ep["truncated"] = True
        ep["next_offset"] = offset + max_chars
        ep["hint"] = f"Troncato a {max_chars} chars: continua con offset={offset + max_chars} o filtra con grep."
    else:
        ep["content"] = content
    return _j(ep)


@mcp.tool(annotations={"title": "Asserisci fatto", "readOnlyHint": False, "destructiveHint": False})
def memory_assert_fact(
    subject: str = Field(..., description="Entita', es. 'customer Rossi', 'product-42 listing'"),
    predicate: str = Field(..., description="Relazione, es. 'prezzo', 'stato', 'preferisce'"),
    object: str = Field(..., description="Valore, es. '850 EUR', 'in trattativa'"),
    confidence: float = Field(0.8, ge=0, le=1),
    agent: str = Field("", description="Vuoto = namespace del server"),
    source_episode_id: int = Field(0, description="Id episodio di provenienza (0 = nessuno)"),
    pinned: bool = Field(False, description="True = sempre visibile in STATE.md"),
) -> str:
    """Upsert temporale: se il fatto (subject,predicate) esiste con altro valore,
    il vecchio viene chiuso con timestamp, non cancellato. La storia resta
    interrogabile con include_history. Cosi' un agente non puo' degradare la
    conoscenza di un altro: puo' solo aggiornarla in modo tracciabile."""
    r = mem.assert_fact(subject, predicate, object, confidence=confidence,
                        agent=_agent(agent), source_episode_id=source_episode_id or None,
                        pinned=pinned)
    return _j(r)


@mcp.tool(annotations={"title": "Leggi fatti", "readOnlyHint": True, "idempotentHint": True})
def memory_get_facts(
    subject: str = Field(..., description="Entita' (match parziale)"),
    include_history: bool = Field(False, description="True = includi fatti superati con il loro periodo di validita'"),
) -> str:
    """Fatti correnti (e opzionalmente storici) su un'entita'."""
    return _j({"facts": mem.get_facts(subject, include_history=include_history)})


@mcp.tool(annotations={"title": "Salva lezione", "readOnlyHint": False})
def memory_add_lesson(
    lesson: str = Field(..., description="Euristica riusabile, es. 'Buyers who ask to pay cash on delivery are almost always scams'"),
    agent: str = Field("", description="Vuoto = namespace del server"),
    scope: str = Field("global", description="'global' oppure nome agente/dominio"),
) -> str:
    """Memorizza una lezione appresa, condivisa tra tutti gli agenti.
    E' il meccanismo di auto-miglioramento: gli errori di un agente
    diventano euristiche per tutti."""
    return _j({"lesson_id": mem.add_lesson(lesson, agent=_agent(agent), scope=scope)})


@mcp.tool(annotations={"title": "Leggi lezioni", "readOnlyHint": True})
def memory_get_lessons(
    scope: str = Field("", description="Filtra per scope (vuoto = solo global + tutte)"),
    limit: int = Field(20, ge=1, le=100),
) -> str:
    """Lezioni attive, ordinate per utilizzo."""
    return _j({"lessons": mem.get_lessons(scope=scope or None, limit=limit)})


@mcp.tool(annotations={"title": "Stato (warm layer)", "readOnlyHint": True})
def memory_get_state(
    agent: str = Field("", description="Vuoto = namespace del server (o vista globale). Nome agente = include il suo working state e le lezioni scoped"),
) -> str:
    """Da chiamare A INIZIO SESSIONE: snapshot compatto (~1-2 KB) di fatti attivi,
    lezioni e puntatori a decisioni recenti. Sostituisce il caricamento dello
    storico completo: e' un indice, i dettagli si recuperano con recall/get_episode."""
    return mem.generate_state(agent=agent.strip() or NAMESPACE or None)


@mcp.tool(annotations={"title": "Aggiorna working state", "readOnlyHint": False, "idempotentHint": True})
def update_state(
    agent: str = Field("", description="Nome agente proprietario (vuoto = namespace del server)"),
    key: str = Field(..., description="Chiave: current_task|open_loops|blockers|next_step|scratch o custom"),
    value: str = Field(..., description="Nuovo valore (sostituisce il precedente). Stringa vuota = cancella la chiave"),
) -> str:
    """Working memory per agente: la foto CORRENTE (task, open loops, blocchi),
    aggiornata in place. Sopravvive a restart e /clear: a inizio sessione torna
    nello STATE per-agente. Lo storico non sta qui (usa memory_remember per i
    checkpoint): solo l'ultima versione."""
    return _j(mem.update_state(_agent(agent), key, value))


@mcp.tool(annotations={"title": "Consolidazione (sleep cycle)", "readOnlyHint": False})
def memory_consolidate(
    deep: bool = Field(False, description="True = include la fase 2 LLM (promozione episodico->semantico via CLI abbonamento, ~1-3 min). False = solo fase 1 deterministica (veloce)"),
) -> str:
    """Ciclo di consolidazione da eseguire in idle (o via cron): promuove i
    fatti caldi, ritira lezioni inutilizzate, rigenera STATE.md globale e
    per-agente, WAL checkpoint. Con deep=true un modello economico estrae
    edges/lezioni dagli episodi recenti (proposte tracciate, confidence cap
    0.6, mai cancellazioni). Non tocca mai gli episodi raw."""
    from sleep import SleepCycle
    sc = SleepCycle(mem)
    return _j(sc.run_nightly() if deep else sc.phase1())


@mcp.tool(annotations={"title": "Interroga il grafo", "readOnlyHint": True})
def graph_query(
    entity: str = Field(..., description="Nome entita' (resolution automatica: alias, nome normalizzato) es. 'customer Rossi', 'flight AZ1234'"),
    hops: int = Field(1, description="Profondita' vicinato: 0 = solo l'entita' con i suoi edges, 1-3 = entita' collegate", ge=0, le=3),
    at_time: str = Field("", description="Query point-in-time, ISO date 'YYYY-MM-DD' (vuoto = conoscenza attuale): cosa sapevamo a quella data"),
) -> str:
    """Knowledge graph temporale: entita' tipizzate (client, product, order,
    travel, agent, project) e relazioni bi-temporali con provenance [ep:id].
    I fatti contraddetti non vengono cancellati: vengono chiusi con timestamp,
    quindi at_time permette audit retrospettivi."""
    ts = None
    if at_time.strip():
        import time as _t
        ts = _t.mktime(_t.strptime(at_time.strip(), "%Y-%m-%d")) + 86399
    if hops == 0:
        out = mem.graph.get_entity(entity, include_edges=True, at_time=ts)
        return _j(out or {"error": f"Entita' '{entity}' non trovata"})
    out = mem.graph.neighborhood(entity, hops=hops, at_time=ts)
    if not out["entities"]:
        return _j({"error": f"Entita' '{entity}' non trovata"})
    return _j(out)


@mcp.tool(annotations={"title": "Compila contesto", "readOnlyHint": True, "idempotentHint": True})
def compile_context(
    agent: str = Field("", description="Nome agente per cui compilare (vuoto = namespace del server)"),
    task: str = Field("", description="Task frame corrente: obiettivo, vincoli, condizione di completamento"),
    query: str = Field("", description="Query di retrieval per la sezione recall (vuoto = nessun recall)"),
    turns_json: str = Field("", description='Ultimi turni come JSON array, es. [{"role":"user","content":"..."}] (vuoto = nessuno)'),
    budget: int = Field(15000, description="Budget token totale", ge=500, le=100000),
) -> str:
    """Compila il contesto come ARTEFATTO DETERMINISTICO sotto budget token fisso.
    Output: 'stable' (protocol+lessons+facts, byte-stabile, da iniettare a inizio
    sessione per il prompt caching) + 'volatile' (task+recall+turni+recite, per
    turno). Funzione pura: non scrive mai sul DB. stable_hash verifica la
    stabilita' del prefisso tra chiamate."""
    turns = json.loads(turns_json) if turns_json.strip() else []
    ctx = compiler.compile(_agent(agent), task=task or None, query=query or None,
                           turns=turns, budget=budget)
    return _j(ctx.to_dict())


@mcp.tool(annotations={"title": "Statistiche", "readOnlyHint": True, "idempotentHint": True})
def memory_stats() -> str:
    """Dimensioni e contatori dell'archivio."""
    return _j(mem.stats())


if __name__ == "__main__":
    if "--http" in sys.argv:
        port = 8765
        if "--port" in sys.argv:
            port = int(sys.argv[sys.argv.index("--port") + 1])
        mcp.settings.host = "0.0.0.0"
        mcp.settings.port = port
        mcp.run(transport="streamable-http")
    else:
        mcp.run(transport="stdio")
