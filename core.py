"""
VivaMem - Memoria condivisa persistente per agenti AI.

Architettura a 3 livelli:
  HOT   : il contesto dell'agente (non gestito qui)
  WARM  : STATE.md auto-generato (~1-2 KB) caricato a inizio sessione
  COLD  : SQLite append-only (episodi raw, mai compattati) + fatti temporali

Principi:
  - Gli episodi NON vengono mai riassunti/eliminati: zero perdita di dettaglio.
  - I fatti hanno validita' temporale (valid_from/valid_to) e provenance.
  - La consolidazione ("sleep cycle") riorganizza solo il livello WARM
    e i punteggi, mai i dati raw.
  - SQLite WAL: multi-agente concorrente, zero infrastruttura, gira su un Pi.
"""

from __future__ import annotations

import json
import math
import os
import re
import sqlite3
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Optional

DEFAULT_DB = os.environ.get("VIVAMEM_DB", str(Path.home() / ".vivamem" / "memory.db"))
DEFAULT_STATE = os.environ.get("VIVAMEM_STATE", str(Path.home() / ".vivamem" / "STATE.md"))

SCHEMA = """
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;

CREATE TABLE IF NOT EXISTS episodes (
    id          INTEGER PRIMARY KEY,
    ts          REAL NOT NULL,                -- epoch seconds
    agent       TEXT NOT NULL DEFAULT 'unknown',
    kind        TEXT NOT NULL DEFAULT 'note', -- note|message|event|decision|error|result
    content     TEXT NOT NULL,
    tags        TEXT NOT NULL DEFAULT '',     -- csv
    importance  REAL NOT NULL DEFAULT 0.5,    -- 0..1 dichiarata alla scrittura
    access_count INTEGER NOT NULL DEFAULT 0,
    last_access REAL
);

CREATE VIRTUAL TABLE IF NOT EXISTS episodes_fts USING fts5(
    content, tags, content='episodes', content_rowid='id', tokenize='unicode61'
);

CREATE TRIGGER IF NOT EXISTS episodes_ai AFTER INSERT ON episodes BEGIN
    INSERT INTO episodes_fts(rowid, content, tags) VALUES (new.id, new.content, new.tags);
END;

CREATE TABLE IF NOT EXISTS facts (
    id          INTEGER PRIMARY KEY,
    subject     TEXT NOT NULL,
    predicate   TEXT NOT NULL,
    object      TEXT NOT NULL,
    confidence  REAL NOT NULL DEFAULT 0.8,
    valid_from  REAL NOT NULL,
    valid_to    REAL,                          -- NULL = ancora valido
    source_episode_id INTEGER,
    agent       TEXT NOT NULL DEFAULT 'unknown',
    pinned      INTEGER NOT NULL DEFAULT 0     -- 1 = sempre in STATE.md
);
CREATE INDEX IF NOT EXISTS idx_facts_subject ON facts(subject, valid_to);
CREATE INDEX IF NOT EXISTS idx_facts_active  ON facts(valid_to) WHERE valid_to IS NULL;

CREATE TABLE IF NOT EXISTS lessons (
    id          INTEGER PRIMARY KEY,
    ts          REAL NOT NULL,
    agent       TEXT NOT NULL,
    scope       TEXT NOT NULL DEFAULT 'global', -- global|<nome agente>|<dominio>
    lesson      TEXT NOT NULL,                  -- euristica appresa, riusabile
    hits        INTEGER NOT NULL DEFAULT 0,
    active      INTEGER NOT NULL DEFAULT 1
);

CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY, value TEXT
);

CREATE TABLE IF NOT EXISTS agent_state (
    agent      TEXT NOT NULL,
    key        TEXT NOT NULL,   -- current_task|open_loops|blockers|next_step|scratch|...
    value      TEXT NOT NULL,
    updated_at REAL NOT NULL,
    PRIMARY KEY (agent, key)
);
"""

STALE_AFTER_DAYS = 7  # D9: working-state keys older than this get a marker

_STOP = {"il", "lo", "la", "i", "gli", "le", "un", "una", "di", "a", "da", "in",
         "con", "su", "per", "tra", "fra", "e", "che", "the", "a", "an", "of",
         "to", "and", "is", "are", "was", "for", "on", "at"}


def _fts_query(text: str) -> str:
    """Query FTS5 robusta: token OR, niente errori di sintassi da input libero."""
    tokens = [t for t in re.findall(r"\w+", text.lower()) if len(t) > 1 and t not in _STOP]
    if not tokens:
        return '""'
    return " OR ".join(f'"{t}"' for t in tokens[:12])


@dataclass
class RecallResult:
    id: int
    ts: float
    agent: str
    kind: str
    content: str
    tags: str
    score: float


class VivaMem:
    def __init__(self, db_path: str = DEFAULT_DB, state_path: str = DEFAULT_STATE):
        self.db_path = db_path
        self.state_path = state_path
        Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        self.con = sqlite3.connect(db_path, check_same_thread=False)
        self.con.row_factory = sqlite3.Row
        self.con.executescript(SCHEMA)
        self.con.commit()
        from graph import Graph  # late import: graph.py depends on this module's db
        self.graph = Graph(self.con)
        self.graph.migrate_facts()  # idempotent (meta flag); legacy table kept as backup

    # ---------------------------------------------------------------- episodi

    def remember(self, content: str, agent: str = "unknown", kind: str = "note",
                 tags: list[str] | None = None, importance: float = 0.5) -> int:
        cur = self.con.execute(
            "INSERT INTO episodes (ts, agent, kind, content, tags, importance) "
            "VALUES (?,?,?,?,?,?)",
            (time.time(), agent, kind, content.strip(),
             ",".join(tags or []), max(0.0, min(1.0, importance))),
        )
        self.con.commit()
        return cur.lastrowid

    def recall(self, query: str, k: int = 5, agent: str | None = None,
               kind: str | None = None, since_days: float | None = None,
               exclude_tags: list[str] | None = None
               ) -> list[RecallResult]:
        """BM25 + recency + importanza + frequenza d'uso. Logga gli accessi
        (il segnale di utilizzo alimenta la consolidazione)."""
        sql = """
            SELECT e.id, e.ts, e.agent, e.kind, e.content, e.tags, e.importance,
                   e.access_count, bm25(episodes_fts) AS rank
            FROM episodes_fts f JOIN episodes e ON e.id = f.rowid
            WHERE episodes_fts MATCH ?
        """
        params: list[Any] = [_fts_query(query)]
        if agent:
            sql += " AND e.agent = ?"; params.append(agent)
        if kind:
            sql += " AND e.kind = ?"; params.append(kind)
        if since_days:
            sql += " AND e.ts >= ?"; params.append(time.time() - since_days * 86400)
        for t in exclude_tags or []:
            sql += " AND (',' || e.tags || ',') NOT LIKE ?"
            params.append(f"%,{t.strip()},%")
        sql += " ORDER BY rank LIMIT ?"
        params.append(max(k * 4, 20))

        now = time.time()
        scored: list[RecallResult] = []
        for r in self.con.execute(sql, params):
            age_days = (now - r["ts"]) / 86400
            recency = math.exp(-age_days / 30)            # half-life ~3 settimane
            usage = math.log1p(r["access_count"]) / 5
            text_rel = -r["rank"]                          # bm25: piu' negativo = meglio
            score = text_rel + 2.0 * recency + 1.5 * r["importance"] + usage
            scored.append(RecallResult(r["id"], r["ts"], r["agent"], r["kind"],
                                       r["content"], r["tags"], round(score, 3)))
        scored.sort(key=lambda x: x.score, reverse=True)
        top = scored[:k]
        if top:
            self.con.executemany(
                "UPDATE episodes SET access_count=access_count+1, last_access=? WHERE id=?",
                [(now, t.id) for t in top])
            self.con.commit()
        return top

    def get_episode(self, episode_id: int) -> Optional[dict]:
        r = self.con.execute("SELECT * FROM episodes WHERE id=?", (episode_id,)).fetchone()
        return dict(r) if r else None

    # ------------------------------------------------------------------ fatti

    def assert_fact(self, subject: str, predicate: str, obj: str,
                    confidence: float = 0.8, agent: str = "unknown",
                    source_episode_id: int | None = None, pinned: bool = False) -> dict:
        """Shim compatibile (VivaMem 2.0, D4): scrive nel knowledge graph.
        Il subject viene risolto in un'entita' (resolution deterministica),
        il predicate diventa una relation, l'object un valore letterale.
        Semantica invariata: upsert temporale, mai cancellazioni."""
        return self.graph.assert_edge(
            source=subject.strip(), relation=predicate, value=obj.strip(),
            confidence=confidence, agent=agent,
            source_episode_id=source_episode_id, pinned=pinned)

    def get_facts(self, subject: str, include_history: bool = False) -> list[dict]:
        """Shim compatibile (D4): legge dal grafo, restituisce la vecchia
        forma {subject, predicate, object, valid_from, valid_to, ...}."""
        tf = "" if include_history else \
             "AND e.invalid_at IS NULL AND e.expired_at IS NULL"
        rows = self.con.execute(
            f"SELECT e.id, s.name AS subject, e.relation, e.value, "
            f"t.name AS target_name, e.confidence, e.valid_at, e.invalid_at, "
            f"e.source_episode_id, e.agent, e.pinned "
            f"FROM edges e JOIN entities s ON s.id = e.source_id "
            f"LEFT JOIN entities t ON t.id = e.target_id "
            f"WHERE (s.name LIKE ? OR s.name_norm LIKE ?) {tf} "
            f"ORDER BY e.valid_at DESC",
            (f"%{subject}%", f"%{subject.lower().strip()}%")).fetchall()
        return [{"id": r["id"], "subject": r["subject"],
                 "predicate": r["relation"].lower().replace("_", " "),
                 "object": r["value"] if r["value"] is not None else r["target_name"],
                 "confidence": r["confidence"], "valid_from": r["valid_at"],
                 "valid_to": r["invalid_at"],
                 "source_episode_id": r["source_episode_id"],
                 "agent": r["agent"], "pinned": r["pinned"]} for r in rows]

    # ----------------------------------------------------------------- lezioni

    def add_lesson(self, lesson: str, agent: str = "unknown", scope: str = "global") -> int:
        cur = self.con.execute(
            "INSERT INTO lessons (ts, agent, scope, lesson) VALUES (?,?,?,?)",
            (time.time(), agent, scope, lesson.strip()))
        self.con.commit()
        return cur.lastrowid

    def get_lessons(self, scope: str | None = None, limit: int = 20) -> list[dict]:
        sql = "SELECT * FROM lessons WHERE active=1"
        params: list[Any] = []
        if scope:
            sql += " AND (scope='global' OR scope=?)"; params.append(scope)
        sql += " ORDER BY hits DESC, ts DESC LIMIT ?"; params.append(limit)
        rows = [dict(r) for r in self.con.execute(sql, params)]
        if rows:
            self.con.executemany("UPDATE lessons SET hits=hits+1 WHERE id=?",
                                 [(r["id"],) for r in rows])
            self.con.commit()
        return rows

    # -------------------------------------------------- working state (c3)

    def update_state(self, agent: str, key: str, value: str) -> dict:
        """Working memory per agente (LangMem profile semantics): update in
        place, niente storico qui (i checkpoint stanno negli episodi).
        value vuoto = cancella la chiave."""
        agent, key = agent.strip(), key.strip()
        if not value.strip():
            self.con.execute("DELETE FROM agent_state WHERE agent=? AND key=?",
                             (agent, key))
            self.con.commit()
            return {"agent": agent, "key": key, "status": "deleted"}
        self.con.execute(
            "INSERT INTO agent_state (agent, key, value, updated_at) "
            "VALUES (?,?,?,?) ON CONFLICT(agent, key) DO UPDATE SET "
            "value=excluded.value, updated_at=excluded.updated_at",
            (agent, key, value.strip(), time.time()))
        self.con.commit()
        return {"agent": agent, "key": key, "status": "set"}

    def get_agent_state(self, agent: str) -> list[dict]:
        return [dict(r) for r in self.con.execute(
            "SELECT key, value, updated_at FROM agent_state WHERE agent=? "
            "ORDER BY key ASC", (agent,))]

    # ----------------------------------------------------------- sleep cycle

    def consolidate(self) -> dict:
        """Ciclo di consolidazione (eseguire in idle / cron):
        1. Promuove a 'pinned' i fatti il cui soggetto compare in episodi caldi.
        2. Disattiva lezioni mai usate da >90gg (recuperabili, non cancellate).
        3. Rigenera STATE.md.
        Non tocca MAI gli episodi raw."""
        now = time.time()
        hot = self.con.execute(
            "SELECT content FROM episodes WHERE access_count >= 3 "
            "AND ts >= ? ORDER BY access_count DESC LIMIT 50",
            (now - 60 * 86400,)).fetchall()
        hot_text = " ".join(r["content"].lower() for r in hot)

        promoted = 0
        for f in self.con.execute(
                "SELECT e.id, s.name AS subject FROM edges e "
                "JOIN entities s ON s.id = e.source_id "
                "WHERE e.invalid_at IS NULL AND e.expired_at IS NULL AND e.pinned=0"):
            if f["subject"].lower() in hot_text:
                self.con.execute("UPDATE edges SET pinned=1 WHERE id=?", (f["id"],))
                promoted += 1

        cur = self.con.execute(
            "UPDATE lessons SET active=0 WHERE active=1 AND hits=0 AND ts < ?",
            (now - 90 * 86400,))
        retired = cur.rowcount
        self.con.execute(
            "INSERT OR REPLACE INTO meta (key, value) VALUES ('last_consolidation', ?)",
            (str(now),))
        self.con.commit()
        state = self.generate_state()
        return {"facts_promoted": promoted, "lessons_retired": retired,
                "state_bytes": len(state.encode()), "state_path": self.state_path}

    # -------------------------------------------------------------- STATE.md

    def generate_state(self, max_facts: int = 24, max_lessons: int = 12,
                       max_recent: int = 6, agent: str | None = None) -> str:
        """Livello WARM: snapshot compatto. E' un INDICE con puntatori (id),
        non un sostituto degli episodi.

        Formato CACHE-SAFE (VivaMem 2.0, decisione D2): niente timestamp di
        generazione, ordinamenti solo su chiavi immutabili (id, subject), mai
        su segnali dinamici (hits, confidence aggiornata). Stesso stato del
        DB = stesso output byte-per-byte, cosi' il blocco resta stabile per
        il prompt caching.

        agent=None: vista GLOBALE -> self.state_path (come sempre).
        agent='x' (D8): vista per-agente -> ~/.vivamem/state/STATE-x.md,
        con working state dell'agente (D7) e lezioni scoped."""
        lines = [f"# STATE: memoria condivisa (auto-generato)"
                 + (f" + working state di {agent}" if agent else ""),
                 "Recupero dettagli: memory_recall(query) | memory_get_episode(id)", ""]

        if agent:
            ws = self.get_agent_state(agent)
            if ws:
                now = time.time()
                lines.append(f"## Working state ({agent})")
                for w in ws:
                    age_d = (now - w["updated_at"]) / 86400
                    stale = (f" (stale, set {int(age_d)}d ago)"
                             if age_d > STALE_AFTER_DAYS else "")
                    lines.append(f"- {w['key']}: {w['value']}{stale}")
                lines.append("")

        facts = self.con.execute(
            "SELECT e.*, s.name AS subject, t.name AS target_name "
            "FROM edges e JOIN entities s ON s.id = e.source_id "
            "LEFT JOIN entities t ON t.id = e.target_id "
            "WHERE e.invalid_at IS NULL AND e.expired_at IS NULL "
            "ORDER BY e.pinned DESC, s.name ASC, e.relation ASC, e.id ASC LIMIT ?",
            (max_facts,)).fetchall()
        if facts:
            lines.append("## Fatti attivi")
            for f in facts:
                src = f" [ep:{f['source_episode_id']}]" if f["source_episode_id"] else ""
                pin = "📌 " if f["pinned"] else ""
                obj = f["value"] if f["value"] is not None else (f["target_name"] or "?")
                if len(obj) > 140:
                    obj = obj[:140].rsplit(" ", 1)[0] + "..."
                pred = f["relation"].lower().replace("_", " ")
                lines.append(f"- {pin}{f['subject']} → {pred}: {obj}"
                             f" (c={f['confidence']:.1f}){src}")
            lines.append("")

        if agent:
            lessons = self.con.execute(
                "SELECT * FROM lessons WHERE active=1 AND (scope='global' OR scope=?) "
                "ORDER BY id ASC LIMIT ?", (agent, max_lessons)).fetchall()
        else:
            lessons = self.con.execute(
                "SELECT * FROM lessons WHERE active=1 ORDER BY id ASC LIMIT ?",
                (max_lessons,)).fetchall()
        if lessons:
            lines.append("## Lezioni apprese (testo pieno: memory_get_lessons)")
            for l in lessons:
                t = l["lesson"]
                if len(t) > 240:
                    t = t[:240].rsplit(" ", 1)[0] + "..."
                lines.append(f"- [{l['scope']}] {t}")
            lines.append("")

        recent = self.con.execute(
            "SELECT id, ts, agent, kind, substr(content,1,140) AS c FROM episodes "
            "WHERE kind IN ('decision','error') ORDER BY id DESC LIMIT ?",
            (max_recent,)).fetchall()
        if recent:
            lines.append("## Decisioni ed errori recenti (puntatori)")
            for r in recent:
                d = time.strftime("%m-%d", time.localtime(r["ts"]))
                lines.append(f"- [{d}|{r['agent']}|{r['kind']}|ep:{r['id']}] {r['c']}")
            lines.append("")

        n_ep = self.con.execute("SELECT COUNT(*) c FROM episodes").fetchone()["c"]
        n_f = self.con.execute(
            "SELECT COUNT(*) c FROM edges WHERE invalid_at IS NULL "
            "AND expired_at IS NULL").fetchone()["c"]
        lines.append(f"_Archivio: {n_ep} episodi raw (mai compattati), {n_f} fatti attivi._")

        state = "\n".join(lines)
        if agent:
            out = Path(self.state_path).parent / "state" / f"STATE-{agent}.md"
        else:
            out = Path(self.state_path)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(state, encoding="utf-8")
        return state

    def stats(self) -> dict:
        q = lambda s: self.con.execute(s).fetchone()[0]
        return {
            "db_path": self.db_path,
            "db_size_kb": round(Path(self.db_path).stat().st_size / 1024, 1),
            "episodes": q("SELECT COUNT(*) FROM episodes"),
            "facts_active": q("SELECT COUNT(*) FROM edges WHERE invalid_at IS NULL AND expired_at IS NULL"),
            "facts_historical": q("SELECT COUNT(*) FROM edges WHERE invalid_at IS NOT NULL OR expired_at IS NOT NULL"),
            "entities": q("SELECT COUNT(*) FROM entities WHERE merged_into IS NULL"),
            "pending_merges": q("SELECT COUNT(*) FROM merge_queue WHERE status='pending'"),
            "lessons_active": q("SELECT COUNT(*) FROM lessons WHERE active=1"),
            "agents": [r[0] for r in self.con.execute(
                "SELECT DISTINCT agent FROM episodes")],
        }
