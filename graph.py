"""
graph.py - VivaMem 2.0 Temporal Knowledge Graph (component 2).

Typed entities + bi-temporal edges on pure SQLite. No Neo4j, no embeddings,
no LLM calls: entity resolution is deterministic (strong keys, learned
aliases, normalized names, difflib fuzzy with a flag-don't-merge gray zone).

Temporal semantics (Zep-style "new info wins"):
  - valid_at / invalid_at : valid time (when true in the world)
  - created_at / expired_at : transaction time (when we learned / retracted)
  - never UPDATE in place, never DELETE: contradictions close the old edge.

Decisions D4/D5/D6: old `facts` table migrated into the graph,
fuzzy thresholds 0.92 auto / 0.80..0.92 queued, full bi-temporal.
"""

from __future__ import annotations

import difflib
import json
import re
import time
import unicodedata
from typing import Any, Optional

GRAPH_SCHEMA = """
CREATE TABLE IF NOT EXISTS entities (
    id          INTEGER PRIMARY KEY,
    name        TEXT NOT NULL,
    name_norm   TEXT NOT NULL,
    type        TEXT NOT NULL DEFAULT 'other',
    summary     TEXT NOT NULL DEFAULT '',
    attributes  TEXT NOT NULL DEFAULT '{}',
    created_at  REAL NOT NULL,
    source_episode_id INTEGER,
    merged_into INTEGER
);
CREATE INDEX IF NOT EXISTS idx_entities_norm ON entities(name_norm);

CREATE TABLE IF NOT EXISTS entity_keys (
    entity_id  INTEGER NOT NULL,
    key_type   TEXT NOT NULL,
    key_value  TEXT NOT NULL,
    UNIQUE(key_type, key_value)
);

CREATE TABLE IF NOT EXISTS aliases (
    alias_norm TEXT NOT NULL,
    entity_id  INTEGER NOT NULL,
    source_episode_id INTEGER,
    UNIQUE(alias_norm, entity_id)
);

CREATE TABLE IF NOT EXISTS edges (
    id          INTEGER PRIMARY KEY,
    source_id   INTEGER NOT NULL,
    relation    TEXT NOT NULL,
    target_id   INTEGER,
    value       TEXT,
    fact        TEXT NOT NULL,
    confidence  REAL NOT NULL DEFAULT 0.8,
    valid_at    REAL,
    invalid_at  REAL,
    created_at  REAL NOT NULL,
    expired_at  REAL,
    agent       TEXT NOT NULL DEFAULT 'unknown',
    source_episode_id INTEGER,
    pinned      INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_edges_source ON edges(source_id, invalid_at);
CREATE INDEX IF NOT EXISTS idx_edges_target ON edges(target_id, invalid_at);
CREATE INDEX IF NOT EXISTS idx_edges_rel    ON edges(relation);

CREATE TABLE IF NOT EXISTS merge_queue (
    id     INTEGER PRIMARY KEY,
    a      INTEGER NOT NULL,
    b      INTEGER NOT NULL,
    score  REAL NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    UNIQUE(a, b)
);
"""

AUTO_MERGE = 0.92
QUEUE_MIN = 0.80

_TYPE_HINTS = [
    ("client", ("cliente", "client", "customer", "buyer")),
    ("product", ("listing", "prodotto", "product", "item", "gadget",
                 "device", "widget", "sku")),
    ("order", ("ordine", "order", "quote", "quotazione")),
    ("travel", ("volo", "flight", "hotel", "treno", "viaggio", "trip")),
    ("agent", ("agente", "agent", "bot")),
    ("project", ("progetto", "project")),
]


def normalize(name: str) -> str:
    """NFKD, lowercase, strip accents/punctuation/emoji/@, collapse spaces."""
    s = unicodedata.normalize("NFKD", name)
    s = "".join(c for c in s if not unicodedata.combining(c))
    s = s.lower().replace("@", " ")
    s = re.sub(r"[^\w\s]", " ", s)
    return " ".join(s.split())


def infer_type(name: str) -> str:
    low = name.lower()
    for t, words in _TYPE_HINTS:
        if any(w in low for w in words):
            return t
    return "other"


def _key_norm(v: str) -> str:
    """Strong keys compare on alphanumerics only: '+1 555 0199' == '15550199'."""
    return re.sub(r"\W+", "", str(v).lower())


def _token_set_ratio(a: str, b: str) -> float:
    """Similarity for entity names. Rules on top of difflib:
    - token-subset boost: 'jane doe' is contained in 'customer jane doe'
      (>=2 shared tokens) => 0.95, lookups find qualified names;
    - numeric guard: differing digit tokens ('ORD-1042' vs 'ORD-1043',
      'numero 5' vs 'numero 15') cap the score below auto-merge: numbers
      are identifiers, never fuzz them together."""
    ta, tb = set(a.split()), set(b.split())
    sa, sb = " ".join(sorted(ta)), " ".join(sorted(tb))
    score = max(difflib.SequenceMatcher(None, a, b).ratio(),
                difflib.SequenceMatcher(None, sa, sb).ratio())
    small, big = (ta, tb) if len(ta) <= len(tb) else (tb, ta)
    if len(small) >= 2 and small <= big:
        score = max(score, 0.95)
    na = {t for t in ta if any(c.isdigit() for c in t)}
    nb = {t for t in tb if any(c.isdigit() for c in t)}
    if na != nb:
        score = min(score, 0.85)
    return score


# 1-to-1 relations: a new value supersedes the active one (new info wins)
EXCLUSIVE_RELATIONS_DEFAULT = True  # every (source, relation) is 1-to-1 unless...
MULTI_RELATIONS = {"ORDERED", "INTERESTED_IN", "CONTACTED", "RELATED_TO",
                   "VISITED", "MENTIONS"}


class Graph:
    """Operates on the SAME sqlite connection as VivaMem (shared WAL db)."""

    def __init__(self, con):
        self.con = con
        self.con.executescript(GRAPH_SCHEMA)
        self.con.commit()

    # ------------------------------------------------------------ resolve

    def _canonical(self, eid: int) -> int:
        seen = set()
        while True:
            r = self.con.execute("SELECT merged_into FROM entities WHERE id=?",
                                 (eid,)).fetchone()
            if not r or r["merged_into"] is None or eid in seen:
                return eid
            seen.add(eid)
            eid = r["merged_into"]

    def resolve_entity(self, name: str, type: str | None = None,
                       keys: dict[str, str] | None = None,
                       agent: str = "unknown",
                       source_episode_id: int | None = None,
                       create: bool = True) -> Optional[dict]:
        """Deterministic 5-tier resolution. Returns {id, status, name}.
        status: matched_key|matched_alias|matched_norm|merged_fuzzy|created|not_found
        Concurrency-safe: create path runs under BEGIN IMMEDIATE.
        With create=False (pure lookup, e.g. graph_query): searches across
        ALL types and never writes (no alias learning)."""
        norm = normalize(name)
        etype = type or infer_type(name)
        keys = {k: _key_norm(v) for k, v in (keys or {}).items()}

        # tier 1: strong keys
        for kt, kv in keys.items():
            r = self.con.execute(
                "SELECT entity_id FROM entity_keys WHERE key_type=? AND key_value=?",
                (kt, kv)).fetchone()
            if r:
                eid = self._canonical(r["entity_id"])
                if create:
                    self._learn(eid, norm, keys, source_episode_id)
                return self._hit(eid, "matched_key")
        # tier 2: learned alias
        r = self.con.execute(
            "SELECT entity_id FROM aliases WHERE alias_norm=? LIMIT 1", (norm,)).fetchone()
        if r:
            eid = self._canonical(r["entity_id"])
            if create:
                self._learn(eid, None, keys, source_episode_id)
            return self._hit(eid, "matched_alias")
        # tier 3: exact normalized name (canonical only; type-blocked on writes)
        tq = ("SELECT id FROM entities WHERE name_norm=? AND type=? "
              "AND merged_into IS NULL LIMIT 1") if create else \
             ("SELECT id FROM entities WHERE name_norm=? "
              "AND merged_into IS NULL LIMIT 1")
        r = self.con.execute(tq, (norm, etype) if create else (norm,)).fetchone()
        if r:
            if create:
                self._learn(r["id"], None, keys, source_episode_id)
            return self._hit(r["id"], "matched_norm")
        # tier 4/5: fuzzy (blocking: same type on writes, all types on lookup)
        fq = ("SELECT id, name_norm FROM entities WHERE type=? "
              "AND merged_into IS NULL") if create else \
             ("SELECT id, name_norm FROM entities WHERE merged_into IS NULL")
        best, best_score = None, 0.0
        for cand in self.con.execute(fq, (etype,) if create else ()):
            s = _token_set_ratio(norm, cand["name_norm"])
            if s > best_score:
                best, best_score = cand["id"], s
        if best and best_score >= AUTO_MERGE:
            if create:
                self._learn(best, norm, keys, source_episode_id)
            return self._hit(best, "merged_fuzzy")
        if not create:
            return None
        # create (serialized; re-check norm match inside the write lock)
        self.con.commit()  # close any implicit transaction before explicit BEGIN
        self.con.execute("BEGIN IMMEDIATE")
        try:
            r = self.con.execute(
                "SELECT id FROM entities WHERE name_norm=? AND type=? "
                "AND merged_into IS NULL LIMIT 1", (norm, etype)).fetchone()
            if r:
                self.con.commit()
                self._learn(r["id"], None, keys, source_episode_id)
                return self._hit(r["id"], "matched_norm")
            cur = self.con.execute(
                "INSERT INTO entities (name, name_norm, type, created_at, "
                "source_episode_id) VALUES (?,?,?,?,?)",
                (name.strip(), norm, etype, time.time(), source_episode_id))
            eid = cur.lastrowid
            for kt, kv in keys.items():
                self.con.execute(
                    "INSERT OR IGNORE INTO entity_keys (entity_id, key_type, "
                    "key_value) VALUES (?,?,?)", (eid, kt, kv))
            if best and best_score >= QUEUE_MIN:
                a, b = sorted((eid, best))
                self.con.execute(
                    "INSERT OR IGNORE INTO merge_queue (a, b, score) VALUES (?,?,?)",
                    (a, b, round(best_score, 3)))
            self.con.commit()
            return self._hit(eid, "created")
        except Exception:
            self.con.rollback()
            raise

    def _learn(self, eid: int, alias_norm: str | None,
               keys: dict[str, str], source_episode_id: int | None):
        if alias_norm:
            self.con.execute(
                "INSERT OR IGNORE INTO aliases (alias_norm, entity_id, "
                "source_episode_id) VALUES (?,?,?)",
                (alias_norm, eid, source_episode_id))
        for kt, kv in (keys or {}).items():
            self.con.execute(
                "INSERT OR IGNORE INTO entity_keys (entity_id, key_type, "
                "key_value) VALUES (?,?,?)", (eid, kt, kv))
        self.con.commit()

    def _hit(self, eid: int, status: str) -> dict:
        r = self.con.execute("SELECT name FROM entities WHERE id=?", (eid,)).fetchone()
        return {"id": eid, "status": status, "name": r["name"] if r else None}

    # -------------------------------------------------------------- edges

    def assert_edge(self, source: int | str, relation: str,
                    target: int | str | None = None, value: str | None = None,
                    fact: str | None = None, confidence: float = 0.8,
                    valid_at: float | None = None, agent: str = "unknown",
                    source_episode_id: int | None = None,
                    pinned: bool = False) -> dict:
        """Bi-temporal upsert. 1-to-1 relations supersede (new info wins);
        relations in MULTI_RELATIONS accumulate."""
        now = time.time()
        valid_at = valid_at or now
        sid = source if isinstance(source, int) else self.resolve_entity(
            source, agent=agent, source_episode_id=source_episode_id)["id"]
        tid = None
        if target is not None:
            tid = target if isinstance(target, int) else self.resolve_entity(
                target, agent=agent, source_episode_id=source_episode_id)["id"]
        relation = re.sub(r"\W+", "_", relation.strip().upper()).strip("_")
        sname = self.con.execute("SELECT name FROM entities WHERE id=?",
                                 (sid,)).fetchone()["name"]
        if not fact:
            obj = value if value is not None else (
                self.con.execute("SELECT name FROM entities WHERE id=?",
                                 (tid,)).fetchone()["name"] if tid else "?")
            fact = f"{sname} {relation.lower().replace('_', ' ')}: {obj}"

        superseded = None
        if relation not in MULTI_RELATIONS:
            prev = self.con.execute(
                "SELECT id, value, target_id FROM edges WHERE source_id=? "
                "AND relation=? AND invalid_at IS NULL AND expired_at IS NULL",
                (sid, relation)).fetchone()
            if prev:
                same = (prev["value"] == value and prev["target_id"] == tid)
                if same:
                    self.con.execute(
                        "UPDATE edges SET confidence=MAX(confidence,?), "
                        "pinned=MAX(pinned,?) WHERE id=?",
                        (confidence, int(pinned), prev["id"]))
                    self.con.commit()
                    return {"id": prev["id"], "status": "confirmed", "superseded": None}
                prev_pin = self.con.execute(
                    "SELECT pinned FROM edges WHERE id=?", (prev["id"],)).fetchone()
                pinned = bool(pinned or prev_pin["pinned"])  # pin survives updates
                self.con.execute(
                    "UPDATE edges SET invalid_at=?, expired_at=? WHERE id=?",
                    (valid_at, now, prev["id"]))
                superseded = prev["value"]
        cur = self.con.execute(
            "INSERT INTO edges (source_id, relation, target_id, value, fact, "
            "confidence, valid_at, created_at, agent, source_episode_id, pinned) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            (sid, relation, tid, value, fact, confidence, valid_at, now,
             agent, source_episode_id, int(pinned)))
        self.con.commit()
        return {"id": cur.lastrowid, "status": "created", "superseded": superseded}

    @staticmethod
    def _time_filter(at_time: float | None) -> tuple[str, list]:
        """at_time=None: currently true facts. at_time=X: VALID-TIME query,
        'what was true in the world at X' according to current knowledge
        (transaction time is ignored: a price learned today but valid last
        week is visible at last week's date). Transaction-time audit ('what
        did we KNOW at X') stays available via raw created_at/expired_at."""
        if at_time is None:
            return ("e.invalid_at IS NULL AND e.expired_at IS NULL", [])
        return ("(e.valid_at IS NULL OR e.valid_at <= ?) "
                "AND (e.invalid_at IS NULL OR e.invalid_at > ?)",
                [at_time, at_time])

    def get_entity(self, name_or_id: int | str, include_edges: bool = True,
                   at_time: float | None = None) -> Optional[dict]:
        if isinstance(name_or_id, int):
            eid = self._canonical(name_or_id)
        else:
            hit = self.resolve_entity(name_or_id, create=False)
            if not hit:
                return None
            eid = hit["id"]
        r = self.con.execute("SELECT * FROM entities WHERE id=?", (eid,)).fetchone()
        if not r:
            return None
        out = dict(r)
        out["attributes"] = json.loads(out["attributes"] or "{}")
        if include_edges:
            tf, tp = self._time_filter(at_time)
            rows = self.con.execute(
                f"SELECT e.*, s.name AS source_name, t.name AS target_name "
                f"FROM edges e JOIN entities s ON s.id=e.source_id "
                f"LEFT JOIN entities t ON t.id=e.target_id "
                f"WHERE (e.source_id=? OR e.target_id=?) AND {tf} "
                f"ORDER BY e.id ASC", [eid, eid] + tp).fetchall()
            out["edges"] = [dict(x) for x in rows]
        return out

    def neighborhood(self, name_or_id: int | str, hops: int = 2,
                     at_time: float | None = None, limit: int = 200) -> dict:
        """Bidirectional depth-capped BFS via recursive CTE (UNION = cycle-safe)."""
        start = self.get_entity(name_or_id, include_edges=False, at_time=at_time)
        if not start:
            return {"entities": [], "edges": []}
        tf, tp = self._time_filter(at_time)
        rows = self.con.execute(f"""
            WITH RECURSIVE walk(id, depth) AS (
                SELECT ?, 0
                UNION
                SELECT CASE WHEN e.source_id = w.id THEN e.target_id
                            ELSE e.source_id END, w.depth + 1
                FROM edges e JOIN walk w ON w.id IN (e.source_id, e.target_id)
                WHERE w.depth < ? AND e.target_id IS NOT NULL AND {tf}
            )
            SELECT DISTINCT n.id, n.name, n.type, n.summary, MIN(w.depth) AS depth
            FROM walk w JOIN entities n ON n.id = w.id
            WHERE n.merged_into IS NULL
            GROUP BY n.id ORDER BY depth, n.id LIMIT ?""",
            [start["id"], hops] + tp + [limit]).fetchall()
        ids = [r["id"] for r in rows]
        edges = []
        if ids:
            ph = ",".join("?" * len(ids))
            edges = [dict(r) for r in self.con.execute(
                f"SELECT e.*, s.name AS source_name, t.name AS target_name "
                f"FROM edges e JOIN entities s ON s.id=e.source_id "
                f"LEFT JOIN entities t ON t.id=e.target_id "
                f"WHERE e.source_id IN ({ph}) "
                f"AND (e.target_id IN ({ph}) OR e.target_id IS NULL) AND {tf} "
                f"ORDER BY e.id ASC", ids + ids + tp).fetchall()]
        return {"entities": [dict(r) for r in rows], "edges": edges}

    # ------------------------------------------------------------- merges

    def pending_merges(self, limit: int = 20) -> list[dict]:
        return [dict(r) for r in self.con.execute(
            "SELECT q.*, ea.name AS name_a, eb.name AS name_b FROM merge_queue q "
            "JOIN entities ea ON ea.id=q.a JOIN entities eb ON eb.id=q.b "
            "WHERE q.status='pending' ORDER BY q.score DESC LIMIT ?", (limit,))]

    def judge_merge(self, queue_id: int, accept: bool) -> dict:
        r = self.con.execute("SELECT * FROM merge_queue WHERE id=?",
                             (queue_id,)).fetchone()
        if not r:
            return {"error": f"merge {queue_id} not found"}
        if accept:
            keep, drop = sorted((r["a"], r["b"]))  # older id wins
            self.con.execute("UPDATE entities SET merged_into=? WHERE id=?",
                             (keep, drop))
            dn = self.con.execute("SELECT name_norm FROM entities WHERE id=?",
                                  (drop,)).fetchone()
            self.con.execute(
                "INSERT OR IGNORE INTO aliases (alias_norm, entity_id) VALUES (?,?)",
                (dn["name_norm"], keep))
            # repoint edges so traversal stays canonical
            self.con.execute("UPDATE edges SET source_id=? WHERE source_id=?",
                             (keep, drop))
            self.con.execute("UPDATE edges SET target_id=? WHERE target_id=?",
                             (keep, drop))
        self.con.execute("UPDATE merge_queue SET status=? WHERE id=?",
                         ("merged" if accept else "rejected", queue_id))
        self.con.commit()
        return {"id": queue_id, "status": "merged" if accept else "rejected"}

    # ---------------------------------------------------------- migration

    def migrate_facts(self) -> dict:
        """One-shot, idempotent: legacy `facts` rows become entities + edges.
        Legacy table is kept untouched as a read-only backup (D4)."""
        done = self.con.execute(
            "SELECT value FROM meta WHERE key='facts_migrated'").fetchone()
        if done:
            return {"status": "already_migrated", "migrated": 0}
        n = 0
        rows = self.con.execute(
            "SELECT * FROM facts ORDER BY id ASC").fetchall()
        for f in rows:
            ent = self.resolve_entity(f["subject"], agent=f["agent"],
                                      source_episode_id=f["source_episode_id"])
            relation = re.sub(r"\W+", "_", f["predicate"].strip().upper()).strip("_")
            self.con.execute(
                "INSERT INTO edges (source_id, relation, target_id, value, fact, "
                "confidence, valid_at, invalid_at, created_at, expired_at, agent, "
                "source_episode_id, pinned) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (ent["id"], relation, None, f["object"],
                 f"{f['subject']} {f['predicate']}: {f['object']}",
                 f["confidence"], f["valid_from"], f["valid_to"],
                 f["valid_from"], f["valid_to"], f["agent"],
                 f["source_episode_id"], f["pinned"]))
            n += 1
        self.con.execute(
            "INSERT OR REPLACE INTO meta (key, value) VALUES ('facts_migrated', ?)",
            (str(time.time()),))
        self.con.commit()
        return {"status": "migrated", "migrated": n}
