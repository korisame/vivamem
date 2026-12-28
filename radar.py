"""
radar.py - Radar proattivo per scadenze, attese e contraddizioni (VivaMem v4.0).

Analizza in modo deterministico IT/EN:
  1. Fatti con `valid_until` o slot `DEADLINE`.
  2. Contraddizioni attive nel grafo.
  3. Episodi curati recenti con indicatori di scadenza, validita' preventivo o
     risposta attesa.
Mantiene `open_loops` senza riaprire voci gia' chiuse o archiviate dall'utente.
"""

from __future__ import annotations

import datetime
import hashlib
import re
import sqlite3
import sys
import time
from typing import Any, Optional

_DATE_DMY_RE = re.compile(
    r"(?:entro(?:\s+il)?|scade(?:\s+il)?|scadenza(?:\s+il)?|deadline(?:\s+on)?|due(?:\s+by)?)\s*[:=]?\s*(\d{1,2})[/-](\d{1,2})[/-](20\d{2})",
    re.I,
)
_DATE_YMD_RE = re.compile(
    r"(?:entro(?:\s+il)?|scade(?:\s+il)?|scadenza(?:\s+il)?|deadline|due(?:\s+by)?|by)\s*[:=]?\s*(20\d{2})-(\d{2})-(\d{2})",
    re.I,
)
_HOURS_TTL_RE = re.compile(
    r"(?:valid[ao]|quotazione|quota|quote(?:\s+valid)?|preventivo)\s+(?:per\s+|max\s+)?(\d{1,3})\s*(?:h|ore|hours)\b",
    re.I,
)
_FOLLOWUP_RE = re.compile(
    r"(attesa\s+(?:risposta|eventuali|conferma)|in\s+attesa\s+di|aspettiamo\s+risposta|"
    r"waiting\s+for\s+(?:reply|response|confirmation)|awaiting\s+(?:reply|confirmation)|"
    r"non\s+ancora\s+(?:confermat|ricevut|attestat)|da\s+verificare|follow[- ]?up|monitor\s+sospeso)",
    re.I,
)


def _has_table(con: sqlite3.Connection, name: str) -> bool:
    try:
        return bool(con.execute(
            "SELECT COUNT(*) FROM sqlite_master WHERE type IN ('table','view') AND name=?",
            (name,)).fetchone()[0])
    except Exception:
        return False


def _dedup_key(kind: str, src_type: str, src_id: Any, title: str) -> str:
    norm = " ".join((title or "").lower().split())[:80]
    raw = f"{kind}|{src_type}|{src_id}|{norm}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _parse_due_ts(text: str, base_ts: float) -> tuple[Optional[float], Optional[str]]:
    m_ymd = _DATE_YMD_RE.search(text)
    if m_ymd:
        y, mo, d = int(m_ymd.group(1)), int(m_ymd.group(2)), int(m_ymd.group(3))
        try:
            dt = datetime.datetime(y, mo, d, 18, 0, 0)
            return dt.timestamp(), "deadline"
        except ValueError:
            pass
    m_dmy = _DATE_DMY_RE.search(text)
    if m_dmy:
        d, mo, y = int(m_dmy.group(1)), int(m_dmy.group(2)), int(m_dmy.group(3))
        try:
            dt = datetime.datetime(y, mo, d, 18, 0, 0)
            return dt.timestamp(), "deadline"
        except ValueError:
            pass
    m_h = _HOURS_TTL_RE.search(text)
    if m_h:
        hrs = max(1, min(720, int(m_h.group(1))))
        return float(base_ts) + hrs * 3600.0, "quote"
    if _FOLLOWUP_RE.search(text):
        return None, "followup"
    return None, None


def _short_title(text: str, max_len: int = 130) -> str:
    from core import neutralize_delimiters
    clean = " ".join(neutralize_delimiters(text or "").split())
    if clean.startswith("["):
        idx = clean.find("]")
        if 0 < idx < 40 and idx + 1 < len(clean):
            clean = clean[idx + 1:].strip()
    clean = neutralize_delimiters(clean)
    if len(clean) <= max_len:
        return clean
    return clean[: max_len - 3].rsplit(" ", 1)[0] + "..."


def scan_open_loops(mem, *, days: float = 30.0, max_episodes: int = 250) -> dict[str, Any]:
    """Scansione deterministica di scadenze, follow-up e contraddizioni."""
    import graph as _g
    con = mem.con
    if not _has_table(con, "open_loops"):
        return {"inserted": 0, "auto_closed": 0, "open_total": 0, "reason": "open_loops missing"}

    now = time.time()
    cutoff = now - float(days) * 86400.0
    act, actp = _g.active_edge_sql(now=now, alias="e")

    candidates: list[tuple] = []
    active_contradiction_keys: set[str] = set()

    # 1. Fatti con valid_until o slot DEADLINE
    edge_rows = con.execute(
        f"SELECT e.id, e.fact, e.valid_at, e.valid_until, e.source_episode_id, "
        f"e.confidence, s.name AS subject "
        f"FROM edges e JOIN entities s ON s.id = e.source_id "
        f"WHERE {act} AND (e.valid_until IS NOT NULL OR e.slot = 'DEADLINE')",
        actp,
    ).fetchall()
    for er in edge_rows:
        due = float(er["valid_until"]) if er["valid_until"] else None
        if due is None:
            due, _ = _parse_due_ts(str(er["fact"]), float(er["valid_at"] or now))
        title = _short_title(str(er["fact"]))
        dk = _dedup_key("deadline", "edge", er["id"], title)
        candidates.append((
            dk, title, "deadline", er["subject"], due,
            er["source_episode_id"], int(er["id"]), "open",
            float(er["confidence"] or 0.8), now, now,
        ))

    # 2. Contraddizioni attive
    contra_rows = con.execute(
        f"SELECT e.source_id, s.name AS subject, e.slot, e.aspect, "
        f"GROUP_CONCAT(e.id) AS eids, MIN(e.source_episode_id) AS ep_id "
        f"FROM edges e JOIN entities s ON s.id = e.source_id "
        f"WHERE {act} AND e.slot IS NOT NULL "
        f"AND e.slot NOT IN (SELECT slot FROM relation_slots WHERE multi=1) "
        f"GROUP BY e.source_id, e.slot, e.aspect HAVING COUNT(*) > 1",
        actp,
    ).fetchall()
    for cr in contra_rows:
        asp = f" [{cr['aspect']}]" if cr["aspect"] else ""
        title = f"Contraddizione attiva su {cr['subject']} ({cr['slot']}{asp}): edge {cr['eids']}"
        dk = _dedup_key("contradiction", "contra", f"{cr['source_id']}:{cr['slot']}:{cr['aspect']}", title)
        active_contradiction_keys.add(dk)
        candidates.append((
            dk, title, "contradiction", cr["subject"], None,
            cr["ep_id"], None, "open", 0.9, now, now,
        ))

    # 3. Episodi curati recenti
    ep_rows = con.execute(
        "SELECT id, ts, agent, kind, content FROM episodes "
        "WHERE tier='curated' AND ts >= ? AND agent != 'sleep-cycle' "
        "ORDER BY id DESC LIMIT ?",
        (cutoff, int(max_episodes)),
    ).fetchall()
    for ep in ep_rows:
        txt = str(ep["content"] or "")
        due, kind = _parse_due_ts(txt, float(ep["ts"]))
        if not kind:
            continue
        # Ignora quote gia' scadute da oltre 14 giorni
        if kind == "quote" and due is not None and (now - due) > 14 * 86400:
            continue
        title = _short_title(txt)
        dk = _dedup_key(kind, "ep", ep["id"], title)
        candidates.append((
            dk, title, kind, None, due, int(ep["id"]), None, "open",
            0.7, now, now,
        ))

    inserted = 0
    auto_closed = 0
    with mem.write():
        for cand in candidates:
            cur = con.execute(
                "INSERT OR IGNORE INTO open_loops "
                "(dedup_key, title, kind, entity_name, due_at, source_episode_id, "
                "source_edge_id, status, confidence, created_at, updated_at) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                cand,
            )
            inserted += int(cur.rowcount or 0)

        # Chiude automaticamente quote scadute da > 14g o contraddizioni risolte
        cur_q = con.execute(
            "UPDATE open_loops SET status='auto_closed', closed_at=?, updated_at=?, "
            "close_reason='quote_expired_14d' "
            "WHERE status='open' AND kind='quote' AND due_at IS NOT NULL AND due_at < ?",
            (now, now, now - 14 * 86400.0),
        )
        auto_closed += int(cur_q.rowcount or 0)

        for row in con.execute(
            "SELECT id, dedup_key FROM open_loops WHERE status='open' AND kind='contradiction'"
        ).fetchall():
            if row["dedup_key"] not in active_contradiction_keys:
                con.execute(
                    "UPDATE open_loops SET status='auto_closed', closed_at=?, updated_at=?, "
                    "close_reason='contradiction_resolved' WHERE id=?",
                    (now, now, int(row["id"])),
                )
                auto_closed += 1

    open_total = int(con.execute("SELECT COUNT(*) FROM open_loops WHERE status='open'").fetchone()[0])
    return {
        "inserted": inserted,
        "auto_closed": auto_closed,
        "open_total": open_total,
    }


def list_radar(mem, *, include_closed: bool = False, limit: int = 20) -> dict[str, Any]:
    con = mem.con
    if not _has_table(con, "open_loops"):
        return {"overdue": [], "due_soon": [], "followups": [], "contradictions": [],
                "counts": {"overdue": 0, "due_soon": 0, "followups": 0, "contradictions": 0, "total_open": 0},
                "items": []}
    now = time.time()
    where = "" if include_closed else "WHERE status='open'"
    rows = con.execute(
        f"SELECT id, title, kind, entity_name, due_at, source_episode_id, "
        f"source_edge_id, status, confidence, created_at, updated_at, closed_at, close_reason "
        f"FROM open_loops {where} "
        f"ORDER BY (status='open') DESC, "
        f"(CASE WHEN due_at IS NOT NULL AND due_at < ? THEN 0 "
        f" WHEN due_at IS NOT NULL THEN 1 "
        f" WHEN kind='contradiction' THEN 2 ELSE 3 END) ASC, "
        f"due_at ASC, id DESC LIMIT ?",
        (now, int(limit)),
    ).fetchall()

    overdue, due_soon, followups, contradictions, items = [], [], [], [], []
    soon_cut = now + 7 * 86400.0
    for r in rows:
        d = dict(r)
        if d["due_at"] is not None:
            d["due_date"] = time.strftime("%Y-%m-%d %H:%M", time.localtime(float(d["due_at"])))
            d["overdue"] = float(d["due_at"]) < now
        else:
            d["due_date"] = None
            d["overdue"] = False
        items.append(d)
        if d["status"] == "open":
            if d["kind"] == "contradiction":
                contradictions.append(d)
            elif d["overdue"]:
                overdue.append(d)
            elif d["due_at"] is not None and float(d["due_at"]) <= soon_cut:
                due_soon.append(d)
            else:
                followups.append(d)

    total_open = int(con.execute("SELECT COUNT(*) FROM open_loops WHERE status='open'").fetchone()[0])
    return {
        "overdue": overdue,
        "due_soon": due_soon,
        "followups": followups,
        "contradictions": contradictions,
        "counts": {
            "overdue": len(overdue),
            "due_soon": len(due_soon),
            "followups": len(followups),
            "contradictions": len(contradictions),
            "total_open": total_open,
        },
        "items": items,
    }


def close_loop(
    mem,
    loop_id: int,
    status: str = "done",
    reason: str = "",
    agent: str = "unknown",
) -> dict[str, Any]:
    st = (status or "done").strip().lower()
    if st not in ("done", "dismissed"):
        return {"error": "status deve essere done | dismissed"}
    if not _has_table(mem.con, "open_loops"):
        return {"error": "tabella open_loops assente"}
    row = mem.con.execute("SELECT id, title, status FROM open_loops WHERE id=?", (int(loop_id),)).fetchone()
    if not row:
        return {"error": f"open_loop {loop_id} inesistente"}
    now = time.time()
    with mem.write():
        mem.con.execute(
            "UPDATE open_loops SET status=?, closed_at=?, updated_at=?, close_reason=? WHERE id=?",
            (st, now, now, (reason or f"chiuso da {agent}").strip(), int(loop_id)),
        )
    return {"id": int(loop_id), "status": st, "title": row["title"]}


def render_radar_digest(mem, max_items: int = 5) -> str:
    """Mini-sezione Markdown per STATE.md; stringa vuota se non ci sono voci aperte."""
    rad = list_radar(mem, include_closed=False, limit=max_items)
    items = [x for x in rad["items"] if x["status"] == "open"]
    if not items:
        return ""
    lines = ["## Radar (scadenze e attese)"]
    for it in items[:max_items]:
        tag = "SCADUTO" if it.get("overdue") else (it["due_date"][:10] if it.get("due_date") else it["kind"])
        src = f" [ep:{it['source_episode_id']}]" if it.get("source_episode_id") else ""
        lines.append(f"- [#{it['id']}|{tag}] {it['title']}{src}")
    return "\n".join(lines)


if __name__ == "__main__":
    import json
    from core import VivaMem
    m = VivaMem()
    try:
        if "--scan" in sys.argv:
            print(json.dumps(scan_open_loops(m), ensure_ascii=False, indent=1))
        else:
            print(json.dumps(list_radar(m), ensure_ascii=False, indent=1))
    finally:
        m.close()
