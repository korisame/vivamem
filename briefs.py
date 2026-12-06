"""
briefs.py - Dossier vivi deterministici per entita' (VivaMem v4.0).

Sintetizza una scheda compatta e citata ([ep:ID]) per ogni entita' del grafo
a partire dai fatti attivi, dalle relazioni in entrata/uscita tra entita',
dalle scadenze aperte (open_loops) e dagli episodi curati collegati. Zero
chiamate LLM, zero allucinazioni: ogni riga deriva direttamente dal DB.
"""

from __future__ import annotations

import hashlib
import sqlite3
import sys
import time
from typing import Any, Optional


def _has_table(con: sqlite3.Connection, name: str) -> bool:
    try:
        return bool(con.execute(
            "SELECT COUNT(*) FROM sqlite_master WHERE type IN ('table','view') AND name=?",
            (name,)).fetchone()[0])
    except Exception:
        return False


def _canon_id(con: sqlite3.Connection, eid: int) -> int:
    seen: set[int] = set()
    cur = int(eid)
    while cur not in seen:
        seen.add(cur)
        r = con.execute("SELECT merged_into FROM entities WHERE id=?", (cur,)).fetchone()
        if not r or r[0] is None:
            return cur
        cur = int(r[0])
    return cur


def _active_edge_ids_for(con: sqlite3.Connection, entity_id: int) -> list[int]:
    import graph as _g
    act, actp = _g.active_edge_sql(alias="e")
    rows = con.execute(
        f"SELECT e.id FROM edges e WHERE (e.source_id=? OR e.target_id=?) AND {act} ORDER BY e.id ASC",
        [entity_id, entity_id] + actp).fetchall()
    return [int(r[0]) for r in rows]


def build_entity_brief(
    mem,
    entity_id: int,
    max_facts: int = 8,
    max_rels: int = 6,
    max_episodes: int = 4,
) -> Optional[dict[str, Any]]:
    """Sintesi deterministica read-only per entity_id; non scrive sul DB."""
    import graph as _g
    con = mem.con
    eid = _canon_id(con, int(entity_id))
    ent = con.execute(
        "SELECT id, name, type FROM entities WHERE id=?", (eid,)).fetchone()
    if not ent:
        return None
    name = str(ent["name"])
    etype = str(ent["type"] or "other")

    aliases: list[str] = []
    if _has_table(con, "entity_aliases"):
        norm_self = _g.normalize(name)
        for r in con.execute(
            "SELECT alias_norm FROM entity_aliases WHERE entity_id=? ORDER BY hits DESC, alias_norm ASC LIMIT 4",
            (eid,),
        ):
            al = str(r[0] or "").strip()
            if al and al != norm_self and al not in aliases:
                aliases.append(al)

    act, actp = _g.active_edge_sql(alias="e")
    fact_rows = con.execute(
        f"SELECT e.id, e.relation, e.slot, e.aspect, e.value, e.confidence, "
        f"e.pinned_manual, e.state_rank, e.valid_at, e.valid_until, e.source_episode_id "
        f"FROM edges e "
        f"WHERE e.source_id=? AND e.target_id IS NULL AND {act} "
        f"ORDER BY e.pinned_manual DESC, e.state_rank DESC, e.confidence DESC, e.id DESC "
        f"LIMIT ?",
        [eid] + actp + [max_facts],
    ).fetchall()

    out_rel_rows = con.execute(
        f"SELECT e.id, e.relation, t.name AS other_name, e.confidence, e.source_episode_id, e.state_rank "
        f"FROM edges e JOIN entities t ON t.id = e.target_id "
        f"WHERE e.source_id=? AND e.target_id IS NOT NULL AND {act} "
        f"ORDER BY e.state_rank DESC, e.confidence DESC, e.id DESC LIMIT ?",
        [eid] + actp + [max_rels],
    ).fetchall()
    in_rel_rows = con.execute(
        f"SELECT e.id, e.relation, s.name AS other_name, e.confidence, e.source_episode_id, e.state_rank "
        f"FROM edges e JOIN entities s ON s.id = e.source_id "
        f"WHERE e.target_id=? AND {act} "
        f"ORDER BY e.state_rank DESC, e.confidence DESC, e.id DESC LIMIT ?",
        [eid] + actp + [max_rels],
    ).fetchall()

    open_loops: list[dict[str, Any]] = []
    if _has_table(con, "open_loops"):
        like_pat = f"%{name.lower()}%"
        for lr in con.execute(
            "SELECT id, kind, title, due_at FROM open_loops "
            "WHERE status='open' AND (LOWER(COALESCE(entity_name,'')) = LOWER(?) OR LOWER(title) LIKE ?) "
            "ORDER BY due_at IS NULL ASC, due_at ASC, id DESC LIMIT 4",
            (name, like_pat),
        ):
            open_loops.append({
                "id": int(lr["id"]),
                "kind": lr["kind"],
                "title": lr["title"],
                "due_at": lr["due_at"],
            })

    used_edges: set[int] = set()
    used_eps: list[int] = []

    def _add_ep(ep_id: Any) -> str:
        if ep_id is None:
            return ""
        val = int(ep_id)
        if val not in used_eps:
            used_eps.append(val)
        return f" [ep:{val}]"

    lines: list[str] = []
    alias_suffix = f" [alias: {', '.join(aliases[:2])}]" if aliases else ""
    lines.append(f"### {name} ({etype}){alias_suffix}")

    for fr in fact_rows:
        used_edges.add(int(fr["id"]))
        rel = str(fr["relation"]).lower().replace("_", " ")
        val = " ".join(str(fr["value"] or "").split())
        if len(val) > 130:
            val = val[:127].rsplit(" ", 1)[0] + "..."
        due_s = ""
        if fr["valid_until"]:
            due_s = " [due " + time.strftime("%Y-%m-%d", time.localtime(float(fr["valid_until"]))) + "]"
        pin_s = "PIN " if fr["pinned_manual"] else ""
        src = _add_ep(fr["source_episode_id"])
        lines.append(f"- {pin_s}{rel}: {val}{due_s}{src}")

    rel_parts: list[str] = []
    for rr in out_rel_rows:
        if len(rel_parts) >= max_rels:
            break
        used_edges.add(int(rr["id"]))
        rel = str(rr["relation"]).lower().replace("_", " ")
        src = _add_ep(rr["source_episode_id"])
        rel_parts.append(f"{rel} -> {rr['other_name']}{src}")
    for rr in in_rel_rows:
        if len(rel_parts) >= max_rels:
            break
        used_edges.add(int(rr["id"]))
        rel = str(rr["relation"]).lower().replace("_", " ")
        src = _add_ep(rr["source_episode_id"])
        rel_parts.append(f"{rr['other_name']} -> {rel}{src}")
    if rel_parts:
        lines.append("- Relazioni: " + "; ".join(rel_parts))

    if open_loops:
        lp_parts = []
        for lp in open_loops[:3]:
            dt = (" (" + time.strftime("%Y-%m-%d", time.localtime(float(lp["due_at"]))) + ")"
                  if lp["due_at"] else "")
            t_short = " ".join(str(lp["title"]).split())[:75]
            lp_parts.append(f"[{lp['kind']}] {t_short}{dt}")
        lines.append("- Aperti: " + " | ".join(lp_parts))

    if used_eps:
        lines.append("- Fonti: " + ", ".join(f"ep:{x}" for x in used_eps[:max_episodes]))

    brief_md = "\n".join(lines)
    edge_ids_csv = ",".join(str(x) for x in _active_edge_ids_for(con, eid))
    summary_hash = hashlib.sha256(brief_md.encode("utf-8")).hexdigest()
    return {
        "entity_id": eid,
        "name": name,
        "type": etype,
        "brief_md": brief_md,
        "summary_hash": summary_hash,
        "fact_count": len(fact_rows),
        "rel_count": len(out_rel_rows) + len(in_rel_rows),
        "edge_ids": edge_ids_csv,
        "episode_ids": used_eps[:max_episodes],
        "open_loops": open_loops,
        "generated_by": "deterministic",
        "updated_at": time.time(),
    }


def get_entity_brief(mem, entity_query: str | int) -> Optional[dict[str, Any]]:
    """Lettura pura: risolve l'entita' e ritorna il dossier dalla cache se fresco,
    altrimenti lo sintetizza al volo senza scrivere sul DB."""
    q = ("" if entity_query is None else str(entity_query)).strip()
    if not q:
        return None
    con = mem.con
    eid: Optional[int] = None
    if q.isdigit():
        row = con.execute("SELECT id FROM entities WHERE id=?", (int(q),)).fetchone()
        if row:
            eid = _canon_id(con, int(row[0]))
    if eid is None:
        hit = mem.graph.resolve_entity(q, create=False)
        if not hit:
            return None
        eid = _canon_id(con, int(hit["id"]))

    live_edge_ids = ",".join(str(x) for x in _active_edge_ids_for(con, eid))
    has_loops_tbl = _has_table(con, "open_loops")
    if _has_table(con, "entity_briefs"):
        cached = con.execute(
            "SELECT b.*, e.name, e.type FROM entity_briefs b "
            "JOIN entities e ON e.id = b.entity_id WHERE b.entity_id=?",
            (eid,),
        ).fetchone()
        if cached and cached["edge_ids"] == live_edge_ids:
            stale_loop = False
            if has_loops_tbl:
                r_lp = con.execute(
                    "SELECT MAX(updated_at) FROM open_loops WHERE status='open' "
                    "AND (LOWER(COALESCE(entity_name,'')) = LOWER(?) OR LOWER(title) LIKE ?)",
                    (cached["name"], f"%{cached['name'].lower()}%"),
                ).fetchone()
                if r_lp and r_lp[0] and float(r_lp[0]) > float(cached["updated_at"]):
                    stale_loop = True
            if not stale_loop:
                return {
                    "entity_id": eid,
                    "name": cached["name"],
                    "type": cached["type"],
                    "brief_md": cached["brief_md"],
                    "summary_hash": cached["summary_hash"],
                    "fact_count": cached["fact_count"],
                    "rel_count": cached["rel_count"],
                    "edge_ids": cached["edge_ids"],
                    "generated_by": cached["generated_by"],
                    "updated_at": cached["updated_at"],
                    "cached": True,
                }
    built = build_entity_brief(mem, eid)
    if built:
        built["cached"] = False
    return built


def refresh_briefs(mem, limit: int = 80, min_edges: int = 1) -> dict[str, Any]:
    """Rigenera in batch i dossier delle entita' attive (solo se summary_hash
    o edge_ids sono cambiati)."""
    import graph as _g
    con = mem.con
    if not _has_table(con, "entity_briefs"):
        return {"checked": 0, "updated": 0, "unchanged": 0, "total_cached": 0,
                "reason": "entity_briefs table missing"}

    act, actp = _g.active_edge_sql(alias="ed")
    top_entities = con.execute(
        f"SELECT en.id, COUNT(ed.id) AS deg, MAX(ed.state_rank) AS max_rank, "
        f"MAX(ed.created_at) AS last_at "
        f"FROM entities en "
        f"JOIN edges ed ON (ed.source_id = en.id OR ed.target_id = en.id) AND {act} "
        f"WHERE en.merged_into IS NULL "
        f"GROUP BY en.id HAVING deg >= ? "
        f"ORDER BY max_rank DESC, deg DESC, last_at DESC LIMIT ?",
        actp + [int(min_edges), int(limit)],
    ).fetchall()

    existing = {
        int(r["entity_id"]): (r["summary_hash"], r["edge_ids"])
        for r in con.execute("SELECT entity_id, summary_hash, edge_ids FROM entity_briefs")
    }
    to_upsert: list[dict[str, Any]] = []
    unchanged = 0
    for row in top_entities:
        b = build_entity_brief(mem, int(row["id"]))
        if not b:
            continue
        prev = existing.get(b["entity_id"])
        if prev and prev[0] == b["summary_hash"] and prev[1] == b["edge_ids"]:
            unchanged += 1
            continue
        to_upsert.append(b)

    if to_upsert:
        with mem.write():
            con.executemany(
                "INSERT INTO entity_briefs "
                "(entity_id, brief_md, summary_hash, fact_count, rel_count, edge_ids, generated_by, updated_at) "
                "VALUES (?,?,?,?,?,?,?,?) "
                "ON CONFLICT(entity_id) DO UPDATE SET "
                "brief_md=excluded.brief_md, summary_hash=excluded.summary_hash, "
                "fact_count=excluded.fact_count, rel_count=excluded.rel_count, "
                "edge_ids=excluded.edge_ids, generated_by=excluded.generated_by, "
                "updated_at=excluded.updated_at",
                [
                    (b["entity_id"], b["brief_md"], b["summary_hash"], b["fact_count"],
                     b["rel_count"], b["edge_ids"], b["generated_by"], b["updated_at"])
                    for b in to_upsert
                ],
            )
    total_cached = con.execute("SELECT COUNT(*) FROM entity_briefs").fetchone()[0]
    return {
        "checked": len(top_entities),
        "updated": len(to_upsert),
        "unchanged": unchanged,
        "total_cached": int(total_cached),
    }


if __name__ == "__main__":
    import json
    from core import VivaMem
    m = VivaMem()
    try:
        if "--entity" in sys.argv:
            q = sys.argv[sys.argv.index("--entity") + 1]
            print(json.dumps(get_entity_brief(m, q), indent=2, ensure_ascii=False))
        else:
            lim = 80
            if "--refresh" in sys.argv:
                idx = sys.argv.index("--refresh")
                if idx + 1 < len(sys.argv) and not sys.argv[idx + 1].startswith("-"):
                    lim = int(sys.argv[idx + 1])
            print(json.dumps(refresh_briefs(m, limit=lim), indent=2, ensure_ascii=False))
    finally:
        m.close()
