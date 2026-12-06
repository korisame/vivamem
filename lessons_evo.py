"""
lessons_evo.py - Evoluzione, deduplicazione e igiene delle lezioni (VivaMem v4.0).

Individua cluster di lezioni quasi duplicate all'interno dello stesso scope
(usando `cluster_similar` su vivamem-embed o fallback deterministico in Python),
ritira in modo reversibile i duplicati esatti normalizzati, propone fusioni
revisionabili in coda `lesson_merges`, e calcola punteggi qualita'/staleness.
"""

from __future__ import annotations

import difflib
import json
import re
import sqlite3
import sys
import time
from typing import Any

_WORD_RE = re.compile(r"\w+", re.UNICODE)


def _has_table(con: sqlite3.Connection, name: str) -> bool:
    try:
        return bool(con.execute(
            "SELECT COUNT(*) FROM sqlite_master WHERE type IN ('table','view') AND name=?",
            (name,)).fetchone()[0])
    except Exception:
        return False


def _norm_text(s: str) -> str:
    return " ".join(_WORD_RE.findall((s or "").lower()))


def _pair_sim_python(a: str, b: str) -> float:
    na, nb = _norm_text(a), _norm_text(b)
    if not na or not nb:
        return 0.0
    if na == nb:
        return 1.0
    ta, tb = set(na.split()), set(nb.split())
    inter = len(ta & tb)
    union = len(ta | tb)
    jaccard = inter / union if union else 0.0
    seq = difflib.SequenceMatcher(None, na, nb).quick_ratio()
    return round(0.65 * jaccard + 0.35 * seq, 4)


def _cluster_python(texts: list[str], threshold: float) -> tuple[list[list[Any]], list[list[int]]]:
    n = len(texts)
    if n < 2:
        return [], []
    parent = list(range(n))

    def find(x: int) -> int:
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    def union(a: int, b: int) -> None:
        ra, rb = find(a), find(b)
        if ra != rb:
            if ra < rb:
                parent[rb] = ra
            else:
                parent[ra] = rb

    pairs: list[list[Any]] = []
    for i in range(n):
        for j in range(i + 1, n):
            s = _pair_sim_python(texts[i], texts[j])
            if s >= threshold:
                union(i, j)
                pairs.append([i, j, s])
    pairs.sort(key=lambda x: (-x[2], x[0], x[1]))
    groups: dict[int, list[int]] = {}
    for idx in range(n):
        groups.setdefault(find(idx), []).append(idx)
    clusters = [g for g in groups.values() if len(g) >= 2]
    return pairs[:500], clusters


def _build_merged_text(survivor: str, others: list[str]) -> str:
    surv = " ".join((survivor or "").split())
    surv_toks = set(_norm_text(surv).split())
    extras: list[str] = []
    for ot in others:
        ot_clean = " ".join((ot or "").split())
        if len(surv) + len(ot_clean) > 450:
            continue
        ot_toks = set(_norm_text(ot_clean).split())
        if ot_toks and len(ot_toks - surv_toks) / max(1, len(ot_toks)) >= 0.35 and ot_clean not in surv:
            extras.append(ot_clean)
            surv_toks |= ot_toks
    if extras and len(surv) + len(extras[0]) + 3 <= 450:
        return f"{surv} | {extras[0]}"
    return surv


def find_similar_lessons(mem, threshold: float = 0.84) -> list[dict[str, Any]]:
    """Trova cluster di lezioni attive simili nello stesso scope (senza scrivere)."""
    con = mem.con
    rows = con.execute(
        "SELECT id, scope, COALESCE(scope_norm, LOWER(TRIM(scope))) AS snorm, "
        "lesson, used_count, shown_count, ts "
        "FROM lessons WHERE active=1 AND retired_at IS NULL AND candidate=0 "
        "ORDER BY id ASC"
    ).fetchall()
    by_scope: dict[str, list[Any]] = {}
    for r in rows:
        by_scope.setdefault(str(r["snorm"] or "global"), []).append(r)

    try:
        import embed as _embed
    except Exception:
        _embed = None

    results: list[dict[str, Any]] = []
    for snorm in sorted(by_scope):
        srows = by_scope[snorm]
        if len(srows) < 2:
            continue
        texts = [str(r["lesson"]) for r in srows]
        sock_res = (
            _embed.cluster_similar_socket(texts, threshold=threshold)
            if _embed is not None else None
        )
        if sock_res is not None:
            pairs = sock_res.get("pairs", [])
            clusters = sock_res.get("clusters", [])
        else:
            pairs, clusters = _cluster_python(texts, threshold=threshold)

        sim_map: dict[tuple[int, int], float] = {}
        for p in pairs:
            i, j, s = int(p[0]), int(p[1]), float(p[2])
            sim_map[(min(i, j), max(i, j))] = s

        for cl in clusters:
            members = [srows[idx] for idx in cl]
            members_sorted = sorted(
                members,
                key=lambda r: (
                    int(r["used_count"] or 0),
                    int(r["shown_count"] or 0),
                    len(str(r["lesson"] or "")),
                    -int(r["id"]),
                ),
                reverse=True,
            )
            surv = members_sorted[0]
            others = members_sorted[1:]
            cl_sims = [
                sim_map[(min(a, b), max(a, b))]
                for idx_a, a in enumerate(cl)
                for b in cl[idx_a + 1:]
                if (min(a, b), max(a, b)) in sim_map
            ]
            max_sim = max(cl_sims) if cl_sims else threshold
            exact_norm = all(_norm_text(str(o["lesson"])) == _norm_text(str(surv["lesson"])) for o in others)
            results.append({
                "scope_norm": snorm,
                "survivor_id": int(surv["id"]),
                "survivor_lesson": str(surv["lesson"]),
                "merged_ids": [int(o["id"]) for o in others],
                "merged_lessons": [{"id": int(o["id"]), "lesson": str(o["lesson"])} for o in others],
                "merged_lesson": _build_merged_text(str(surv["lesson"]), [str(o["lesson"]) for o in others]),
                "similarity": round(float(max_sim), 4),
                "exact_normalized": exact_norm,
            })
    return sorted(results, key=lambda c: (-c["similarity"], -len(c["merged_ids"]), c["survivor_id"]))


def propose_lesson_merges(
    mem,
    threshold: float = 0.84,
    auto_retire_exact: float = 0.99,
    max_proposals: int = 30,
) -> dict[str, Any]:
    """Accoda proposte di fusione in `lesson_merges` e ritira duplicati esatti."""
    con = mem.con
    if not _has_table(con, "lesson_merges"):
        return {"clusters_found": 0, "queued": 0, "auto_retired": 0, "reason": "lesson_merges missing"}

    clusters = find_similar_lessons(mem, threshold=threshold)
    already_seen: set[int] = set()
    for r in con.execute("SELECT survivor_id, merged_ids FROM lesson_merges WHERE status IN ('pending','accepted','rejected')"):
        already_seen.add(int(r["survivor_id"]))
        try:
            for mid in json.loads(r["merged_ids"] or "[]"):
                already_seen.add(int(mid))
        except Exception:
            pass

    now = time.time()
    auto_retired = 0
    queued = 0

    with mem.write():
        for cl in clusters:
            surv_id = cl["survivor_id"]
            if cl["exact_normalized"] and cl["similarity"] >= auto_retire_exact:
                for mid in cl["merged_ids"]:
                    cur = con.execute(
                        "UPDATE lessons SET active=0, retired_at=?, retired_reason=? "
                        "WHERE id=? AND active=1 AND retired_at IS NULL",
                        (now, f"auto_dedup:{surv_id}", mid),
                    )
                    auto_retired += int(cur.rowcount or 0)
                continue
            if queued >= max_proposals:
                continue
            all_ids = {surv_id, *cl["merged_ids"]}
            if all_ids & already_seen:
                continue
            con.execute(
                "INSERT INTO lesson_merges "
                "(scope_norm, survivor_id, merged_ids, merged_lesson, similarity, status, created_at) "
                "VALUES (?,?,?,?,?,'pending',?)",
                (
                    cl["scope_norm"], surv_id, json.dumps(cl["merged_ids"]),
                    cl["merged_lesson"], cl["similarity"], now,
                ),
            )
            already_seen |= all_ids
            queued += 1

    return {
        "clusters_found": len(clusters),
        "queued": queued,
        "auto_retired": auto_retired,
    }


def resolve_lesson_merge(
    mem,
    merge_id: int,
    decision: str,
    agent: str = "unknown",
    reason: str = "",
) -> dict[str, Any]:
    """Approva o rifiuta una proposta in `lesson_merges`."""
    dec = (decision or "").strip().lower()
    if dec not in ("accept", "reject"):
        return {"error": "decision deve essere accept | reject"}
    con = mem.con
    if not _has_table(con, "lesson_merges"):
        return {"error": "tabella lesson_merges assente"}

    row = con.execute("SELECT * FROM lesson_merges WHERE id=?", (int(merge_id),)).fetchone()
    if not row:
        return {"error": f"lesson_merge {merge_id} inesistente"}
    if row["status"] != "pending":
        return {"error": f"lesson_merge {merge_id} gia' deciso ({row['status']})"}

    now = time.time()
    surv_id = int(row["survivor_id"])
    merged_ids = [int(x) for x in json.loads(row["merged_ids"] or "[]")]

    with mem.write():
        if dec == "accept":
            add_used = 0
            add_shown = 0
            if merged_ids:
                ph = ",".join("?" * len(merged_ids))
                agg = con.execute(
                    f"SELECT COALESCE(SUM(used_count),0), COALESCE(SUM(shown_count),0) "
                    f"FROM lessons WHERE id IN ({ph})",
                    merged_ids,
                ).fetchone()
                add_used, add_shown = int(agg[0]), int(agg[1])
                con.execute(
                    f"UPDATE lessons SET active=0, retired_at=?, retired_reason=? "
                    f"WHERE id IN ({ph}) AND retired_at IS NULL",
                    [now, f"merged_into:{surv_id}"] + merged_ids,
                )
            con.execute(
                "UPDATE lessons SET lesson=?, revision_count=revision_count+1, "
                "used_count=used_count+?, shown_count=shown_count+? WHERE id=?",
                (row["merged_lesson"], add_used, add_shown, surv_id),
            )
            con.execute(
                "UPDATE lesson_merges SET status='accepted', decided_by=?, decided_at=?, reason=? WHERE id=?",
                (agent, now, reason or None, int(merge_id)),
            )
            ep_id = mem.remember(
                f"[lesson-merge #{merge_id}] Fusa lezione {surv_id} con {merged_ids}",
                agent=agent or "sleep-cycle", kind="decision",
                tags=["lesson-merge"], importance=0.6, source_kind="chat",
            )
            return {
                "id": int(merge_id), "status": "accepted", "survivor_id": surv_id,
                "retired_ids": merged_ids, "decision_episode_id": ep_id,
            }

        con.execute(
            "UPDATE lesson_merges SET status='rejected', decided_by=?, decided_at=?, reason=? WHERE id=?",
            (agent, now, reason or None, int(merge_id)),
        )
        return {"id": int(merge_id), "status": "rejected", "decided_by": agent}


def score_candidates(mem, limit: int = 30) -> list[dict[str, Any]]:
    """Ordina le lezioni candidate=1 per azionabilita' e novita' (0..1)."""
    con = mem.con
    cands = con.execute(
        "SELECT id, scope, lesson, source_episode_id, ts FROM lessons "
        "WHERE active=1 AND retired_at IS NULL AND candidate=1 ORDER BY id DESC"
    ).fetchall()
    active_texts = [
        str(r[0]) for r in con.execute(
            "SELECT lesson FROM lessons WHERE active=1 AND retired_at IS NULL AND candidate=0"
        )
    ]
    action_markers = ("quando ", "se ", "mai ", "sempre ", "when ", "always ", "never ", "usa ", "verifica ")
    out: list[dict[str, Any]] = []
    for c in cands:
        txt = str(c["lesson"] or "").strip()
        low = txt.lower()
        sc = 0.25
        if 40 <= len(txt) <= 280:
            sc += 0.25
        elif len(txt) > 20:
            sc += 0.10
        if any(m in low for m in action_markers):
            sc += 0.25
        if c["source_episode_id"] is not None:
            sc += 0.15
        # Novelty check against existing promoted lessons
        max_dup = 0.0
        for ex in active_texts[:250]:
            s = _pair_sim_python(txt, ex)
            if s > max_dup:
                max_dup = s
                if max_dup >= 0.85:
                    break
        if max_dup >= 0.80:
            sc -= 0.30
        out.append({
            "id": int(c["id"]),
            "scope": c["scope"],
            "lesson": txt,
            "score": round(max(0.0, min(1.0, sc)), 3),
            "max_similarity_existing": max_dup,
            "source_episode_id": c["source_episode_id"],
            "ts": c["ts"],
        })
    out.sort(key=lambda x: (-x["score"], -x["id"]))
    return out[:int(limit)]


def stale_lessons(
    mem,
    min_shown: int = 15,
    min_age_days: float = 90.0,
    limit: int = 30,
) -> list[dict[str, Any]]:
    """Lezioni mostrate spesso ma con used_count=0 ed eta' alta (mai auto-cancellate)."""
    cutoff = time.time() - float(min_age_days) * 86400.0
    rows = mem.con.execute(
        "SELECT id, scope, lesson, shown_count, used_count, ts FROM lessons "
        "WHERE active=1 AND retired_at IS NULL AND candidate=0 "
        "AND COALESCE(used_count,0)=0 AND COALESCE(shown_count,0) >= ? AND ts <= ? "
        "ORDER BY shown_count DESC, ts ASC LIMIT ?",
        (int(min_shown), cutoff, int(limit)),
    ).fetchall()
    now = time.time()
    return [
        {
            "id": int(r["id"]),
            "scope": r["scope"],
            "lesson": r["lesson"],
            "shown_count": int(r["shown_count"] or 0),
            "used_count": int(r["used_count"] or 0),
            "age_days": round((now - float(r["ts"])) / 86400.0, 1),
        }
        for r in rows
    ]


def evolve_lessons(mem, threshold: float = 0.84) -> dict[str, Any]:
    prop = propose_lesson_merges(mem, threshold=threshold)
    cands = score_candidates(mem, limit=20)
    stale = stale_lessons(mem, limit=20)
    pending_cnt = 0
    if _has_table(mem.con, "lesson_merges"):
        pending_cnt = int(mem.con.execute(
            "SELECT COUNT(*) FROM lesson_merges WHERE status='pending'"
        ).fetchone()[0])
    return {
        **prop,
        "pending_merges": pending_cnt,
        "candidate_high_quality": sum(1 for c in cands if c["score"] >= 0.70),
        "stale_candidates": len(stale),
    }


if __name__ == "__main__":
    from core import VivaMem
    m = VivaMem()
    try:
        if "--similar" in sys.argv:
            print(json.dumps(find_similar_lessons(m), ensure_ascii=False, indent=1))
        else:
            print(json.dumps(evolve_lessons(m), ensure_ascii=False, indent=1))
    finally:
        m.close()
