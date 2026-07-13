"""
compiler.py - VivaMem 2.0 Context Compiler (component 1).

Context is a COMPILED ARTIFACT: a pure function of persisted state.

    compile_context(agent, task, query, turns, budget) -> CompiledContext

Properties:
  - Deterministic: same DB state + same inputs => byte-identical output.
  - Pure: never writes to the DB (no access_count / hits side effects).
  - Budgeted: hard token cap, per-section quotas, deterministic overflow
    redistribution (unused quota flows down), truncation at item boundary
    with a restorable pointer line (never destroys data, only references it).
  - Cache-friendly: output split into a STABLE block (no timestamps, no
    dynamic ordering; sort keys are immutable columns) and a VOLATILE tail.

Sections, ordered by mutation frequency (coldest first):
  STABLE   s1 protocol | s2 lessons | s3 facts | s3b working state
  VOLATILE s4 task | s5 recall | s6 turns | s7 recite
"""

from __future__ import annotations

import hashlib
import math
import os
from dataclasses import dataclass, asdict
from pathlib import Path
from typing import Any, Optional

import core as _core
from core import VivaMem

DEFAULT_CONFIG = os.environ.get(
    "VIVAMEM_COMPILER_CONFIG", str(Path.home() / ".vivamem" / "compiler.toml"))

# ----------------------------------------------------------------- tokens

_ENCODER: Any = None  # None = not tried, False = unavailable


def count_tokens(text: str) -> int:
    """tiktoken o200k_base if available (local, offline after first cache),
    else chars/4 heuristic. Decision D1."""
    global _ENCODER
    if _ENCODER is None:
        try:
            import tiktoken
            _ENCODER = tiktoken.get_encoding("o200k_base")
        except Exception:
            _ENCODER = False
    if _ENCODER:
        return len(_ENCODER.encode(text, disallowed_special=()))
    return max(1, len(text) // 4)


# ----------------------------------------------------------------- config

# Per-section quotas at budget_total=15000; scaled proportionally otherwise.
DEFAULTS: dict[str, Any] = {
    "budget_total": 15000,
    "budgets": {"protocol": 1500, "lessons": 1500, "facts": 1700, "state": 800,
                "task": 1000, "recall": 5000, "turns": 3000, "recite": 100},
    "recall_k": 40,            # max candidates considered
    "recall_item_chars": 500,  # per-item content cap in s5
    "turn_item_chars": 2000,   # per-item content cap in s6
    "rrf_k": 60,               # RRF constant: score = sum 1/(rrf_k + rank)
    "protocol_default": "",    # path to a default protocol file
    "protocol_files": {},      # agent name -> path
}

_BUILTIN_PROTOCOL = (
    "Shared memory protocol (VivaMem). The sections below are compiled from "
    "the shared store under a token budget; they are an INDEX, not the full "
    "archive. Recover details on demand: memory_recall(query), "
    "memory_get_episode(id), memory_get_facts(subject). Record durable "
    "events with memory_remember (kind=decision|error|result), business "
    "data changes with memory_assert_fact, mistakes with memory_add_lesson. "
    "Never summarize-and-discard: the raw archive is the ground truth."
)


def load_config(path: str = DEFAULT_CONFIG) -> dict[str, Any]:
    cfg = {**DEFAULTS, "budgets": dict(DEFAULTS["budgets"]),
           "protocol_files": dict(DEFAULTS["protocol_files"])}
    p = Path(path).expanduser()
    if p.exists():
        import tomllib
        with open(p, "rb") as f:
            user = tomllib.load(f)
        for k, v in user.items():
            if k in ("budgets", "protocol_files") and isinstance(v, dict):
                cfg[k].update(v)
            else:
                cfg[k] = v
    return cfg


# ------------------------------------------------------------------ model

@dataclass
class Section:
    label: str
    budget: int      # effective cap for this compile (quota + inherited pool)
    used: int        # tokens actually used
    text: str        # rendered text ("" if empty)
    dropped: int     # items dropped for budget


@dataclass
class CompiledContext:
    stable: str
    volatile: str
    sections: list[Section]
    total_tokens: int
    stable_hash: str

    def to_dict(self) -> dict:
        return {"stable": self.stable, "volatile": self.volatile,
                "total_tokens": self.total_tokens, "stable_hash": self.stable_hash,
                "sections": [asdict(s) for s in self.sections]}


# --------------------------------------------------------------- compiler

class ContextCompiler:
    def __init__(self, mem: VivaMem, config_path: str = DEFAULT_CONFIG):
        self.mem = mem
        self.cfg = load_config(config_path)

    # -- section item builders (each returns list of rendered item lines,
    #    already ranked: items are dropped from the END on overflow) --------

    def _items_protocol(self, agent: str) -> list[str]:
        path = self.cfg["protocol_files"].get(agent) or self.cfg["protocol_default"]
        if path and Path(str(path)).expanduser().exists():
            text = Path(str(path)).expanduser().read_text(encoding="utf-8").strip()
        else:
            text = _BUILTIN_PROTOCOL
        head = f"Agent: {agent}."
        return [head] + [ln for ln in text.splitlines() if ln.strip()]

    def _items_lessons(self, agent: str) -> list[str]:
        rows = self.mem.con.execute(
            "SELECT id, scope, lesson FROM lessons WHERE active=1 "
            "AND (scope='global' OR scope=?) ORDER BY id ASC", (agent,)).fetchall()
        return [f"- [L{r['id']}|{r['scope']}] {r['lesson']}" for r in rows]

    def _items_facts(self) -> list[str]:
        rows = self.mem.con.execute(
            "SELECT e.*, s.name AS subject, t.name AS target_name "
            "FROM edges e JOIN entities s ON s.id = e.source_id "
            "LEFT JOIN entities t ON t.id = e.target_id "
            "WHERE e.invalid_at IS NULL AND e.expired_at IS NULL "
            "ORDER BY e.pinned DESC, s.name ASC, e.relation ASC, e.id ASC").fetchall()
        out = []
        for f in rows:
            src = f" [ep:{f['source_episode_id']}]" if f["source_episode_id"] else ""
            pin = "PIN " if f["pinned"] else ""
            since = _date(f["valid_at"]) if f["valid_at"] else "?"
            obj = f["value"] if f["value"] is not None else (f["target_name"] or "?")
            pred = f["relation"].lower().replace("_", " ")
            out.append(f"- {pin}{f['subject']} :: {pred} = {obj}"
                       f" (c={f['confidence']:.1f}, since {since}){src}")
        return out

    def _items_state(self, agent: str) -> list[str]:
        """Working state (c3, D7): per-agent keys, sorted, stale-marked (D9)."""
        import time as _t
        now = _t.time()
        out = []
        for r in self.mem.con.execute(
                "SELECT key, value, updated_at FROM agent_state WHERE agent=? "
                "ORDER BY key ASC", (agent,)):
            age_d = (now - r["updated_at"]) / 86400
            stale = f" (stale, set {int(age_d)}d ago)" if age_d > 7 else ""
            out.append(f"- {r['key']}: {r['value']}{stale}")
        return out

    def _items_recall(self, query: str) -> list[str]:
        """Read-only RRF retrieval: BM25 + recency + importance rank lists,
        fused with score = sum 1/(rrf_k + rank). No DB writes (purity)."""
        sql = ("SELECT e.id, e.ts, e.agent, e.kind, e.content, e.importance, "
               "bm25(episodes_fts) AS rank "
               "FROM episodes_fts f JOIN episodes e ON e.id = f.rowid "
               "WHERE episodes_fts MATCH ? ORDER BY rank LIMIT ?")
        cand = self.mem.con.execute(
            sql, (_core._fts_query(query), self.cfg["recall_k"])).fetchall()
        if not cand:
            return []
        kk = self.cfg["rrf_k"]
        # three deterministic rank lists (ties broken by id DESC = newer first)
        by_bm25 = sorted(cand, key=lambda r: (r["rank"], -r["id"]))
        by_recency = sorted(cand, key=lambda r: (-r["ts"], -r["id"]))
        by_importance = sorted(cand, key=lambda r: (-r["importance"], -r["id"]))
        score: dict[int, float] = {}
        for lst in (by_bm25, by_recency, by_importance):
            for pos, r in enumerate(lst):
                score[r["id"]] = score.get(r["id"], 0.0) + 1.0 / (kk + pos)
        fused = sorted(cand, key=lambda r: (-score[r["id"]], -r["id"]))
        cap = self.cfg["recall_item_chars"]
        out = []
        for r in fused:
            c = " ".join(r["content"].split())
            if len(c) > cap:
                c = c[:cap] + f"... [full: memory_get_episode({r['id']})]"
            out.append(f"- [ep:{r['id']}|{_date(r['ts'])}|{r['agent']}|{r['kind']}] {c}")
        return out

    def _items_turns(self, turns: list) -> list[str]:
        """Caller-provided turns (decision D3), oldest first. On overflow the
        OLDEST are dropped, so items are reversed for ranking then restored."""
        cap = self.cfg["turn_item_chars"]
        out = []
        for t in turns:
            if isinstance(t, dict):
                role, content = t.get("role", "?"), str(t.get("content", ""))
            else:
                role, content = "?", str(t)
            content = " ".join(content.split())
            if len(content) > cap:
                content = content[:cap] + "..."
            out.append(f"[{role}] {content}")
        return out

    # -- budget engine ----------------------------------------------------

    def compile(self, agent: str, task: str | None = None,
                query: str | None = None, turns: list | None = None,
                budget: int | None = None) -> CompiledContext:
        total = int(budget or self.cfg["budget_total"])
        scale = total / DEFAULTS["budget_total"]
        quota = {k: max(1, int(v * scale)) for k, v in self.cfg["budgets"].items()}
        # headroom (total - sum of quotas) seeds the pool
        pool = total - sum(quota.values())

        task_text = (task or "").strip()
        recite = ""
        if task_text:
            first = " ".join(task_text.split())[:200]
            recite = f"REMINDER (task frame, do not drop): {first}"

        spec = [
            # (label, quota_key, items, pointer_fn, keep_newest)
            ("s1 protocol", "protocol", self._items_protocol(agent), None, False),
            ("s2 lessons", "lessons", self._items_lessons(agent),
             lambda n: f"(+{n} more lessons: memory_get_lessons())", False),
            ("s3 facts", "facts", self._items_facts(),
             lambda n: f"(+{n} more facts: memory_get_facts(subject))", False),
            ("s3b state", "state", self._items_state(agent),
             lambda n: f"(+{n} more keys: memory_get_state(agent))", False),
            ("s4 task", "task",
             [ln for ln in task_text.splitlines() if ln.strip()], None, False),
            ("s5 recall", "recall",
             self._items_recall(query) if query else [],
             lambda n: f'(+{n} more: memory_recall("{_q(query)}"))', False),
            ("s6 turns", "turns", self._items_turns(turns or []),
             lambda n: f"({n} older turns omitted)", True),
            ("s7 recite", "recite", [recite] if recite else [], None, False),
        ]

        sections: list[Section] = []
        for label, qkey, items, pointer, keep_newest in spec:
            cap = quota[qkey] + max(0, pool)
            # reserve room for the section header line inside the cap
            text, used, dropped = _fit(items, max(1, cap - 16), pointer, keep_newest)
            if items:  # header shows fill state (Letta-style)
                text = f"[{label} {used}/{cap}]\n{text}" if text else ""
                used = count_tokens(text) if text else 0
            sections.append(Section(label, cap, used, text, dropped))
            pool = cap - used

        # stable artifact = s1..s3b (protocol, lessons, facts, working state)
        stable = "\n\n".join(s.text for s in sections[:4] if s.text)
        volatile = "\n\n".join(s.text for s in sections[4:] if s.text)
        total_used = sum(s.used for s in sections)
        return CompiledContext(
            stable=stable, volatile=volatile, sections=sections,
            total_tokens=total_used,
            stable_hash=hashlib.sha256(stable.encode("utf-8")).hexdigest())


# ---------------------------------------------------------------- helpers

def _date(ts: float) -> str:
    import time
    return time.strftime("%Y-%m-%d", time.localtime(ts))


def _q(s: str | None) -> str:
    return (s or "").replace('"', "'")


def _fit(items: list[str], cap: int, pointer, keep_newest: bool
         ) -> tuple[str, int, int]:
    """Greedy fill at item boundary. Items are ranked best-first, except
    keep_newest (turns): there the LAST items win, so we fill from the end.
    Returns (text, used_tokens, dropped_count)."""
    if not items:
        return "", 0, 0
    order = list(reversed(items)) if keep_newest else items
    kept: list[str] = []
    used = 0
    dropped = 0
    for it in order:
        t = count_tokens(it) + 1  # +1 newline
        if used + t > cap and kept:
            dropped += 1
            continue
        if t > cap and not kept:  # single item over cap: hard-trim by chars
            ratio = cap / t
            it = it[: max(20, int(len(it) * ratio * 0.9))] + "..."
            t = count_tokens(it) + 1
        kept.append(it)
        used += t
    if keep_newest:
        kept.reverse()
    if dropped and pointer:
        pl = pointer(dropped)
        kept.append(pl)
        used += count_tokens(pl) + 1
    return "\n".join(kept), used, dropped
