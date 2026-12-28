"""
compiler.py - VivaMem Context Compiler (component 1).

Context is a COMPILED ARTIFACT: a pure function of persisted state.

    compile_context(agent, task, query, turns, budget) -> CompiledContext

Properties:
  - Deterministic: same DB state + same inputs => byte-identical output.
  - Pure: never writes to the DB (no access_count / hits / recall_log side
    effects; recall runs with log=False, which since the 2026-09-06 audit
    queues nothing either).
  - Budgeted: the budget is measured on the RENDERED artifact, i.e. on
    count_tokens(stable + "\\n\\n" + volatile) with the same counter reported
    in the output. Per-section quotas, deterministic overflow redistribution
    (unused quota flows down), truncation at item boundary with a restorable
    pointer line (never destroys data, only references it). If even after
    trimming every section the artifact does not fit, compile REFUSES with
    BudgetError instead of returning something over budget.
  - Cache-friendly: output split into a STABLE block (depends only on agent
    and DB state: no timestamps, no task text, immutable sort keys) and a
    VOLATILE tail.

Sections, ordered by mutation frequency (coldest first):
  STABLE   s1 protocol | s2 lessons | s3 facts | s3b working state
  VOLATILE s4 task | s4b task facts | s5 recall | s6 turns | s7 recite

Token counter (CMP-01, corrected by the parent): tiktoken o200k_base when
installed; otherwise the UTF-8 BYTE COUNT, with no division. Bytes are an
upper bound for every tokenizer in use (no tokenizer emits more tokens than
bytes), so the fallback can only over-estimate. `counter_name()` says which
one is active and CompiledContext.token_counter carries it to the consumer.
"""

from __future__ import annotations

import hashlib
import math
import os
import re
from dataclasses import dataclass, asdict, field
from pathlib import Path
from typing import Any, Optional

import core as _core
from core import VivaMem

DEFAULT_CONFIG = os.environ.get(
    "VIVAMEM_COMPILER_CONFIG", str(Path.home() / ".vivamem" / "compiler.toml"))

# ----------------------------------------------------------------- tokens

_ENCODER: Any = None  # None = not tried, False = unavailable
COUNTER_TIKTOKEN = "tiktoken:o200k_base"
COUNTER_HEURISTIC = "heuristic:utf8-bytes"


def _encoder():
    global _ENCODER
    if _ENCODER is None:
        if os.environ.get("VIVAMEM_TOKEN_COUNTER", "").strip() == "heuristic":
            _ENCODER = False
        else:
            try:
                import tiktoken
                _ENCODER = tiktoken.get_encoding("o200k_base")
            except Exception:
                _ENCODER = False
    return _ENCODER


def count_tokens(text: str) -> int:
    """tiktoken o200k_base if available (local, offline after first cache),
    else the UTF-8 byte count: a conservative upper bound, never chars/4."""
    enc = _encoder()
    if enc:
        return len(enc.encode(text, disallowed_special=()))
    return len((text or "").encode("utf-8"))


def counter_name() -> str:
    return COUNTER_TIKTOKEN if _encoder() else COUNTER_HEURISTIC


class BudgetError(ValueError):
    """The requested budget cannot hold even the minimal artifact."""


# ----------------------------------------------------------------- config

# Per-section quotas at budget_total=15000; scaled proportionally otherwise.
# CMP-07: `task_facts` (s4b) & `task_lessons` (s4c) carved out of `recall`.
DEFAULTS: dict[str, Any] = {
    "budget_total": 15000,
    "budgets": {"protocol": 1500, "lessons": 1500, "facts": 1700, "state": 800,
                "task": 1000, "task_facts": 600, "task_lessons": 400,
                "recall": 4000, "turns": 3000, "recite": 100},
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
    """CMP-04: every quota >= 1; if the quotas exceed budget_total they are
    scaled proportionally and the fact is recorded in cfg['_warnings'],
    which compile() copies into CompiledContext.warnings."""
    cfg = {**DEFAULTS, "budgets": dict(DEFAULTS["budgets"]),
           "protocol_files": dict(DEFAULTS["protocol_files"]), "_warnings": []}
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
    for k, v in list(cfg["budgets"].items()):
        try:
            iv = int(v)
        except (TypeError, ValueError):
            iv = 1
        if iv < 1:
            cfg["_warnings"].append(f"quota '{k}'={v} non valida, portata a 1")
            iv = 1
        cfg["budgets"][k] = iv
    try:
        cfg["budget_total"] = max(1, int(cfg["budget_total"]))
    except (TypeError, ValueError):
        cfg["_warnings"].append("budget_total non valido, ripristinato a 15000")
        cfg["budget_total"] = DEFAULTS["budget_total"]
    total_q = sum(cfg["budgets"].values())
    if total_q > cfg["budget_total"]:
        ratio = cfg["budget_total"] / total_q
        cfg["budgets"] = {k: max(1, int(v * ratio)) for k, v in cfg["budgets"].items()}
        cfg["_warnings"].append(
            f"quote di sezione ({total_q}) oltre budget_total "
            f"({cfg['budget_total']}): riscalate per {ratio:.3f}")
    return cfg


# ------------------------------------------------------------------ model

@dataclass
class Section:
    label: str
    budget: int      # effective cap for this compile (quota + inherited pool)
    used: int        # tokens actually used (rendered text incl. header)
    text: str        # rendered text ("" if empty)
    dropped: int     # items dropped for budget


@dataclass
class CompiledContext:
    stable: str
    volatile: str
    sections: list[Section]
    total_tokens: int          # count_tokens(stable + "\n\n" + volatile)
    stable_hash: str
    section_sum_tokens: int = 0
    token_counter: str = ""
    budget: int = 0
    warnings: list[str] = field(default_factory=list)
    sources: dict = field(default_factory=dict)   # section -> ids rendered
    omitted: dict = field(default_factory=dict)   # section -> ids dropped

    def to_dict(self) -> dict:
        return {"stable": self.stable, "volatile": self.volatile,
                "total_tokens": self.total_tokens,
                "section_sum_tokens": self.section_sum_tokens,
                "token_counter": self.token_counter, "budget": self.budget,
                "stable_hash": self.stable_hash,
                "warnings": list(self.warnings),
                "sources": self.sources, "omitted": self.omitted,
                "sections": [asdict(s) for s in self.sections]}


# --------------------------------------------------------------- compiler

# Order in which sections give up items when the rendered total exceeds the
# budget (CMP-03, extended by the parent to EVERY section): volatile first,
# then stable, protocol last and never below its head line.
_TRIM_ORDER = ("s5 recall", "s6 turns", "s4c task lessons", "s4b task facts", "s4 task",
               "s2 lessons", "s3 facts", "s3b state", "s7 recite", "s1 protocol")
_TASK_ID_RE = re.compile(r"\btask[_ ]?id\s*[:=]\s*([\w\-.]+)", re.I)


class ContextCompiler:
    def __init__(self, mem: VivaMem, config_path: str = DEFAULT_CONFIG):
        self.mem = mem
        self.cfg = load_config(config_path)

    # -- section item builders (each returns list of (line, id)); items are
    #    already ranked: they are dropped from the END on overflow ---------

    def _items_protocol(self, agent: str) -> list[tuple[str, Any]]:
        path = self.cfg["protocol_files"].get(agent) or self.cfg["protocol_default"]
        if path and Path(str(path)).expanduser().exists():
            text = Path(str(path)).expanduser().read_text(encoding="utf-8").strip()
        else:
            text = _BUILTIN_PROTOCOL
        head = f"Agent: {agent}."
        return [(head, None)] + [(ln, None) for ln in text.splitlines() if ln.strip()]

    def _items_lessons(self, agent: str) -> list[tuple[str, Any]]:
        """Stessa selezione di STATE (una sola implementazione, non due).

        Prima filtrava con `scope='global' OR scope=?` per uguaglianza esatta
        col nome agente, ma in archivio esistono decine di scope distinti come
        'storefront-theme' o 'acme-shop localization' che nessun agente
        porta come nome: molte lezioni risultavano irraggiungibili da qui."""
        rows = self.mem._select_lessons(agent, 40)
        return [(f"- [L{r['id']}|{r['scope']}] {r['lesson']}", f"L{r['id']}")
                for r in rows]

    def _fact_line(self, f) -> str:
        src = f" [ep:{f['source_episode_id']}]" if f["source_episode_id"] else ""
        pin = "PIN " if f["pinned_manual"] else ""
        since = _date(f["valid_at"]) if f["valid_at"] else "?"
        obj = " ".join(str(
            f["value"] if f["value"] is not None else (f["target_name"] or "?")
        ).split())
        if len(obj) > _core.FACT_OBJ_CHARS:
            obj = obj[:_core.FACT_OBJ_CHARS].rsplit(" ", 1)[0] + " [...]"
        pred = f["relation"].lower().replace("_", " ")
        return (f"- {pin}{f['subject']} :: {pred} = {obj}"
                f" (c={f['confidence']:.1f}, since {since}){src}")

    def _items_facts(self) -> list[tuple[str, Any]]:
        """Ordinamento per state_rank persistito e quota di 2 righe per entita'.

        Prima: `ORDER BY pinned DESC, s.name ASC`. Con 265 fatti pinnati su 446
        il criterio effettivo era l'ordine alfabetico del soggetto, quindi il
        blocco si fermava sulla lettera C e una sola entita' poteva occuparne
        un quarto. TMP-01: "attivo" e' active_edge_sql (TTL compreso)."""
        import graph as _g
        act, actp = _g.active_edge_sql()
        rows = self.mem.con.execute(f"""
            SELECT * FROM (
              SELECT e.id, e.slot, e.relation, e.value, e.confidence, e.pinned,
                     e.pinned_manual, e.state_rank, e.valid_at,
                     e.source_episode_id, s.name AS subject,
                     t.name AS target_name,
                     ROW_NUMBER() OVER (PARTITION BY e.source_id
                        ORDER BY e.state_rank DESC, e.id ASC) AS rn
              FROM edges e JOIN entities s ON s.id = e.source_id
              LEFT JOIN entities t ON t.id = e.target_id
              WHERE {act}
            ) WHERE rn <= 2
            ORDER BY pinned_manual DESC, state_rank DESC, id ASC
        """, actp).fetchall()
        return [(self._fact_line(f), f["id"]) for f in rows]

    def _items_task_facts(self, task: str, query: str,
                          exclude: set) -> list[tuple[str, Any]]:
        """CMP-07: fatti attivi delle entita' nominate nel task o nella query
        (stessa risoluzione n-gram del ramo entita' del recall), esclusi quelli
        gia' resi in s3. Sezione VOLATILE: cosi' il blocco stabile resta
        indipendente dal task e il prompt caching continua a funzionare."""
        text = " ".join(x for x in (task or "", query or "") if x).strip()
        if not text:
            return []
        ents = self.mem._entities_in_text(text)
        if not ents:
            return []
        import graph as _g
        act, actp = _g.active_edge_sql()
        fam: list[int] = []
        for eid in list(ents)[:8]:
            fam += self.mem.graph._family(eid)
        fam = sorted(set(fam))
        if not fam:
            return []
        ph = ",".join("?" * len(fam))
        rows = self.mem.con.execute(f"""
            SELECT e.id, e.slot, e.relation, e.value, e.confidence, e.pinned,
                   e.pinned_manual, e.state_rank, e.valid_at,
                   e.source_episode_id, s.name AS subject, t.name AS target_name
            FROM edges e JOIN entities s ON s.id = e.source_id
            LEFT JOIN entities t ON t.id = e.target_id
            WHERE e.source_id IN ({ph}) AND {act}
            ORDER BY e.state_rank DESC, e.id ASC LIMIT 60
        """, fam + actp).fetchall()
        return [(self._fact_line(f), f["id"]) for f in rows
                if f["id"] not in exclude]

    def _items_task_lessons(self, agent: str, task: str, query: str) -> list[tuple[str, Any]]:
        """Lezioni pertinenti al task/query correnti (s4c, volatile): rende
        raggiungibili anche lezioni di dominio fuori dalle top statiche di s2."""
        queries = [q.strip() for q in (query or "", task or "") if q and q.strip()]
        if not queries:
            return []
        merged: list[dict] = []
        seen_ids: set[int] = set()
        for q in queries:
            for r in self.mem.recall_lessons(q, agent=agent, limit=5):
                if r["id"] not in seen_ids:
                    seen_ids.add(r["id"])
                    merged.append(r)
        cap = max(240, _core.STATE_LESSON_CHARS)
        out: list[tuple[str, Any]] = []
        for r in merged[:5]:
            t = " ".join(str(r["lesson"]).split())
            if len(t) > cap:
                t = t[:cap].rsplit(" ", 1)[0] + "..."
            out.append((f"- [L{r['id']}|{r['scope']}] {t}", f"L{r['id']}"))
        return out

    def _items_state(self, agent: str) -> tuple[list[tuple[str, Any]], list]:
        """Working state (c3, D7): per-agent keys, sorted, stale-marked (D9).

        TSK-05: expired keys are hidden and counted. CMP-08: `task:<id>:*`
        keys are collapsed into ONE pointer line in the stable block (which
        must not depend on the current task); the current task's own keys
        are rendered in the volatile s4 section by the caller."""
        import time as _t
        now = _t.time()
        out, task_rows, expired, task_n = [], [], 0, 0
        for r in self.mem.con.execute(
                "SELECT key, value, updated_at, task_id, expires_at FROM agent_state "
                "WHERE agent=? ORDER BY key ASC", (agent,)):
            if r["expires_at"] and r["expires_at"] < now:
                expired += 1
                continue
            if r["key"].startswith("task:"):
                task_n += 1
                task_rows.append(dict(r))
                continue
            age_d = (now - r["updated_at"]) / 86400
            stale = f" (stale, set {int(age_d)}d ago)" if age_d > 7 else ""
            out.append((f"- {r['key']}: {r['value']}{stale}", r["key"]))
        if task_n:
            out.append((f"- (+{task_n} keys of tasks: memory_get_state(agent))",
                        "task-keys"))
        if expired:
            out.append((f"- (+{expired} expired keys hidden: memory_get_state(agent))",
                        "expired-keys"))
        return out, task_rows

    def _items_recall(self, query: str) -> list[tuple[str, Any]]:
        """Delega a core.recall (log disattivato: compile deve restare puro).

        Prima costruiva una RRF su tre ORDINAMENTI DELLO STESSO POOL BM25 da 40
        candidati, quindi non fondeva niente: senza liste indipendenti nessun
        ramo puo' introdurre un documento che il lessico non aveva gia' trovato.
        E non escludeva i dump, che finivano in cima alla sezione."""
        # Si chiedono piu' candidati del necessario: e' il motore di budget a
        # decidere quanti ne stanno, e a lasciare la riga di puntatore per
        # recuperare gli altri. Chiederne pochi significherebbe decidere qui,
        # senza sapere quanto spazio resta dopo protocollo, lezioni e fatti.
        res = self.mem.recall(query, k=min(25, max(12, self.cfg["recall_k"] // 2)),
                              tier="curated", with_context=False, log=False)
        cap = self.cfg["recall_item_chars"]
        out = []
        for r in res:
            c = _core.neutralize_delimiters(r.content)
            c = " ".join(c.split())
            if len(c) > cap:
                c = c[:cap] + f"... [full: memory_get_episode({r.id})]"
            sk = r.source_kind or ""
            if r.trust is not None and int(r.trust) >= 2:
                src_tag = f"|{sk or 'unknown'}|t2/untrusted"
            elif sk:
                src_tag = f"|{sk}"
            else:
                src_tag = ""
            out.append((f"- [ep:{r.id}|{_date(r.ts)}|{r.agent}|{r.kind}{src_tag}] {c}", r.id))
        return out

    def _items_turns(self, turns: list) -> list[tuple[str, Any]]:
        """Caller-provided turns (decision D3), oldest first. On overflow the
        OLDEST are dropped, so items are reversed for ranking then restored."""
        cap = self.cfg["turn_item_chars"]
        out = []
        for i, t in enumerate(turns):
            if isinstance(t, dict):
                role, content = t.get("role", "?"), str(t.get("content", ""))
            else:
                role, content = "?", str(t)
            content = " ".join(content.split())
            if len(content) > cap:
                content = content[:cap] + "..."
            out.append((f"[{role}] {content}", i))
        return out

    # -- budget engine ----------------------------------------------------

    def compile(self, agent: str, task: str | None = None,
                query: str | None = None, turns: list | None = None,
                budget: int | None = None,
                task_id: str | None = None) -> CompiledContext:
        with self.mem._wlock:
            total = int(budget or self.cfg["budget_total"])
            if total < 1:
                raise BudgetError("budget deve essere >= 1")
            scale = total / self.cfg["budget_total"]
            quota = {k: max(1, int(v * scale)) for k, v in self.cfg["budgets"].items()}
            warnings = list(self.cfg.get("_warnings", []))

            task_text = (task or "").strip()
            recite = ""
            if task_text:
                first = " ".join(task_text.split())[:200]
                recite = f"REMINDER (task frame, do not drop): {first}"
            if not task_id and task_text:
                m = _TASK_ID_RE.search(task_text)
                task_id = m.group(1) if m else None

            state_items, task_rows = self._items_state(agent)
            task_lines = [(ln, None) for ln in task_text.splitlines() if ln.strip()]
            if task_id:
                pref = f"task:{task_id}:"
                for r in task_rows:
                    if r["key"].startswith(pref):
                        task_lines.append((f"- {r['key']}: {r['value']}", r["key"]))
            facts_items = self._items_facts()

            # s4b esclude i fatti RESI in s3 (non tutti i candidati): si calcola
            # una volta sui candidati dell'entita' e si filtra dopo il fit di s3.
            task_fact_items = self._items_task_facts(task_text, query or "", set())
            task_lesson_items = self._items_task_lessons(agent, task_text, query or "")
            # (label, quota_key, items, pointer_fn, keep_newest)
            spec = [
                ("s1 protocol", "protocol", self._items_protocol(agent), None, False),
                ("s2 lessons", "lessons", self._items_lessons(agent),
                 lambda n: f"(+{n} more lessons: memory_get_lessons())", False),
                ("s3 facts", "facts", facts_items,
                 lambda n: f"(+{n} more facts: memory_get_facts(subject))", False),
                ("s3b state", "state", state_items,
                 lambda n: f"(+{n} more keys: memory_get_state(agent))", False),
                ("s4 task", "task", task_lines, None, False),
                ("s4b task facts", "task_facts", task_fact_items,
                 lambda n: f"(+{n} more task facts: memory_get_facts(subject))", False),
                ("s4c task lessons", "task_lessons", task_lesson_items,
                 lambda n: f"(+{n} more task lessons: memory_get_lessons())", False),
                ("s5 recall", "recall",
                 self._items_recall(query) if query else [],
                 lambda n: f'(+{n} more: memory_recall("{_q(query)}"))', False),
                ("s6 turns", "turns", self._items_turns(turns or []),
                 lambda n: f"({n} older turns omitted)", True),
                ("s7 recite", "recite", [(recite, None)] if recite else [], None, False),
            ]
            # Precompute per-item token costs once so rendered-budget trim rounds
            # do not re-tokenize every candidate item (O(N) instead of O(rounds*N)).
            spec = [
                (label, qkey,
                 [(ln, iid, count_tokens(ln) + 1) for ln, iid in items],
                 pointer, keep_newest)
                for label, qkey, items, pointer, keep_newest in spec
            ]
            reserve_cache: dict[tuple[str, int], int] = {}
            # how many items each section may keep; None = all that fit the cap
            keep_max: dict[str, Optional[int]] = {label: None for label, *_ in spec}

            def render() -> tuple[list[Section], dict, dict, str, str, int, dict]:
                pool = total - sum(quota.values())
                sections: list[Section] = []
                sources: dict[str, list] = {}
                omitted: dict[str, list] = {}
                kept_n: dict[str, int] = {}
                for label, qkey, items, pointer, keep_newest in spec:
                    if label == "s4b task facts":
                        shown = set(sources.get("s3 facts", []))
                        items = [it for it in items if it[1] not in shown]
                    elif label == "s4c task lessons":
                        shown = set(sources.get("s2 lessons", []))
                        items = [it for it in items if it[1] not in shown]
                    cap = quota[qkey] + max(0, pool)
                    # CMP-05: header reserve measured on the real header shape
                    if items:
                        rkey = (label, cap)
                        reserve = reserve_cache.get(rkey)
                        if reserve is None:
                            reserve = count_tokens(f"[{label} {cap}/{cap}]\n")
                            reserve_cache[rkey] = reserve
                    else:
                        reserve = 0
                    text, used, dropped, kept_ids, drop_ids, n_kept = _fit(
                        items, max(1, cap - reserve), pointer, keep_newest,
                        keep_max[label])
                    if items:  # header shows fill state (Letta-style)
                        text = f"[{label} {used}/{cap}]\n{text}" if text else ""
                        used = count_tokens(text) if text else 0
                    sections.append(Section(label, cap, used, text, dropped))
                    sources[label] = kept_ids
                    omitted[label] = drop_ids
                    kept_n[label] = n_kept
                    pool = cap - used
                stable = "\n\n".join(s.text for s in sections[:4] if s.text)
                volatile = "\n\n".join(s.text for s in sections[4:] if s.text)
                rendered = count_tokens(stable + "\n\n" + volatile) if (
                    stable and volatile) else count_tokens(stable or volatile)
                return sections, sources, omitted, stable, volatile, rendered, kept_n

            sections, sources, omitted, stable, volatile, rendered, kept_count = render()
            # CMP-03: enforce on the RENDERED total, against every section.
            rounds = 0
            while rendered > total and rounds < 500:
                rounds += 1
                target = None
                for label in _TRIM_ORDER:
                    n = kept_count[label]
                    floor = 1 if label == "s1 protocol" else 0
                    if n > floor:
                        target = label
                        break
                if target is None:
                    break
                keep_max[target] = kept_count[target] - 1
                (sections, sources, omitted, stable, volatile, rendered,
                 kept_count) = render()
            if rendered > total:
                raise BudgetError(
                    f"budget {total} token troppo piccolo: anche il solo blocco minimo "
                    f"(protocollo ridotto alla riga di testa) misura {rendered} token "
                    f"con il contatore {counter_name()}. Alza il budget o riduci il "
                    f"protocollo dell'agente.")
            if rounds:
                warnings.append(
                    f"budget applicato sul testo reso: {rounds} riduzioni oltre le "
                    f"quote di sezione")

            return CompiledContext(
                stable=stable, volatile=volatile, sections=sections,
                total_tokens=rendered,
                section_sum_tokens=sum(s.used for s in sections),
                token_counter=counter_name(), budget=total, warnings=warnings,
                sources=sources, omitted=omitted,
                stable_hash=hashlib.sha256(stable.encode("utf-8")).hexdigest())


# ---------------------------------------------------------------- helpers

def _date(ts: float) -> str:
    import time
    return time.strftime("%Y-%m-%d", time.localtime(ts))


def _q(s: str | None) -> str:
    return (s or "").replace('"', "'")


def _fit(items: list[tuple[str, Any] | tuple[str, Any, int]], cap: int,
         pointer, keep_newest: bool,
         keep_max: Optional[int] = None
         ) -> tuple[str, int, int, list, list, int]:
    """Greedy fill at item boundary. Items are ranked best-first, except
    keep_newest (turns): there the LAST items win, so we fill from the end.
    Accepts `(text, id)` or precomputed `(text, id, tok_cost)` items.
    keep_max caps the number of items kept (used by the rendered-budget
    trim loop). Returns (text, used_tokens, dropped_count, kept_ids,
    dropped_ids, n_kept)."""
    if not items:
        return "", 0, 0, [], [], 0
    order = list(reversed(items)) if keep_newest else items
    kept: list[str] = []
    kept_ids: list = []
    drop_ids: list = []
    used = 0
    dropped = 0
    for row in order:
        if len(row) == 3:
            it, iid, t = row
        else:
            it, iid = row
            t = count_tokens(it) + 1  # +1 newline
        if keep_max is not None and len(kept) >= keep_max:
            dropped += 1
            drop_ids.append(iid)
            continue
        if used + t > cap and kept:
            dropped += 1
            drop_ids.append(iid)
            continue
        if t > cap and not kept:  # single item over cap: hard-trim by chars
            ratio = cap / t
            it = it[: max(20, int(len(it) * ratio * 0.9))] + "..."
            t = count_tokens(it) + 1
        kept.append(it)
        kept_ids.append(iid)
        used += t
    if keep_newest:
        kept.reverse()
        kept_ids.reverse()
    n_kept = len(kept)
    if dropped and pointer:
        pl = pointer(dropped)
        kept.append(pl)
        used += count_tokens(pl) + 1
    return ("\n".join(kept), used, dropped,
            [i for i in kept_ids if i is not None],
            [i for i in drop_ids if i is not None], n_kept)
