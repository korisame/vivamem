"""
sleep.py - VivaMem 2.0 Sleep Cycle (component 4).

Nightly consolidation in two phases:
  PHASE 1 (deterministic, always): consolidate() heuristics + WAL checkpoint
  + regenerate global and per-agent STATE files + surface pending merges and
  stale working-state keys + write a sleep-report episode.
  PHASE 2 (LLM on subscription CLIs, optional): promote episodic -> semantic.
  Batched episodes (cap 50 / 30K chars, carry-over cursor in meta) go to a
  cheap model; STRICT JSON comes back; proposals are applied with capped
  confidence and full provenance. Malformed output aborts phase 2 cleanly.

Episodes are NEVER modified or deleted. Decisions D10/D11/D12.

CLI:
  .venv/bin/python sleep.py --nightly    # phase 1 + phase 2 (cron)
  .venv/bin/python sleep.py --phase1     # deterministic only
  .venv/bin/python sleep.py --dry-run    # phase 2 prompt + parsed proposals,
                                         # nothing applied
"""

from __future__ import annotations

import difflib
import json
import re
import sys
import time
from typing import Any, Optional

from core import VivaMem
from router import Router, RouterUnavailable
from runner import RunnerError

EPISODE_CAP = 50          # D12
CHARS_CAP = 30_000        # D12
CONFIDENCE_CAP = 0.6      # D11
MERGE_SCORE_MIN = 0.85    # D11: LLM accept counts only if score also agrees
EDGES_CONTEXT_CAP = 60    # active edges shown for contradiction checking
SLEEP_AGENT = "sleep-cycle"

PROMPT_TEMPLATE = """You are the nightly memory consolidation job of a \
multi-agent system.
Extract durable structure from yesterday's raw episodes. Reply with ONE \
JSON object, no markdown fences, no commentary, exactly this shape:

{{"proposed_edges": [{{"source": "entity name", "relation": "ALL_CAPS",
  "value": "literal value or null", "target": "entity name or null",
  "confidence": 0.0, "source_episode_id": 0}}],
 "proposed_lessons": [{{"lesson": "reusable heuristic", "scope": "global"}}],
 "contradictions": [{{"edge_ids": [0], "why": "short reason"}}],
 "merge_judgments": [{{"queue_id": 0, "accept": true, "why": "short"}}]}}

Rules:
- Only durable, business-relevant structure (prices, states, routings,
  preferences, relationships). No chit-chat, no one-off trivia.
- source_episode_id MUST be the id of the episode the fact comes from.
- Lessons are reusable heuristics ("when X happens, do Y"), not facts.
- contradictions: only for ACTIVE EDGES below that conflict with each other
  or with the episodes. Do not invent.
- merge_judgments: only for the PENDING MERGES listed below, if any.
- Empty lists are fine. Quality over quantity.

ACTIVE EDGES (id | fact):
{edges}

PENDING MERGES (queue_id | score | name_a | name_b):
{merges}

EPISODES (id | date | agent | kind | content):
{episodes}
"""


class SleepCycle:
    def __init__(self, mem: VivaMem | None = None):
        self.mem = mem or VivaMem()

    # ------------------------------------------------------------ phase 1

    def phase1(self) -> dict:
        m = self.mem
        rep = m.consolidate()  # promote, retire, regenerate global STATE.md
        agents = [r["agent"] for r in m.con.execute(
            "SELECT DISTINCT agent FROM agent_state ORDER BY agent")]
        for a in agents:
            m.generate_state(agent=a)
        m.con.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        stale = [dict(r) for r in m.con.execute(
            "SELECT agent, key, value FROM agent_state WHERE updated_at < ? "
            "ORDER BY agent, key", (time.time() - 7 * 86400,))]
        pending = self.mem.graph.pending_merges(limit=50)
        rotated = Router.rotate_log()
        rep.update({"agent_states_regenerated": agents,
                    "stale_state_keys": stale,
                    "pending_merges": len(pending),
                    "router_log_rotated": rotated})
        return rep

    # ------------------------------------------------------------ phase 2

    def _batch(self) -> tuple[list[dict], int]:
        """Episodes after the carry-over cursor, capped by count and chars."""
        cursor = int((self.mem.con.execute(
            "SELECT value FROM meta WHERE key='sleep_cursor'").fetchone()
            or {"value": 0})["value"])
        rows = self.mem.con.execute(
            "SELECT id, ts, agent, kind, content FROM episodes WHERE id > ? "
            "AND agent != ? ORDER BY id ASC LIMIT ?",
            (cursor, SLEEP_AGENT, EPISODE_CAP)).fetchall()
        batch, chars = [], 0
        for r in rows:
            c = r["content"][:2000]
            if chars + len(c) > CHARS_CAP and batch:
                break
            chars += len(c)
            batch.append({"id": r["id"], "ts": r["ts"], "agent": r["agent"],
                          "kind": r["kind"], "content": c})
        return batch, cursor

    def _prompt(self, batch: list[dict]) -> str:
        edges = "\n".join(
            f"{r['id']} | {r['fact']}" for r in self.mem.con.execute(
                "SELECT id, fact FROM edges WHERE invalid_at IS NULL "
                "AND expired_at IS NULL ORDER BY id DESC LIMIT ?",
                (EDGES_CONTEXT_CAP,))) or "(none)"
        merges = "\n".join(
            f"{p['id']} | {p['score']} | {p['name_a']} | {p['name_b']}"
            for p in self.mem.graph.pending_merges(limit=20)) or "(none)"
        eps = "\n".join(
            f"{e['id']} | {time.strftime('%Y-%m-%d', time.localtime(e['ts']))} "
            f"| {e['agent']} | {e['kind']} | {' '.join(e['content'].split())}"
            for e in batch)
        return PROMPT_TEMPLATE.format(edges=edges, merges=merges, episodes=eps)

    @staticmethod
    def _parse(raw: str) -> Optional[dict]:
        """Strict-ish: accept the first {...} block, require dict-of-lists."""
        m = re.search(r"\{.*\}", raw, re.DOTALL)
        if not m:
            return None
        try:
            obj = json.loads(m.group(0))
        except json.JSONDecodeError:
            return None
        if not isinstance(obj, dict):
            return None
        out = {}
        for k in ("proposed_edges", "proposed_lessons", "contradictions",
                  "merge_judgments"):
            v = obj.get(k, [])
            if not isinstance(v, list):
                return None
            out[k] = v
        return out

    def _apply(self, prop: dict, batch_ids: set[int]) -> dict:
        g = self.mem.graph
        applied = {"edges": 0, "lessons": 0, "merges": 0,
                   "skipped": [], "contradictions": prop["contradictions"][:10]}
        for e in prop["proposed_edges"]:
            try:
                src, rel = str(e["source"]).strip(), str(e["relation"]).strip()
                sid = e.get("source_episode_id")
                if not src or not rel or sid not in batch_ids:
                    applied["skipped"].append(f"edge no provenance: {e}")
                    continue
                g.assert_edge(
                    source=src, relation=rel,
                    target=(str(e["target"]).strip()
                            if e.get("target") else None),
                    value=(str(e["value"]).strip()
                           if e.get("value") is not None else None),
                    confidence=min(CONFIDENCE_CAP, float(e.get("confidence", 0.5))),
                    agent=SLEEP_AGENT, source_episode_id=int(sid))
                applied["edges"] += 1
            except Exception as ex:
                applied["skipped"].append(f"edge {e}: {ex}")
        existing = [r["lesson"] for r in self.mem.con.execute(
            "SELECT lesson FROM lessons WHERE active=1")]
        for l in prop["proposed_lessons"]:
            try:
                text = str(l["lesson"]).strip()
                if not text:
                    continue
                if any(difflib.SequenceMatcher(None, text.lower(),
                                               x.lower()).ratio() > 0.9
                       for x in existing):
                    applied["skipped"].append(f"lesson dup: {text[:60]}")
                    continue
                scope = str(l.get("scope", "global")).strip() or "global"
                self.mem.add_lesson(text, agent=SLEEP_AGENT, scope=scope)
                existing.append(text)
                applied["lessons"] += 1
            except Exception as ex:
                applied["skipped"].append(f"lesson {l}: {ex}")
        pending = {p["id"]: p for p in g.pending_merges(limit=100)}
        for j in prop["merge_judgments"]:
            try:
                qid = int(j["queue_id"])
                if qid not in pending:
                    continue
                accept = bool(j.get("accept"))
                # D11: double agreement for accepts; rejects are safe alone
                if accept and pending[qid]["score"] < MERGE_SCORE_MIN:
                    applied["skipped"].append(
                        f"merge {qid}: LLM accept but score "
                        f"{pending[qid]['score']} < {MERGE_SCORE_MIN}")
                    continue
                g.judge_merge(qid, accept=accept)
                applied["merges"] += 1
            except Exception as ex:
                applied["skipped"].append(f"merge {j}: {ex}")
        return applied

    def phase2(self, runner=None, dry_run: bool = False) -> dict:
        batch, cursor = self._batch()
        if not batch:
            return {"status": "nothing_to_process", "cursor": cursor}
        prompt = self._prompt(batch)
        if dry_run:
            print(prompt)
        runner_name = None
        try:
            if runner is not None:  # injected (tests, manual override)
                raw = runner.run(prompt, tier="cheap")
                runner_name = runner.name
            else:  # component 5: routed, task kind 'extract' -> cheap tier
                res = Router().run("extract", prompt)
                raw, runner_name = res.output, res.runner
        except RouterUnavailable:
            return {"status": "skipped_no_runner", "cursor": cursor,
                    "batch": len(batch)}
        except RunnerError as ex:
            return {"status": f"runner_failed: {ex}", "cursor": cursor}
        prop = self._parse(raw)
        if prop is None:
            return {"status": "aborted_malformed_json", "cursor": cursor,
                    "raw_head": raw[:200]}
        if dry_run:
            return {"status": "dry_run", "proposals": prop, "batch": len(batch)}
        applied = self._apply(prop, {e["id"] for e in batch})
        new_cursor = batch[-1]["id"]
        self.mem.con.execute(
            "INSERT OR REPLACE INTO meta (key, value) VALUES ('sleep_cursor', ?)",
            (str(new_cursor),))
        self.mem.con.commit()
        return {"status": "ok", "runner": runner_name, "batch": len(batch),
                "cursor_from": cursor, "cursor_to": new_cursor, **applied}

    # -------------------------------------------------------------- night

    def run_nightly(self, dry_run: bool = False) -> dict:
        t0 = time.time()
        p1 = self.phase1()
        p2 = self.phase2(dry_run=dry_run)
        report = {"phase1": p1, "phase2": p2,
                  "duration_s": round(time.time() - t0, 1)}
        if not dry_run:
            self.mem.remember(
                "[sleep-report] " + json.dumps(report, ensure_ascii=False,
                                               default=str),
                agent=SLEEP_AGENT, kind="event",
                tags=["sleep-report"], importance=0.4)
            # report episode must not be re-consumed by the next phase 2
        return report


if __name__ == "__main__":
    sc = SleepCycle()
    if "--phase1" in sys.argv:
        out = sc.phase1()
    elif "--dry-run" in sys.argv:
        out = sc.run_nightly(dry_run=True)
    else:  # --nightly
        out = sc.run_nightly()
    print(json.dumps(out, ensure_ascii=False, indent=1, default=str))
