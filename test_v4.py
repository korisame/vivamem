"""
test_v4.py - Test suite for VivaMem v4.0 ("Miles Ahead").

Covers: schema v9 + edges_fts, _count_tokens_fast, edges.recall_count flush,
since_days semantic pre-filtering, recall_facts + auto_recall, Living Entity Briefs,
Bulk Auto-Distillation scorer, Self-Evolving Lessons, Proactive Radar,
UserPromptSubmit / Hermes hooks, and VivaMem Studio API + auth/CSRF/gateway.

Run:  .venv/bin/python test_v4.py
"""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from starlette.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parent))
os.environ.setdefault("VIVAMEM_EMBED_FAKE", "1")
os.environ.setdefault("HF_HUB_OFFLINE", "1")
os.environ.setdefault("TRANSFORMERS_OFFLINE", "1")

import briefs
import core
import distill
import lessons_evo
import local_http_service
import radar
import studio

PASS = 0
FAIL = 0
PY = sys.executable
ROOT = Path(__file__).resolve().parent


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  PASS  {name}")
    else:
        FAIL += 1
        print(f"  FAIL  {name}  {detail}")


def test_schema_and_tokens() -> None:
    print("== 1. Schema v9, edges_fts triggers, fast tokens ==")
    with tempfile.TemporaryDirectory() as td:
        m = core.VivaMem(os.path.join(td, "v4.db"))
        try:
            ver = m.con.execute("PRAGMA user_version").fetchone()[0]
            check("schema migrated to v9", ver == 9, f"got {ver}")
            tbls = {
                r[0]
                for r in m.con.execute("SELECT name FROM sqlite_master WHERE type='table'")
            }
            for req in ("entity_briefs", "bulk_distill_log", "lesson_merges", "open_loops", "edges_fts"):
                check(f"table {req} exists", req in tbls)

            ep = m.remember(
                "Helios Gateway uses Redis Sentinel for failover orchestration.",
                agent="codex", kind="decision", tags=["helios"], importance=0.8,
            )
            m.assert_fact(
                "Helios Gateway", "uses", "Redis Sentinel",
                agent="codex", source_episode_id=ep, confidence=0.9,
            )
            fts_hits = m.con.execute(
                "SELECT rowid FROM edges_fts WHERE edges_fts MATCH '\"Sentinel\"'"
            ).fetchall()
            check("edges_fts insert trigger indexed new edge", len(fts_hits) == 1)

            facts = m.recall_facts("Redis Sentinel failover", limit=5)
            check("recall_facts finds active edge via edges_fts", len(facts) >= 1 and facts[0]["subject"] == "Helios Gateway")
        finally:
            m.close()

    check("_count_tokens_fast empty is 0", core._count_tokens_fast("") == 0)
    check("_count_tokens_fast short phrase reasonable", 3 <= core._count_tokens_fast("hello world test") <= 12)
    check("_count_tokens_fast long text scales", core._count_tokens_fast("alpha beta gamma " * 40) >= 80)


def test_recall_fixes_and_auto_recall() -> None:
    print("== 2. edge recall_count flush, since_days semantic filter, auto_recall ==")
    with tempfile.TemporaryDirectory() as td:
        dbp = os.path.join(td, "rc.db")
        m = core.VivaMem(dbp)
        try:
            ep = m.remember(
                "TurboPump vibration threshold must remain below 1.2 mm/s during commissioning.",
                agent="codex", kind="decision", importance=0.9,
            )
            m.assert_fact(
                "TurboPump", "max_vibration", "1.2 mm/s",
                agent="codex", source_episode_id=ep, confidence=0.9,
            )
            before_rc = m.con.execute(
                "SELECT recall_count FROM edges WHERE source_episode_id=?", (ep,)
            ).fetchone()[0]
            check("initial edge recall_count is 0", before_rc == 0)

            res = m.recall("TurboPump vibration threshold commissioning", k=3, log=True, caller="test_v4")
            check("recall returns matching episode", any(r.id == ep for r in res))
            after_rc = m.con.execute(
                "SELECT recall_count FROM edges WHERE source_episode_id=?", (ep,)
            ).fetchone()[0]
            check("piggyback flush increments edge recall_count", after_rc >= 1, f"got {after_rc}")

            # Filtered semantic search with since_days using fake embedder
            old_ep = m.remember("Legacy protocol v1 checklist item archive.", agent="codex", kind="note")
            recent_ep = m.remember(
                "OrbitalTelemetry beacon calibration nominal at 42 Hz.",
                agent="codex", kind="event",
            )
            os.environ["VIVAMEM_EMBED_ENCODE"] = "1"
            import embed as _embed
            if _embed.storage_backend() == "sqlite-vec":
                _embed.index_missing(m, limit=100)
                m.invalidate_semantic_cache()
                sem_res = m.recall("OrbitalTelemetry beacon", k=5, since_days=2, log=False)
                check("since_days semantic search returns recent match", any(r.id == recent_ep for r in sem_res))
                elig_rows = _embed.search(m, "OrbitalTelemetry beacon", 5, eligible_ids={recent_ep})
                check("embed.search eligible_ids filters out old_ep cleanly", any(r["id"] == recent_ep for r in elig_rows) and all(r["id"] == recent_ep for r in elig_rows))
            else:
                print("  SKIP  embed.search eligible_ids (sqlite-vec absent)")
                lex_res = m.recall("OrbitalTelemetry beacon", k=5, since_days=2, log=False)
                check("since_days lexical search returns recent match", any(r.id == recent_ep for r in lex_res))

            # Auto-recall: trivial prompt skips in 0 chars
            triv = m.auto_recall("ok grazie va bene", agent="codex")
            check("auto_recall trivial returns injected=False", triv["injected"] is False and triv["text"] == "")

            # Auto-recall: scope isolation across agents for lessons
            m.add_lesson("Sempre eseguire dry-run locale prima di deploy staging TurboPump.", agent="claude-code", scope="claude-code")
            m.add_lesson("Verificare sempre soglia vibrazione TurboPump prima del test.", agent="codex", scope="global")
            hit = m.auto_recall("Controllo vibrazione TurboPump durante commissioning", agent="codex")
            check("auto_recall injects high-confidence context", hit["injected"] is True and "<vivamem-recall>" in hit["text"])
            check("auto_recall excludes private claude-code scope for codex", "dry-run locale" not in hit["text"])
            dedup = m.auto_recall(
                "Controllo vibrazione TurboPump durante commissioning",
                agent="codex",
                exclude_keys=set(hit["keys"]),
            )
            check("auto_recall respects exclude_keys cooldown", not any(k in set(hit["keys"]) for k in dedup["keys"]))
        finally:
            m.close()


def test_briefs_distill_lessons_radar() -> None:
    print("== 3. Briefs, Bulk Distill, Self-Evolving Lessons, Proactive Radar ==")
    with tempfile.TemporaryDirectory() as td:
        m = core.VivaMem(os.path.join(td, "engines.db"))
        try:
            now = time.time()
            ep1 = m.remember(
                "Conferma preventivo ValveKit lotto 14 valido per 48 ore; attesa risposta fornitore entro il 2026-12-20.",
                agent="codex", kind="event", importance=0.85,
            )
            ep2 = m.remember(
                "ValveKit deadline update: ship manifest due by 2026-12-18.",
                agent="claude-code", kind="decision", importance=0.9,
            )
            m.assert_fact("ValveKit", "status", "quoted", agent="codex", source_episode_id=ep1, confidence=0.85)
            m.assert_fact("ValveKit", "PART_OF", "Reactor Core", agent="codex", source_episode_id=ep1, object_is_entity=True)

            # Briefs
            ref = briefs.refresh_briefs(m, limit=20)
            check("refresh_briefs builds entity dossiers", ref["updated"] >= 2)
            b1 = briefs.get_entity_brief(m, "ValveKit")
            check("get_entity_brief hits cache with ep citation", b1 is not None and b1["cached"] is True and f"[ep:{ep1}]" in b1["brief_md"])

            m.assert_fact("ValveKit", "batch_code", "VK-99", agent="codex", source_episode_id=ep2, confidence=0.9)
            b2 = briefs.get_entity_brief(m, "ValveKit")
            check("brief invalidates cache on edge change", b2 is not None and b2["cached"] is False and "VK-99" in b2["brief_md"])

            # Bulk distillation noise vs signal scorer
            scores, _ = distill.score_bulk_texts([
                "ok thanks!",
                "Deciso di migrare il gateway HTTP su Unix socket con failover a 3 retry; costo stimato EUR 450 entro il 2026-12-30.",
            ])
            check("distill scorer separates noise from technical decision", scores[0] < 0.35 and scores[1] >= 0.45, f"scores={scores}")

            noise_ep = m.remember("ping ok done", agent="codex", tier="bulk")
            sig_ep = m.remember("Confermato bug fix critica API timeout a 15s su gateway", agent="codex", tier="bulk")
            bulk_res = distill.distill_bulk(m, days=7, max_scan=50, score_only=True)
            check("distill_bulk score_only scans bulk without deleting raw rows", bulk_res["scanned"] >= 2)
            raw_left = m.con.execute("SELECT COUNT(*) FROM episodes WHERE id IN (?,?)", (noise_ep, sig_ep)).fetchone()[0]
            check("bulk episodes preserved untouched", raw_left == 2)

            # Lessons evolution
            l1 = m.add_lesson("Quando riavvii il servizio locale usa codesign atomico prima di mv.", agent="codex", scope="deploy-exact")
            l2 = m.add_lesson("Quando riavvii il servizio locale usa codesign atomico prima di mv", agent="claude-code", scope="deploy-exact")
            l3 = m.add_lesson("Quando distribuisci un servizio macOS esegui sempre codesign atomico prima del riavvio finale.", agent="codex", scope="deploy-near")
            l4 = m.add_lesson("Quando distribuisci un servizio macOS esegui sempre codesign atomico prima del restart finale.", agent="codex", scope="deploy-near")
            cand_id = m.add_lesson(
                "Verifica sempre che il backlog WAL sia vuoto prima della snapshot notturna.",
                agent="sleep-cycle", scope="global", candidate=True,
            )
            # Mark stale rule via SQL insert on lessons
            with m.write():
                m.con.execute(
                    "INSERT INTO lessons (ts, agent, scope, scope_norm, lesson, active, candidate, used_count, shown_count) "
                    "VALUES (?, 'codex', 'global', 'global', 'Vecchia regola mostrata spesso ma mai usata.', 1, 0, 0, 25)",
                    (now - 100 * 86400,),
                )
                m.con.execute("INSERT INTO lessons_fts(lessons_fts) VALUES('rebuild')")

            evo = lessons_evo.evolve_lessons(m, threshold=0.65)
            check("exact duplicate lesson auto-retired cleanly", evo["auto_retired"] >= 1)
            l2_row = m.con.execute("SELECT active, retired_at FROM lessons WHERE id=?", (l2,)).fetchone()
            check("retired duplicate keeps reversible retired_at timestamp", l2_row["active"] == 0 and l2_row["retired_at"] is not None)

            pend_merges = m.con.execute("SELECT id FROM lesson_merges WHERE status='pending'").fetchall()
            check("near-duplicate cluster queued in lesson_merges", len(pend_merges) >= 1)
            if pend_merges:
                res_m = lessons_evo.resolve_lesson_merge(m, pend_merges[0]["id"], "accept", agent="studio", reason="cleaner wording")
                check("resolve_lesson_merge accept writes decision and retires merged", res_m["status"] == "accepted" and res_m["decision_episode_id"] > 0)

            cands = lessons_evo.score_candidates(m, limit=10)
            check("score_candidates ranks candidate lesson", any(c["id"] == cand_id and c["score"] >= 0.5 for c in cands))
            stales = lessons_evo.stale_lessons(m, limit=10)
            check("stale_lessons detects high-shown zero-use rule", len(stales) >= 1)

            # Radar
            scan1 = radar.scan_open_loops(m, days=30)
            check("radar extracts deadlines and follow-ups", scan1["open_total"] >= 2)
            rad = radar.list_radar(m, limit=20)
            check("radar returns categorized items", len(rad["items"]) >= 2)
            first_loop_id = rad["items"][0]["id"]
            closed = radar.close_loop(m, first_loop_id, status="done", reason="verified done", agent="studio")
            check("radar close_loop updates status to done", closed["status"] == "done")
            scan2 = radar.scan_open_loops(m, days=30)
            reopened = m.con.execute("SELECT status FROM open_loops WHERE id=?", (first_loop_id,)).fetchone()[0]
            check("radar rescan does not reopen closed loop", reopened == "done" and scan2["open_total"] == scan1["open_total"] - 1)
            digest = radar.render_radar_digest(m, max_items=5)
            check("render_radar_digest outputs markdown section when loops open", "## Radar" in digest)
        finally:
            m.close()


def test_hooks_cli() -> None:
    print("== 4. UserPromptSubmit & Hermes pre_llm_call CLI hooks ==")
    with tempfile.TemporaryDirectory() as td:
        dbp = os.path.join(td, "hooks.db")
        m = core.VivaMem(dbp)
        try:
            ep = m.remember("AtlasRouter listens on port 9443 with mTLS enabled.", agent="codex", kind="decision")
            m.assert_fact("AtlasRouter", "port", "9443 mTLS", agent="codex", source_episode_id=ep, confidence=0.95)
        finally:
            m.close()

        import hashlib
        import uuid
        run_tag = uuid.uuid4().hex[:10]
        sid_triv = f"v4-triv-{run_tag}"
        sid_cc = f"v4-cc-{run_tag}"
        sid_codex = f"v4-codex-{run_tag}"
        sid_hermes = f"v4-hermes-{run_tag}"
        env = {**os.environ, "VIVAMEM_DB": dbp, "VIVAMEM_NAMESPACE": "codex", "VIVAMEM_SEMANTIC": "0"}
        try:
            p_triv = subprocess.run(
                [PY, str(ROOT / "hooks" / "auto_recall.py")],
                input=json.dumps({"prompt": "ok fatto grazie", "session_id": sid_triv}),
                text=True, capture_output=True, env=env, timeout=15,
            )
            check("auto_recall hook exits 0 silently on trivial prompt", p_triv.returncode == 0 and p_triv.stdout.strip() == "")

            p_sub = subprocess.run(
                [PY, str(ROOT / "hooks" / "auto_recall.py")],
                input=json.dumps({"prompt": "Which port does AtlasRouter listen on?", "session_id": sid_cc}),
                text=True, capture_output=True, env=env, timeout=15,
            )
            check("auto_recall hook injects context on match", p_sub.returncode == 0 and "AtlasRouter" in p_sub.stdout and "9443" in p_sub.stdout, p_sub.stdout)

            codex_env = {**env, "CODEX_HOME": td}
            p_codex = subprocess.run(
                [PY, str(ROOT / "hooks" / "auto_recall.py")],
                input=json.dumps({"prompt": "Which port does AtlasRouter listen on?", "session_id": sid_codex}),
                text=True, capture_output=True, env=codex_env, timeout=15,
            )
            check("auto_recall hook outputs Codex JSON when CODEX_HOME set", p_codex.returncode == 0 and "UserPromptSubmit" in p_codex.stdout and "AtlasRouter" in p_codex.stdout, p_codex.stdout)

            p_hermes = subprocess.run(
                [PY, str(ROOT / "hooks" / "hermes_pre_llm_call.py")],
                input=json.dumps({"prompt": "Which port does AtlasRouter use?", "session_id": sid_hermes}),
                text=True, capture_output=True, env=env, timeout=15,
            )
            check("hermes_pre_llm_call returns context JSON", p_hermes.returncode == 0 and "context" in p_hermes.stdout, p_hermes.stdout)
        finally:
            for s in (sid_triv, sid_cc, sid_codex):
                d = hashlib.sha1(s.encode("utf-8")).hexdigest()[:16]
                Path(f"/tmp/vivamem_ar_{d}.json").unlink(missing_ok=True)
            dh = hashlib.sha1(sid_hermes.encode("utf-8")).hexdigest()[:16]
            Path(f"/tmp/vivamem_ar_hermes_{dh}.json").unlink(missing_ok=True)


def test_studio_api_and_gateway() -> None:
    print("== 5. VivaMem Studio API, Auth, CSRF, and ASGI Gateway ==")
    with tempfile.TemporaryDirectory() as td:
        m = core.VivaMem(os.path.join(td, "studio.db"))
        try:
            ep = m.remember(
                "ZenithCache latency target is 5ms; awaiting confirmation from QA team.",
                agent="codex", kind="decision", importance=0.9, session_id="s-st-1",
            )
            m.assert_fact("ZenithCache", "target_latency", "5ms", agent="codex", source_episode_id=ep)
            m.assert_fact("ZenithCache", "DEPENDS_ON", "NVMe Pool", agent="codex", source_episode_id=ep, object_is_entity=True)
            cand_id = m.add_lesson("Always warm ZenithCache before peak traffic.", agent="codex", scope="global", candidate=True)
            e1 = m.graph.resolve_entity("ZenithCache", type="system")["id"]
            e2 = m.graph.resolve_entity("Zenith Cache", type="system")["id"]
            with m.write():
                m.con.execute(
                    "INSERT INTO fact_proposals (source, relation, value, target, confidence, status, created_at, source_episode_id) "
                    "VALUES ('ZenithCache', 'target_latency', '3ms', NULL, 0.7, 'pending', ?, ?)",
                    (time.time(), ep),
                )
                m.con.execute(
                    "INSERT INTO merge_queue (a, b, score, status) VALUES (?, ?, 0.9, 'pending')",
                    (e1, e2),
                )
            radar.scan_open_loops(m)
            briefs.refresh_briefs(m)

            token = "test-studio-secret-token"
            app = studio.build_studio_app(lambda: m, token)
            client = TestClient(app, base_url="http://127.0.0.1:8765")

            check("GET /ui serves HTML shell", client.get("/ui").status_code == 200 and "VivaMem Studio" in client.get("/ui").text)
            check("GET /ui/favicon.svg serves SVG", client.get("/ui/favicon.svg").status_code == 200 and "<svg" in client.get("/ui/favicon.svg").text)
            check("unauthenticated /api/overview -> 401", client.get("/api/overview").status_code == 401)
            check("non-local Host -> 403", client.get("/ui", headers={"Host": "evil.example:8765"}).status_code == 403)
            check("wrong token login -> 401", client.post("/api/auth/login", json={"token": "nope"}).status_code == 401)

            bearer_hdr = {"Authorization": f"Bearer {token}"}
            ov = client.get("/api/overview", headers=bearer_hdr)
            check("Bearer /api/overview -> 200 with schema 9", ov.status_code == 200 and ov.json()["stats"]["schema_version"] == 9)

            login = client.post("/api/auth/login", json={"token": token})
            set_cookie = login.headers.get("set-cookie", "").lower()
            check("login sets HttpOnly SameSite=strict cookie", login.status_code == 200 and "httponly" in set_cookie and "samesite=strict" in set_cookie)

            # Cookie POST without CSRF header -> 403; with header -> 200
            client_no_csrf = TestClient(app, base_url="http://127.0.0.1:8765")
            client_no_csrf.cookies.update(login.cookies)
            check("cookie POST without X-Requested-With -> 403", client_no_csrf.post("/api/radar/scan").status_code == 403)

            csrf_hdr = {"X-Requested-With": "VivaMemStudio"}
            scan_ok = client_no_csrf.post("/api/radar/scan", headers=csrf_hdr)
            check("cookie POST with X-Requested-With -> 200", scan_ok.status_code == 200)

            rec = client.get("/api/recall?q=ZenithCache", headers=bearer_hdr)
            check("/api/recall returns X-Ray results", rec.status_code == 200 and len(rec.json()["results"]) >= 1)

            sim = client.post("/api/auto-recall/preview", json={"prompt": "ZenithCache latency"}, headers=bearer_hdr)
            check("/api/auto-recall/preview injects", sim.status_code == 200 and sim.json()["injected"] is True)

            ep_r = client.get(f"/api/episodes/{ep}", headers=bearer_hdr)
            check("/api/episodes/{eid} returns episode and edges", ep_r.status_code == 200 and ep_r.json()["episode"]["id"] == ep)

            tl_r = client.get("/api/timeline", headers=bearer_hdr)
            check("/api/timeline returns bi-temporal summary", tl_r.status_code == 200 and tl_r.json()["summary"]["current_count"] >= 2)

            gr_r = client.get("/api/graph?q=ZenithCache", headers=bearer_hdr)
            check("/api/graph returns nodes and brief", gr_r.status_code == 200 and len(gr_r.json()["nodes"]) >= 1)

            br_r = client.get("/api/briefs/ZenithCache", headers=bearer_hdr)
            check("/api/briefs/{entity} returns dossier", br_r.status_code == 200 and "brief" in br_r.json())

            cur_r = client.get("/api/curation", headers=bearer_hdr)
            cur_d = cur_r.json()
            check("/api/curation returns queues", cur_r.status_code == 200 and len(cur_d["candidates"]) >= 1 and len(cur_d["fact_proposals"]) == 1)

            pr_r = client.post(f"/api/curation/lesson-candidate/{cand_id}", json={"decision": "promote"}, headers=bearer_hdr)
            check("promote candidate via API succeeds", pr_r.status_code == 200 and pr_r.json()["status"] == "promoted")

            fp_id = cur_d["fact_proposals"][0]["id"]
            fp_r = client.post(f"/api/curation/fact-proposal/{fp_id}", json={"decision": "reject"}, headers=bearer_hdr)
            check("resolve fact_proposal via API succeeds", fp_r.status_code == 200 and fp_r.json()["status"] == "rejected")

            em_id = cur_d["entity_merges"][0]["id"]
            em_r = client.post(f"/api/curation/entity-merge/{em_id}", json={"decision": "distinct"}, headers=bearer_hdr)
            check("judge entity_merge via API succeeds", em_r.status_code == 200 and em_r.json()["status"] == "distinct")

            rad_r = client.get("/api/radar", headers=bearer_hdr)
            check("/api/radar returns open items", rad_r.status_code == 200 and len(rad_r.json()["items"]) >= 1)
            lid = rad_r.json()["items"][0]["id"]
            cl_r = client.post(f"/api/radar/{lid}/close", json={"status": "done"}, headers=bearer_hdr)
            check("/api/radar/{id}/close marks done", cl_r.status_code == 200 and cl_r.json()["status"] == "done")

            # Verify writes_unknown_agent remains 0 after studio actions
            unk = m.con.execute("SELECT value FROM meta WHERE key='writes_unknown_agent'").fetchone()
            check("studio actions do not trigger unknown-agent counter", unk is None or int(unk[0]) == 0)

            # ASGI gateway test: /mcp keeps LocalBearerAuth 401 without Bearer, /ui serves HTML, lifespan forwards
            lifespan_seen = []

            async def fake_mcp_app(scope, receive, send):
                if scope["type"] == "lifespan":
                    lifespan_seen.append("lifespan")
                    msg = await receive()
                    if msg["type"] == "lifespan.startup":
                        await send({"type": "lifespan.startup.complete"})
                        msg2 = await receive()
                        if msg2["type"] == "lifespan.shutdown":
                            await send({"type": "lifespan.shutdown.complete"})
                    return
                await send({"type": "http.response.start", "status": 200, "headers": [(b"content-type", b"text/plain")]})
                await send({"type": "http.response.body", "body": b"mcp-ok", "more_body": False})

            gw = studio.build_studio_gateway(
                local_http_service.LocalBearerAuth(fake_mcp_app, token),
                mem_getter=lambda: m,
                token=token,
            )
            with TestClient(gw, base_url="http://127.0.0.1:8765") as gw_client:
                check("gateway /mcp without Bearer -> 401", gw_client.get("/mcp").status_code == 401)
                check("gateway /mcp with Bearer -> 200", gw_client.get("/mcp", headers=bearer_hdr).status_code == 200)
                check("gateway /ui serves Studio without Bearer", gw_client.get("/ui").status_code == 200)
            check("gateway forwarded lifespan to MCP app", "lifespan" in lifespan_seen)
        finally:
            m.close()


def main() -> int:
    test_schema_and_tokens()
    test_recall_fixes_and_auto_recall()
    test_briefs_distill_lessons_radar()
    test_hooks_cli()
    test_studio_api_and_gateway()
    print(f"RESULT: {PASS} passed, {FAIL} failed")
    return 1 if FAIL else 0


if __name__ == "__main__":
    raise SystemExit(main())
