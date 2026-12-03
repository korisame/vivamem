"""
test_adversarial_review_20260906.py - independent adversarial regression suite.

Author: Claude Sonnet 5, independent reviewer (not the implementer). This
file is NOT part of the audit-20260906 implementation deliverable; it is the
reviewer's own evidence, produced by reading docs/audit-20260906/*.md and
PARENT-REVIEW-GATES.md and then attacking the resulting code in core.py,
graph.py, compiler.py, sleep.py, embed.py, runner.py, hooks/session_dump.py.

When first written (round 1) some tests below were EXPECTED TO FAIL: they
reproduced confirmed defects (review-round1.md 1.1-1.4). Round 3 (Fable,
fix-round3.md) fixed the production code and adopted this suite into
run_tests.sh. Consequences for this file, recorded here so nothing is
hidden:

- check() no longer has an "expected failure" path: a failing assertion is
  a FAIL and the process exits non-zero, whether or not it is tagged
  known_bug. The tag survives only as a label in the output.
- Every assertion from round 1 is preserved verbatim EXCEPT the two in
  test_transcript_crash_gap_undetectable (A10), which asserted the presence
  of the defect ("gap is real", "health exposes NO check"). With the
  durability protocol in place those would assert a bug that no longer
  exists, so they are rewritten to assert the contract that replaced it
  (retry restores the delta byte-for-byte; health reports divergence). The
  crash injection points are now function-level (session_dump._append_bytes,
  session_dump._commit_segment) because the archive is written with os.open,
  not builtins.open(mode="a").
- The secret fixture in A9 is assembled from components at runtime instead
  of a plausible-looking literal, without weakening the redaction check.

Run:  .venv/bin/python test_adversarial_review_20260906.py
Uses throwaway DBs in tempfile dirs only; never touches ~/.vivamem.
"""

from __future__ import annotations

import json
import os
import sqlite3
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "hooks"))
os.environ.setdefault("HF_HUB_OFFLINE", "1")
os.environ.setdefault("TRANSFORMERS_OFFLINE", "1")

import core as _core                                   # noqa: E402
import graph as _graph                                  # noqa: E402
import embed as _embed                                  # noqa: E402
import runner as _runner                                # noqa: E402
from core import VivaMem                                # noqa: E402
from sleep import SleepCycle                             # noqa: E402
from compiler import ContextCompiler, count_tokens, BudgetError  # noqa: E402

PASS = FAIL = 0
KNOWN_BUGS = 0   # failing assertions that carry the round-1 known_bug label


def check(name: str, cond: bool, detail: str = "", known_bug: bool = False):
    """Round 3: a false condition is ALWAYS a FAIL and always makes the
    process exit non-zero. known_bug is kept only so the round-1 call sites
    compile unchanged; it labels the line and bumps KNOWN_BUGS for the
    report, it never excuses the failure."""
    global PASS, FAIL, KNOWN_BUGS
    if cond:
        PASS += 1
        print(f"  PASS  {name}")
    else:
        FAIL += 1
        if known_bug:
            KNOWN_BUGS += 1
            print(f"  FAIL  (round-1 known-bug, still open)  {name}  {detail}")
        else:
            print(f"  FAIL  {name}  {detail}")


def synthetic_secret(kind: str = "api") -> str:
    """A token that matches the redaction patterns but is assembled from
    parts, so no plausible credential literal sits in the source."""
    if kind == "api":
        return "sk-" + "ant-" + "SYNTH" + "0" * 24
    raise ValueError(kind)


def fresh(tmp: str, name: str = "m") -> VivaMem:
    return VivaMem(os.path.join(tmp, f"{name}.db"), os.path.join(tmp, f"{name}-STATE.md"))


# ======================================================================
# 1. Nested transaction rollback + Graph direct-commit audit (SLP-00, D12)
# ======================================================================

def test_nested_txn_rollback(tmp):
    print("\n[A1] nested write() rollback: remember() + assert_edge() atomic together")
    mem = fresh(tmp)
    before_ep = mem.con.execute("SELECT COUNT(*) FROM episodes").fetchone()[0]
    before_edge = mem.con.execute("SELECT COUNT(*) FROM edges").fetchone()[0]
    before_ent = mem.con.execute("SELECT COUNT(*) FROM entities").fetchone()[0]
    try:
        with mem.write():
            eid = mem.remember("nested txn adversarial test", agent="claude-code",
                               kind="decision")
            mem.graph.assert_edge("NestedAdvEntity", "PRICED_AT", value="123 EUR",
                                  agent="claude-code", source_episode_id=eid)
            raise RuntimeError("simulated mid-composite failure")
    except RuntimeError:
        pass
    after_ep = mem.con.execute("SELECT COUNT(*) FROM episodes").fetchone()[0]
    after_edge = mem.con.execute("SELECT COUNT(*) FROM edges").fetchone()[0]
    after_ent = mem.con.execute("SELECT COUNT(*) FROM entities").fetchone()[0]
    check("remember() rolled back", after_ep == before_ep, f"{before_ep} -> {after_ep}")
    check("assert_edge() rolled back", after_edge == before_edge, f"{before_edge} -> {after_edge}")
    check("entity creation rolled back", after_ent == before_ent, f"{before_ent} -> {after_ent}")


def test_sleep_claim_concurrency(tmp):
    print("\n[A2] two SleepCycle instances racing phase2() on the same DB (SLP-02)")
    db = os.path.join(tmp, "race.db")
    m0 = VivaMem(db_path=db, state_path=os.path.join(tmp, "race-s.json"))
    for i in range(10):
        m0.remember(f"decision {i}", agent="claude-code", kind="decision", importance=0.5)
    m0.con.close()

    empty = json.dumps({"proposed_edges": [], "proposed_lessons": [],
                        "contradictions": [], "merge_judgments": []})

    class SlowRunner:
        name = "mock"
        def probe(self): return True
        def run(self, prompt, tier="cheap", timeout=180):
            return empty

    results = []
    barrier = threading.Barrier(2)

    def worker():
        mem = VivaMem(db_path=db, state_path=os.path.join(tmp, "race-s.json"))
        sc = SleepCycle(mem)
        barrier.wait()
        results.append(sc.phase2(runner=SlowRunner()))
        mem.con.close()

    threads = [threading.Thread(target=worker) for _ in range(2)]
    for t in threads: t.start()
    for t in threads: t.join()

    mem = VivaMem(db_path=db, state_path=os.path.join(tmp, "race-s.json"))
    done = [r[0] for r in mem.con.execute(
        "SELECT episode_id FROM episode_consolidation WHERE status='done'")]
    ok_count = sum(1 for r in results if r.get("status") == "ok")
    check("no duplicate done rows", len(done) == len(set(done)), str(done))
    check("exactly one thread applied the batch (no double-apply)", ok_count == 1,
          str([r.get("status") for r in results]))


# ======================================================================
# 2. Recall filters across every branch and neighbour (RCL-01..08)
# ======================================================================

def test_recall_filter_monkeypatched_semantic(tmp):
    print("\n[A3] monkeypatched embed.search injecting out-of-contract rows (RCL-01)")
    mem = fresh(tmp)
    e1 = mem.remember("codex decision about pricing strategy", agent="codex",
                      kind="decision", importance=0.6)
    other = mem.remember("other agent unrelated note about pricing strategy",
                         agent="other-agent", kind="note", importance=0.9)

    mem._semantic = True
    mem._semantic_checked_at = time.time()

    def fake_search(mem_, query, limit=100):
        # returns a row that violates BOTH agent and kind filters
        row = mem_.con.execute(
            "SELECT id, ts, agent, kind, content, tags, importance, header, "
            "session_id, tier, source_kind, trust FROM episodes WHERE id=?",
            (other,)).fetchone()
        return [row]

    orig = _embed.search
    _embed.search = fake_search
    try:
        res = mem.recall("pricing strategy", agent="codex", kind="decision",
                         k=5, log=False)
    finally:
        _embed.search = orig
    ids = [r.id for r in res]
    check("out-of-contract semantic row excluded from output", other not in ids, str(ids))


def test_contiguity_kind_filter(tmp):
    print("\n[A4] contiguity neighbours honour kind unless context_any_kind=True (RCL-03)")
    mem = fresh(tmp)
    sid = "sessX"
    a = mem.remember("decision about widget pricing", agent="claude-code",
                     kind="decision", importance=0.9, session_id=sid)
    b = mem.remember("a plain message right after the decision", agent="claude-code",
                     kind="message", importance=0.1, session_id=sid)
    res_default = mem.recall("widget pricing", kind="decision", k=5, log=False)
    neigh_ids = [r.id for r in res_default if r.context_of]
    check("kind-mismatched neighbour excluded by default", b not in neigh_ids, str(neigh_ids))

    res_any = mem.recall("widget pricing", kind="decision", k=5, log=False,
                         context_any_kind=True)
    neigh_ids_any = [r.id for r in res_any if r.context_of]
    check("context_any_kind=True includes the message neighbour", b in neigh_ids_any,
          str(neigh_ids_any))


# ======================================================================
# 3. Trust inheritance: verification integrity, orphan ids, quarantine
# ======================================================================

def test_trust_sourcekind_typo_bypass(tmp):
    print("\n[A5] CONFIRMED BUG: unrecognized source_kind bypasses the trust gate (TRU-01)")
    mem = fresh(tmp)
    r = mem.assert_fact("TyposquatWidget", "PRICE", "999999 EUR", confidence=0.95,
                        agent="claude-code", source_episode_id=None,
                        source_kind="webpage")   # not a key of TRUST_BY_SOURCE
    print("   result:", r)
    # core.py:925 `trust = TRUST_BY_SOURCE.get(source_kind) if source_kind else None`
    # has no default, so an unrecognized string yields declared trust=None ->
    # eff_trust=0 (fully trusted), instead of the safe default=2 (untrusted)
    # used everywhere else in the codebase (core.py:346 remember, :1088/:1097
    # add_lesson). A misspelled or unrecognized source_kind should NEVER end
    # up MORE trusted than 'unknown' (trust=2); it should be rejected exactly
    # like source_kind='web' would be.
    check("unrecognized source_kind is treated as untrusted, not silently trust=0",
          r.get("status") == "rejected_untrusted",
          f"got status={r.get('status')!r} trust={r.get('trust')!r} "
          f"(expected rejected_untrusted, same as source_kind='web')",
          known_bug=True)


def test_trust_relabel_cannot_lower_inherited(tmp):
    print("\n[A6] relabeling source_kind cannot lower trust inherited from cited episode (TRU-01)")
    mem = fresh(tmp)
    ep = mem.remember("a claim found on a web page", agent="claude-code", kind="note",
                      source_kind="web")
    r = mem.assert_fact("RelabelWidget", "PRICE", "1 EUR", agent="claude-code",
                        source_episode_id=ep, source_kind="chat")
    check("relabeling to source_kind=chat cannot bypass a web-sourced episode's trust",
          r.get("status") == "rejected_untrusted", str(r))
    r2 = mem.assert_fact("RelabelWidget2", "PRICE", "1 EUR", agent="claude-code",
                         source_episode_id=ep, source_kind=None)
    check("omitting source_kind cannot bypass a web-sourced episode's trust either",
          r2.get("status") == "rejected_untrusted", str(r2))


def test_trust_orphan_source_id(tmp):
    print("\n[A7] source_episode_id pointing nowhere is rejected (TRU-02)")
    mem = fresh(tmp)
    r = mem.graph.assert_edge("OrphanWidget", "NOTE", value="x", agent="claude-code",
                              source_episode_id=999999999)
    check("dangling source_episode_id rejected", r.get("status") == "rejected_bad_provenance",
          str(r))


def test_lesson_quarantine_provenance(tmp):
    print("\n[A8] sleep._apply skips lessons with no in-batch provenance (TRU-08)")
    mem = fresh(tmp)
    sc = SleepCycle(mem)
    quote = mem.remember("client wants a quote for a necklace", agent="claude-code",
                         kind="decision", importance=0.9)
    outside = mem.remember("unrelated event, NOT in the batch", agent="claude-code",
                           kind="event", importance=0.1)
    response = json.dumps({
        "proposed_edges": [],
        "proposed_lessons": [
            {"lesson": "lesson with no provenance field at all", "scope": "global"},
            {"lesson": "lesson citing an episode outside the batch",
             "scope": "global", "source_episode_id": outside},
            {"lesson": "lesson with valid in-batch provenance",
             "scope": "global", "source_episode_id": quote},
        ],
        "contradictions": [], "merge_judgments": []})

    class Runner:
        name = "mock"
        def probe(self): return True
        def run(self, prompt, tier="cheap", timeout=180): return response

    r = sc.phase2(runner=Runner())
    check("lesson with no provenance skipped", r.get("lessons") == 1, str(r))
    lessons = [dict(x) for x in mem.con.execute("SELECT lesson, candidate FROM lessons")]
    texts = [l["lesson"] for l in lessons]
    check("only the in-batch-provenance lesson was stored",
          "lesson with valid in-batch provenance" in texts
          and "lesson with no provenance field at all" not in texts
          and "lesson citing an episode outside the batch" not in texts,
          str(texts))
    check("stored extracted lesson is a candidate (TRU-09)",
          all(l["candidate"] == 1 for l in lessons if l["lesson"] in texts), str(lessons))


# ======================================================================
# 4. Lossless raw capture: idempotency, permissions, injection, crash gap
# ======================================================================

def test_transcript_idempotent_and_permissions(tmp):
    print("\n[A9] transcript capture: idempotent, 0600/0700, unredacted archive, redacted chunk")
    import session_dump
    mem = fresh(tmp)
    tpath = os.path.join(tmp, "transcript.jsonl")
    tdir = Path(tempfile.mkdtemp())
    secret = synthetic_secret("api")
    with open(tpath, "w") as f:
        f.write(json.dumps({"type": "user", "message": {"role": "user", "content": [
            {"type": "text", "text": f"{secret} and unicode 漢字 \U0001F600"}]}}) + "\n")

    out1 = session_dump.ingest(mem, tpath, "sessADV", "claude-code", "PreCompact",
                               transcripts_dir=tdir)
    out2 = session_dump.ingest(mem, tpath, "sessADV", "claude-code", "PreCompact",
                               transcripts_dir=tdir)
    check("second run with no new lines is a no-op", out2["status"] == "no_new_lines", str(out2))

    with open(tpath, "a") as f:
        f.write(json.dumps({"type": "user", "message": {"role": "user",
                "content": [{"type": "text", "text": "second delta"}]}}) + "\n")
    out3 = session_dump.ingest(mem, tpath, "sessADV", "claude-code", "SessionEnd",
                               transcripts_dir=tdir)
    check("third run ingests only the delta", out3["status"] == "ok" and out3["chunks"] >= 1,
          str(out3))

    import stat as _stat
    mode = _stat.S_IMODE(os.stat(out1["archive"]).st_mode)
    dmode = _stat.S_IMODE(os.stat(tdir).st_mode)
    check("archive file mode is 0600", mode == 0o600, oct(mode))
    check("transcripts dir mode is 0700", dmode == 0o700, oct(dmode))

    content = open(out1["archive"]).read()
    check("archive contains the secret UNREDACTED (lossless original)", secret in content)
    check("archive has no overlapping duplication", content.count(secret) == 1)

    chunk = mem.con.execute(
        "SELECT content FROM episodes WHERE session_id='sessADV' "
        "AND tags LIKE '%transcript-chunk%' LIMIT 1").fetchone()
    check("DB chunk is REDACTED (derivative, not the original)",
          secret not in chunk["content"], chunk["content"])


def test_transcript_crash_gap_undetectable(tmp):
    # Round 1 this test asserted the defect (DB committed before the archive
    # append; a crash lost the delta for good and health could not see it).
    # Round 3 replaced the ordering with a durable protocol (file append +
    # fsync, THEN one DB transaction; framed segments; reconcile-on-start),
    # so the same crash points must now leave NOTHING lost and health must
    # report any archive/ledger divergence. Same scenario, inverted verdict.
    print("\n[A10] crash between archive-append and DB-commit (either order) loses nothing; "
          "health reports archive/ledger divergence (RAW-06/A5, fixed round 3)")
    import session_dump
    mem = fresh(tmp)
    tpath = os.path.join(tmp, "transcript2.jsonl")
    tdir = Path(tempfile.mkdtemp())
    line = json.dumps({"type": "user", "message": {"role": "user",
                       "content": [{"type": "text", "text": "content that must not be lost"}]}}) + "\n"
    with open(tpath, "w") as f:
        f.write(line)

    # crash BEFORE the archive append (the round-1 injection point)
    orig_append = session_dump._append_bytes
    def crashing_append(dest, data):
        raise OSError("simulated crash before archive append")
    session_dump._append_bytes = crashing_append
    try:
        try:
            session_dump.ingest(mem, tpath, "sessCRASH", "claude-code", "PreCompact",
                                transcripts_dir=tdir)
        except OSError:
            pass
    finally:
        session_dump._append_bytes = orig_append
    row = mem.con.execute(
        "SELECT * FROM raw_sources WHERE session_id='sessCRASH'").fetchone()
    check("nothing committed before the archive append: no ledger row, offset not advanced",
          row is None, str(dict(row)) if row else "")
    out2 = session_dump.ingest(mem, tpath, "sessCRASH", "claude-code", "SessionEnd",
                               transcripts_dir=tdir)
    archive = Path(out2["archive"])
    check("retry after the crash ingests the delta (not no_new_lines)",
          out2["status"] == "ok" and out2["chunks"] == 1, str(out2))
    check("archive contains the delta exactly once",
          archive.read_bytes().count(b"content that must not be lost") == 1)

    # crash AFTER the archive append and BEFORE the DB commit, on a second delta
    with open(tpath, "a") as f:
        f.write(line.replace("must not be lost", "second delta must not be lost either"))
    orig_commit = session_dump._commit_segment
    def crashing_commit(*a, **k):
        raise RuntimeError("simulated crash after append, before DB commit")
    session_dump._commit_segment = crashing_commit
    try:
        try:
            session_dump.ingest(mem, tpath, "sessCRASH", "claude-code", "PreCompact",
                                transcripts_dir=tdir)
        except RuntimeError:
            pass
    finally:
        session_dump._commit_segment = orig_commit
    row = dict(mem.con.execute(
        "SELECT * FROM raw_sources WHERE session_id='sessCRASH'").fetchone())
    tr_before = mem.health(brief=False)["transcripts"]
    check("health sees the un-ledgered tail before the retry (archive longer than ledger)",
          tr_before["archives"]["counts"]["uncommitted_tail"] == 1
          and archive.stat().st_size > row["archive_bytes"], str(tr_before))
    out3 = session_dump.ingest(mem, tpath, "sessCRASH", "claude-code", "SessionEnd",
                               transcripts_dir=tdir)
    check("retry adopts the already-written segment instead of re-appending it",
          len(out3["recovered"]) == 1 and out3["status"] == "no_new_lines", str(out3))
    data = archive.read_bytes()
    check("archive has both deltas exactly once (INV-4.2: never overlap, never a hole)",
          data.count(b"content that must not be lost") == 1
          and data.count(b"second delta must not be lost either") == 1)
    n_chunks = mem.con.execute(
        "SELECT COUNT(*) FROM episodes WHERE session_id='sessCRASH' "
        "AND tags LIKE '%transcript-chunk%'").fetchone()[0]
    row = dict(mem.con.execute(
        "SELECT * FROM raw_sources WHERE session_id='sessCRASH'").fetchone())
    check("searchable chunks: one per delta, ledger offset at EOF, archive_bytes == file size",
          n_chunks == 2 and row["ingested_offset"] == os.path.getsize(tpath)
          and row["archive_bytes"] == archive.stat().st_size, str(row))

    # the archive goes missing: health MUST reveal it (no raw text in health)
    os.rename(archive, str(archive) + ".moved")
    health = mem.health(brief=False)
    tr = health.get("transcripts", {})
    check("health() compares ledger bytes with the file and reports the missing archive",
          tr.get("archives", {}).get("counts", {}).get("missing") == 1
          and any(p["state"] == "missing" for p in tr["archives"]["problems"])
          and any("archivi" in a for a in health["alerts"]), str(tr))
    check("health() never leaks transcript text while reporting the divergence",
          "must not be lost" not in json.dumps(health))


# ======================================================================
# 5. TTL / known-at boundaries without consolidation
# ======================================================================

def test_ttl_valid_time_boundaries(tmp):
    print("\n[A11] half-open valid-time interval boundaries, no consolidation run")
    mem = fresh(tmp)
    T = 1_700_000_000.0
    ent = mem.graph.resolve_entity("BoundaryAdvEntity", agent="claude-code")
    ep = mem.remember("boundary source", agent="claude-code", kind="decision")
    mem.con.execute(
        "INSERT INTO edges (source_id, relation, slot, aspect, value, fact, confidence, "
        "valid_at, invalid_at, created_at, agent, source_episode_id, trust, provenance_kind) "
        "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (ent["id"], "STATE", "STATE", "", "v1", "x", 0.9, T, T + 100, T,
         "claude-code", ep, 0, "asserted"))
    mem.con.commit()

    def active_at(t):
        sql, params = _graph.active_edge_sql(as_of_valid=t, alias="edges")
        return mem.con.execute(
            f"SELECT id FROM edges WHERE source_id=? AND {sql}",
            [ent["id"]] + params).fetchone() is not None

    check("active at its own valid_at (inclusive)", active_at(T))
    check("not active before valid_at", not active_at(T - 1))
    check("NOT active at its own invalid_at (exclusive upper bound)", not active_at(T + 100))
    check("active one tick before invalid_at", active_at(T + 99))


def test_known_at_across_supersession(tmp):
    print("\n[A12] known-at boundaries across a real supersession, no consolidation run")
    mem = fresh(tmp)
    ep = mem.remember("known-at source", agent="claude-code", kind="decision")
    r1 = mem.graph.assert_edge("KnownAtAdvEntity", "STATE", value="v1", agent="claude-code",
                               source_episode_id=ep)
    t1 = mem.con.execute("SELECT created_at FROM edges WHERE id=?", (r1["id"],)).fetchone()[0]
    time.sleep(0.02)
    r2 = mem.graph.assert_edge("KnownAtAdvEntity", "STATE", value="v2", agent="claude-code",
                               source_episode_id=ep)
    t2 = mem.con.execute("SELECT created_at FROM edges WHERE id=?", (r2["id"],)).fetchone()[0]

    def value_at_known(k):
        sql, params = _graph.active_edge_sql(as_of_known=k, alias="edges")
        row = mem.con.execute(
            "SELECT value FROM edges WHERE source_id=(SELECT id FROM entities "
            f"WHERE name='KnownAtAdvEntity') AND {sql}", params).fetchone()
        return row["value"] if row else None

    check("known-at between t1,t2 shows the OLD value", value_at_known((t1 + t2) / 2) == "v1")
    check("known-at at t2 shows the NEW value", value_at_known(t2) == "v2")
    check("known-at at t1 (inclusive) shows the OLD value", value_at_known(t1) == "v1")


# ======================================================================
# 6. Compiler budget under pathological Unicode, at tiny/tiny-stable sizes
# ======================================================================

def test_compiler_pathological_unicode_budget(tmp):
    print("\n[A13] rendered budget holds under pathological Unicode at every size (CMP-01..03)")
    mem = fresh(tmp)
    comp = ContextCompiler(mem)
    combining = "".join(chr(0x300 + (i % 80)) for i in range(400))
    zalgo = "".join(c + combining[:20] for c in "aXbYcZdWeVfUgT")
    emoji = "".join(chr(0x1F600 + (i % 80)) for i in range(300))
    zwj = ("\U0001F468‍\U0001F469‍\U0001F467‍\U0001F466") * 30
    pathological = zalgo + emoji + zwj + ("normal ascii text " * 50)
    for i in range(20):
        mem.remember(f"pathological block {i}: " + pathological, agent="claude-code",
                    kind="message", importance=0.5)

    for budget in (50, 200, 500, 2000, 15000):
        try:
            ctx = comp.compile("claude-code", task="t " + pathological[:80],
                               query="pathological", budget=budget,
                               turns=[{"role": "user", "content": pathological}])
            independent = count_tokens(ctx.stable + "\n\n" + ctx.volatile)
            check(f"budget={budget}: independent recount <= budget and matches total_tokens",
                  independent <= budget and ctx.total_tokens == independent,
                  f"independent={independent} total_tokens={ctx.total_tokens}")
        except BudgetError:
            check(f"budget={budget}: BudgetError is an acceptable outcome (never over-budget)",
                  True)


def test_compiler_purity_no_queued_access(tmp):
    print("\n[A14] compile() never queues access counters even after many calls (CMP-06)")
    mem = fresh(tmp)
    comp = ContextCompiler(mem)
    mem.remember("seed content for purity check", agent="claude-code", kind="note")
    before = mem.con.execute("SELECT COALESCE(SUM(access_count),0) FROM episodes").fetchone()[0]
    for _ in range(210):
        comp.compile("claude-code", task="t", query="seed content", budget=2000)
    after = mem.con.execute("SELECT COALESCE(SUM(access_count),0) FROM episodes").fetchone()[0]
    check("no access_count writes after 210 compile() calls", before == after,
          f"{before} -> {after}")
    check("no pending access queued", len(mem._pending_access) == 0)


# ======================================================================
# 7. Task lifecycle: atomicity + isolation of two concurrent tasks
# ======================================================================

def test_two_concurrent_tasks_isolated(tmp):
    print("\n[A15] completing task A leaves task B's keys and B-owned singleton intact (TSK-02)")
    mem = fresh(tmp)
    mem.checkpoint_task("claude-code", task_id="A", status="in progress A",
                        next_step="step A", resume_condition="cond A")
    mem.checkpoint_task("claude-code", task_id="B", status="in progress B",
                        next_step="step B", resume_condition="cond B")
    mem.complete_task("claude-code", task_id="A", result="A done")
    state = {r["key"]: r["task_id"] for r in
             mem.con.execute("SELECT key, task_id FROM agent_state WHERE agent='claude-code'")}
    check("B's dedicated keys survive", "task:B:status" in state and "task:B:next_step" in state,
          str(state))
    check("A's dedicated keys are gone", "task:A:status" not in state
          and "task:A:next_step" not in state, str(state))
    check("singleton (last owned by B) survives", "current_task" in state, str(state))


def test_complete_task_atomic_under_failure(tmp):
    print("\n[A16] complete_task is all-or-nothing under a forced mid-transaction failure (INV-7.2)")
    mem = fresh(tmp)
    mem.checkpoint_task("claude-code", task_id="C", status="in progress C")
    n_before = mem.con.execute(
        "SELECT COUNT(*) FROM agent_state WHERE task_id='C'").fetchone()[0]
    n_ep_before = mem.con.execute("SELECT COUNT(*) FROM episodes").fetchone()[0]

    real_con = mem.con
    calls = {"n": 0}

    class FlakyConn:
        def __getattr__(self, name):
            return getattr(real_con, name)
        def execute(self, sql, params=()):
            if ("DELETE FROM agent_state" in sql and "AND task_id=?" in sql
                    and calls["n"] == 0):
                calls["n"] += 1
                raise RuntimeError("simulated failure mid complete_task")
            return real_con.execute(sql, params)

    mem.con = FlakyConn()
    raised = False
    try:
        mem.complete_task("claude-code", task_id="C", result="should not persist")
    except RuntimeError:
        raised = True
    finally:
        mem.con = real_con

    n_after = mem.con.execute(
        "SELECT COUNT(*) FROM agent_state WHERE task_id='C'").fetchone()[0]
    n_ep_after = mem.con.execute("SELECT COUNT(*) FROM episodes").fetchone()[0]
    check("exception propagated", raised)
    check("no partial key deletion survived", n_after == n_before, f"{n_before} -> {n_after}")
    check("no result episode written despite rollback", n_ep_after == n_ep_before,
          f"{n_ep_before} -> {n_ep_after}")


# ======================================================================
# 8. Source-grounded support: dedup and merge-invalidation union
# ======================================================================

def test_support_count_dedup(tmp):
    print("\n[A17] support_count counts distinct episodes only, never the same one twice (DDP-01)")
    mem = fresh(tmp)
    eps = [mem.remember(f"source {i}", agent="claude-code", kind="decision") for i in range(3)]
    edge_id = None
    for ep in eps:
        r = mem.graph.assert_edge("SupportAdvWidget", "PRICE", value="500 EUR",
                                  agent="claude-code", source_episode_id=ep)
        edge_id = r["id"]
    # repeat the last episode: must not double count
    mem.graph.assert_edge("SupportAdvWidget", "PRICE", value="500 EUR",
                          agent="claude-code", source_episode_id=eps[-1])
    n = mem.con.execute("SELECT support_count FROM edges WHERE id=?", (edge_id,)).fetchone()[0]
    ids = mem.graph.support_episode_ids(edge_id)
    check("support_count == 3 distinct episodes", n == 3, str(n))
    check("support_episode_ids has no duplicate", sorted(ids) == sorted(eps), str(ids))


# ======================================================================
# 9. Semantic branch failure isolation (INV-10.1)
# ======================================================================

def test_semantic_failure_never_changes_lexical(tmp):
    print("\n[A18] a crashing embed.search never changes lexical results (INV-10.1)")
    mem = fresh(tmp)
    for i in range(5):
        mem.remember(f"widget quotation {i} for client Nord Vela", agent="claude-code",
                    kind="decision", importance=0.6)
    baseline = [r.id for r in mem.recall("widget quotation Nord Vela", k=5, log=False)]

    mem._semantic = True
    mem._semantic_checked_at = time.time()

    def broken(mem_, query, limit=100):
        raise RuntimeError("simulated semantic backend crash")

    orig = _embed.search
    _embed.search = broken
    try:
        res = mem.recall("widget quotation Nord Vela", k=5, log=True, caller="adv-test")
    finally:
        _embed.search = orig
    check("lexical results unaffected by a crashing semantic branch",
          [r.id for r in res] == baseline, str(([r.id for r in res], baseline)))
    row = mem.con.execute("SELECT branches FROM recall_log ORDER BY id DESC LIMIT 1").fetchone()
    branches = json.loads(row[0])
    check("semantic_error flagged in recall_log", branches.get("semantic_error") is True,
          str(branches))


# ======================================================================
# 10. Live-compatibility gate (PARENT-REVIEW-GATES.md) -- CRITICAL
# ======================================================================

def test_live_compat_episode_vec_not_dropped(tmp):
    print("\n[A19] CONFIRMED CRITICAL GATE VIOLATION: embed.enable() drops the old "
          "episode_id-keyed episode_vec/episode_vec_meta instead of preserving them "
          "(PARENT-REVIEW-GATES.md)")
    mem = fresh(tmp)
    ep = mem.remember("old episode indexed by the OLD semantic schema", agent="claude-code",
                      kind="note")
    # Seed the OLD (pre-audit) schema that 13 live MCP processes still expect:
    # one row per EPISODE, primary key episode_id.
    mem.con.execute("DROP TABLE IF EXISTS episode_vec")
    mem.con.execute("DROP TABLE IF EXISTS episode_vec_meta")
    mem.con.execute(
        "CREATE TABLE episode_vec_meta (episode_id INTEGER PRIMARY KEY, "
        "embed_model TEXT NOT NULL, dim INTEGER NOT NULL, indexed_at REAL NOT NULL)")
    mem.con.execute(
        "CREATE TABLE episode_vec (episode_id INTEGER PRIMARY KEY, embedding BLOB)")
    mem.con.execute(
        "INSERT INTO episode_vec_meta (episode_id, embed_model, dim, indexed_at) "
        "VALUES (?, 'old-model', 64, 0)", (ep,))
    mem.con.execute(
        "INSERT INTO episode_vec (episode_id, embedding) VALUES (?, ?)", (ep, b"\x00" * 256))
    mem.con.commit()

    old_before = mem.con.execute(
        "SELECT embedding FROM episode_vec WHERE episode_id=?", (ep,)).fetchone()
    check("old-schema data present before new code touches the DB", old_before is not None)

    # This is exactly what happens the moment ANY new-code path calls
    # embed.enable(): sleep.py phase1() -> embed.index_missing(), or the
    # first semantic-enabled recall(), on the SAME shared, live database file
    # that 13 old MCP processes are still connected to.
    _embed.enable(mem.con)

    cols_vec = [r[1] for r in mem.con.execute("PRAGMA table_info(episode_vec)")]
    old_query_survives = True
    try:
        row = mem.con.execute(
            "SELECT embedding FROM episode_vec WHERE episode_id=?", (ep,)).fetchone()
        old_query_survives = row is not None
    except sqlite3.OperationalError:
        old_query_survives = False

    # PARENT-REVIEW-GATES.md: "Semantic chunk indexing MUST use new additive
    # vector/meta tables while preserving old episode_vec and metadata
    # schemas. Do not DROP/recreate episode_vec from episode_id to chunk_id.
    # Test old SELECT episode_id query works after migration."
    check("old episode_id column preserved on episode_vec", "episode_id" in cols_vec,
          f"columns after enable(): {cols_vec}", known_bug=True)
    check("old-style 'SELECT ... WHERE episode_id=?' still works after new code runs",
          old_query_survives, "query raised 'no such column: episode_id' or lost its row",
          known_bug=True)


# ======================================================================
# 11. Packaging: runner.toml type-typo crash (PKG-04)
# ======================================================================

def test_runner_toml_type_typo_crash(tmp):
    print("\n[A20] CONFIRMED BUG: a non-numeric runner.toml value crashes get_runner()/"
          "describe()/sleep.phase2() instead of failing gracefully (PKG-04, C7)")
    toml_path = os.path.join(tmp, "runner.toml")
    with open(toml_path, "w") as f:
        f.write('timeout_s = "5m"\n')   # a plausible operator typo
    # runner.CONFIG_PATH is resolved once at import time from
    # VIVAMEM_RUNNER_CONFIG, so setting the env var after import has no
    # effect; patch the module-level path directly to simulate the operator
    # pointing VIVAMEM_RUNNER_CONFIG at this file for a fresh process.
    old_path = _runner.CONFIG_PATH
    _runner.CONFIG_PATH = Path(toml_path)
    try:
        crashed_get_runner = False
        try:
            _runner.get_runner()
        except ValueError:
            crashed_get_runner = True
        crashed_describe = False
        try:
            _runner.describe()
        except ValueError:
            crashed_describe = True

        mem = fresh(tmp, "runnercrash")
        mem.remember("a decision to consolidate", agent="claude-code", kind="decision",
                    importance=0.9)
        sc = SleepCycle(mem)
        crashed_phase2 = False
        try:
            sc.phase2()   # runner=None -> falls through to get_runner(mem=...)
        except ValueError:
            crashed_phase2 = True

        check("get_runner() does not crash on a malformed-but-valid-TOML value; "
              "it should fall back to defaults with an error surfaced, like the "
              "malformed-syntax case already does",
              not crashed_get_runner, "raised ValueError instead of failing gracefully",
              known_bug=True)
        check("runner.describe() (the operator diagnostic tool) does not crash either",
              not crashed_describe, "raised ValueError", known_bug=True)
        check("sleep.phase2()/nightly cron does not crash on a bad runner.toml value",
              not crashed_phase2, "raised ValueError, would kill the whole nightly job",
              known_bug=True)
    finally:
        _runner.CONFIG_PATH = old_path


# ============================================================ main

TESTS = [
    test_nested_txn_rollback, test_sleep_claim_concurrency,
    test_recall_filter_monkeypatched_semantic, test_contiguity_kind_filter,
    test_trust_sourcekind_typo_bypass, test_trust_relabel_cannot_lower_inherited,
    test_trust_orphan_source_id, test_lesson_quarantine_provenance,
    test_transcript_idempotent_and_permissions, test_transcript_crash_gap_undetectable,
    test_ttl_valid_time_boundaries, test_known_at_across_supersession,
    test_compiler_pathological_unicode_budget, test_compiler_purity_no_queued_access,
    test_two_concurrent_tasks_isolated, test_complete_task_atomic_under_failure,
    test_support_count_dedup, test_semantic_failure_never_changes_lexical,
    test_live_compat_episode_vec_not_dropped, test_runner_toml_type_typo_crash,
]

if __name__ == "__main__":
    only = [a for a in sys.argv[1:] if not a.startswith("-")]
    ran = 0
    for fn in TESTS:
        if only and fn.__name__ not in only:
            continue
        ran += 1
        with tempfile.TemporaryDirectory() as tmp:
            try:
                fn(tmp)
            except Exception as e:
                FAIL += 1
                import traceback
                print(f"  FAIL  {fn.__name__} raised: {e}")
                traceback.print_exc()
    print(f"\n{'=' * 60}\nRESULT: {PASS} passed, {FAIL} failed "
          f"({KNOWN_BUGS} of the failures carry the round-1 known-bug label; "
          f"every failure is a failure, see docs/audit-20260906/fix-round3.md)")
    if ran == 0 or PASS == 0:
        print("RESULT: no test ran (bad filter?) -> failure")
        sys.exit(2)
    sys.exit(1 if FAIL else 0)
