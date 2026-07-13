"""
Tests for VivaMem 2.0 component 5: model router.

Run:  .venv/bin/python test_router.py
Mock runners; one optional live smoke only with --live.
"""

from __future__ import annotations

import json
import os
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

from router import Router, RouterUnavailable, POLICY, HEALTH_TTL_S
from runner import RunnerError

PASS = 0
FAIL = 0


def check(name: str, cond: bool, detail: str = ""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  PASS  {name}")
    else:
        FAIL += 1
        print(f"  FAIL  {name}  {detail}")


class FakeRunner:
    def __init__(self, name, fail=False, alive=True):
        self.name, self.fail, self.alive = name, fail, alive
        self.calls = []
        self.probes = 0

    def probe(self):
        self.probes += 1
        return self.alive

    def run(self, prompt, tier="cheap", timeout=180, model=None):
        self.calls.append({"tier": tier, "model": model})
        if self.fail:
            raise RunnerError(f"{self.name} boom")
        return f"out:{self.name}:{tier}"


def make(tmp, runners):
    return Router(config_path=os.path.join(tmp, "none.toml"),
                  log_path=os.path.join(tmp, "router.log"), runners=runners)


def test_policy(tmp):
    print("\n[1] Policy: task kind -> tier, unknown -> cheap")
    a = FakeRunner("claude-cli")
    r = make(tmp, [a])
    for task, tier in list(POLICY.items()) + [("boh_unknown", "cheap")]:
        res = r.run(task, "x")
        check(f"{task} -> {tier}", res.tier == tier and f":{tier}" in res.output)
    res = r.run("reason", "x")
    check("frontier claude model is opus-4-8 (D15)",
          res.model == "claude-opus-4-8", res.model)


def test_failover(tmp):
    print("\n[2] Failover: first fails -> second used, attempts recorded")
    bad, good = FakeRunner("claude-cli", fail=True), FakeRunner("codex-cli")
    r = make(tmp, [bad, good])
    res = r.run("extract", "x")
    check("second runner answered", res.runner == "codex-cli")
    check("failure recorded in attempts",
          len(res.attempts) == 1 and "boom" in res.attempts[0]["error"])
    res2 = r.run("extract", "x")
    check("dead runner skipped via health cache (no second call)",
          len(bad.calls) == 1 and res2.runner == "codex-cli")


def test_health_ttl(tmp):
    print("\n[3] Health cache: TTL re-probe")
    dead = FakeRunner("claude-cli", alive=False)
    ok = FakeRunner("codex-cli")
    r = make(tmp, [dead, ok])
    r.run("extract", "x")
    r.run("extract", "x")
    check("dead probed once within TTL", dead.probes == 1, str(dead.probes))
    r._health["claude-cli"] = (False, time.time() - HEALTH_TTL_S - 1)
    dead.alive = True
    res = r.run("extract", "x")
    check("re-probed after TTL and recovered",
          dead.probes == 2 and res.runner == "claude-cli")


def test_unavailable(tmp):
    print("\n[4] All dead -> RouterUnavailable")
    r = make(tmp, [FakeRunner("claude-cli", alive=False),
                   FakeRunner("codex-cli", fail=True)])
    try:
        r.run("extract", "x")
        check("raises", False)
    except RouterUnavailable as e:
        check("raises with attempts", "codex-cli" in str(e))


def test_telemetry(tmp):
    print("\n[5] Telemetry: JSONL lines + rotation")
    r = make(tmp, [FakeRunner("claude-cli", fail=True), FakeRunner("codex-cli")])
    r.run("summarize", "x")
    lines = [json.loads(l) for l in
             Path(r.log_path).read_text().strip().splitlines()]
    check("two lines (fail + ok)", len(lines) == 2, str(len(lines)))
    check("fields complete", all(
        {"ts", "task", "tier", "runner", "model", "latency_ms", "ok"} <= set(l)
        for l in lines))
    check("outcomes recorded", lines[0]["ok"] is False and lines[1]["ok"] is True)
    Path(r.log_path).write_text("x" * (5 * 1024 * 1024 + 1))
    rotated = Router.rotate_log(str(r.log_path))
    check("rotation at >5MB", rotated and not Path(r.log_path).exists()
          and Path(str(r.log_path) + ".1").exists())
    check("rotation no-op when small",
          Router.rotate_log(str(r.log_path)) is False)


def test_live():
    print("\n[6] LIVE smoke (cheap tier, tiny prompt)")
    r = Router()
    res = r.run("classify", "Reply with exactly one word: ping")
    check("live cheap call ok", bool(res.output), res.output[:80])
    print(f"   runner={res.runner} model={res.model} "
          f"latency={res.latency_ms}ms reply={res.output[:40]!r}")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp_root:
        for i, fn in enumerate([test_policy, test_failover, test_health_ttl,
                                test_unavailable, test_telemetry]):
            sub = os.path.join(tmp_root, str(i))
            os.makedirs(sub, exist_ok=True)
            fn(sub)
    if "--live" in sys.argv:
        test_live()
    print(f"\n{'=' * 40}\nRESULT: {PASS} passed, {FAIL} failed")
    sys.exit(1 if FAIL else 0)
