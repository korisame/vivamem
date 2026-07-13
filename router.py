"""
router.py - VivaMem 2.0 Model Router (component 5).

One place that answers "which model runs this job". Routing across
SUBSCRIPTION CLIs only (claude, codex): no paid API keys, ever.

- Policy: task kind -> tier (cheap|frontier). Unknown tasks -> cheap
  (fail-safe for quota). Background jobs never hit the frontier tier.
- Failover: ordered runner pool with a health cache (TTL 10 min) so a dead
  CLI is skipped without re-probing on every call.
- Telemetry: one JSON line per call in ~/.vivamem/router.log (D13),
  rotated by the sleep cycle when > 5 MB.

Decisions D13/D14/D15. The router is INTERNAL (D14): it is
not exposed as an MCP tool.
"""

from __future__ import annotations

import json
import os
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from runner import ClaudeCLI, CodexCLI, RunnerError

DEFAULT_CONFIG = os.environ.get(
    "VIVAMEM_ROUTER_CONFIG", str(Path.home() / ".vivamem" / "router.toml"))
DEFAULT_LOG = os.environ.get(
    "VIVAMEM_ROUTER_LOG", str(Path.home() / ".vivamem" / "router.log"))
LOG_ROTATE_BYTES = 5 * 1024 * 1024
HEALTH_TTL_S = 600

# task kind -> tier. Unknown -> cheap (quota fail-safe).
POLICY: dict[str, str] = {
    "extract": "cheap", "classify": "cheap", "summarize": "cheap",
    "dedupe": "cheap", "judge_merge": "cheap",
    "reason": "frontier", "design": "frontier", "synthesize": "frontier",
}

# tier -> model per runner (frontier claude = Opus 4.8).
MODELS: dict[str, dict[str, str]] = {
    "claude-cli": {"cheap": "claude-haiku-4-5-20251001",
                   "frontier": "claude-opus-4-8"},
    "codex-cli": {"cheap": "gpt-5-mini", "frontier": "gpt-5.2"},
}


class RouterUnavailable(RuntimeError):
    pass


@dataclass
class RouteResult:
    output: str
    runner: str
    model: str
    tier: str
    latency_ms: int
    attempts: list = field(default_factory=list)


def _load_config(path: str) -> tuple[dict, dict]:
    policy, models = dict(POLICY), {k: dict(v) for k, v in MODELS.items()}
    p = Path(path).expanduser()
    if p.exists():
        import tomllib
        with open(p, "rb") as f:
            user = tomllib.load(f)
        policy.update(user.get("policy", {}))
        for rn, m in user.get("models", {}).items():
            models.setdefault(rn, {}).update(m)
    return policy, models


class Router:
    def __init__(self, config_path: str = DEFAULT_CONFIG,
                 log_path: str = DEFAULT_LOG, runners: list | None = None):
        self.policy, self.models = _load_config(config_path)
        self.log_path = Path(log_path).expanduser()
        self.runners = runners if runners is not None else [ClaudeCLI(), CodexCLI()]
        self._health: dict[str, tuple[bool, float]] = {}  # name -> (ok, checked_at)

    # ------------------------------------------------------------- health

    def _healthy(self, r) -> bool:
        ok_ts = self._health.get(r.name)
        if ok_ts and time.time() - ok_ts[1] < HEALTH_TTL_S:
            return ok_ts[0]
        ok = bool(r.probe())
        self._health[r.name] = (ok, time.time())
        return ok

    def _mark_dead(self, r):
        self._health[r.name] = (False, time.time())

    # ---------------------------------------------------------- telemetry

    def _log(self, rec: dict):
        try:
            self.log_path.parent.mkdir(parents=True, exist_ok=True)
            with open(self.log_path, "a", encoding="utf-8") as f:
                f.write(json.dumps(rec, ensure_ascii=False, default=str) + "\n")
        except Exception:
            pass  # telemetry must never break a call

    @staticmethod
    def rotate_log(log_path: str = DEFAULT_LOG,
                   max_bytes: int = LOG_ROTATE_BYTES) -> bool:
        """Called by sleep cycle phase 1. Keeps one .1 generation."""
        p = Path(log_path).expanduser()
        if p.exists() and p.stat().st_size > max_bytes:
            p.replace(p.with_suffix(p.suffix + ".1"))
            return True
        return False

    # ------------------------------------------------------------- route

    def run(self, task: str, prompt: str, timeout: int = 180) -> RouteResult:
        tier = self.policy.get(task, "cheap")
        attempts: list[dict] = []
        for r in self.runners:
            if not self._healthy(r):
                attempts.append({"runner": r.name, "error": "unhealthy_cached"})
                continue
            model = self.models.get(r.name, {}).get(tier, "")
            t0 = time.time()
            try:
                out = r.run(prompt, tier=tier, timeout=timeout,
                            model=model or None)
                ms = int((time.time() - t0) * 1000)
                self._log({"ts": round(time.time(), 1), "task": task,
                           "tier": tier, "runner": r.name, "model": model,
                           "latency_ms": ms, "ok": True})
                return RouteResult(out, r.name, model, tier, ms, attempts)
            except RunnerError as ex:
                ms = int((time.time() - t0) * 1000)
                self._mark_dead(r)
                attempts.append({"runner": r.name, "error": str(ex)[:200]})
                self._log({"ts": round(time.time(), 1), "task": task,
                           "tier": tier, "runner": r.name, "model": model,
                           "latency_ms": ms, "ok": False,
                           "error": str(ex)[:200]})
        raise RouterUnavailable(
            f"no runner available for task={task}: {attempts}")
