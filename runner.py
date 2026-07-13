"""
runner.py - LLM runners on SUBSCRIPTION CLIs (no paid API keys, ever).

Used by the sleep cycle (component 4); the model router (component 5)
builds on this same interface. Each runner is probed before use and every
call has a hard timeout: callers must survive any runner failure.

Tiers: 'cheap' (classification, extraction, summaries) and 'frontier'
(reasoning). The sleep cycle only ever uses 'cheap'.
"""

from __future__ import annotations

import shutil
import subprocess

TIMEOUT_DEFAULT = 180

CHEAP_CLAUDE = "claude-haiku-4-5-20251001"
FRONTIER_CLAUDE = "claude-opus-4-8"  # frontier tier, never hit by automation
CHEAP_CODEX = "gpt-5-mini"
FRONTIER_CODEX = "gpt-5.2"


class RunnerError(RuntimeError):
    pass


class ClaudeCLI:
    """claude -p (print mode), subscription-authenticated."""
    name = "claude-cli"

    def probe(self) -> bool:
        return shutil.which("claude") is not None

    def run(self, prompt: str, tier: str = "cheap",
            timeout: int = TIMEOUT_DEFAULT, model: str | None = None) -> str:
        model = model or (CHEAP_CLAUDE if tier == "cheap" else FRONTIER_CLAUDE)
        try:
            r = subprocess.run(
                ["claude", "-p", "--model", model, "--output-format", "text"],
                input=prompt, capture_output=True, text=True, timeout=timeout)
        except subprocess.TimeoutExpired as e:
            raise RunnerError(f"{self.name} timeout {timeout}s") from e
        if r.returncode != 0:
            raise RunnerError(f"{self.name} rc={r.returncode}: {r.stderr[:300]}")
        return r.stdout.strip()


class CodexCLI:
    """codex exec (non-interactive), subscription-authenticated."""
    name = "codex-cli"

    def probe(self) -> bool:
        return shutil.which("codex") is not None

    def run(self, prompt: str, tier: str = "cheap",
            timeout: int = TIMEOUT_DEFAULT, model: str | None = None) -> str:
        model = model or (CHEAP_CODEX if tier == "cheap" else FRONTIER_CODEX)
        try:
            r = subprocess.run(
                ["codex", "exec", "--model", model, "--skip-git-repo-check", "-"],
                input=prompt, capture_output=True, text=True, timeout=timeout)
        except subprocess.TimeoutExpired as e:
            raise RunnerError(f"{self.name} timeout {timeout}s") from e
        if r.returncode != 0:
            raise RunnerError(f"{self.name} rc={r.returncode}: {r.stderr[:300]}")
        return r.stdout.strip()


def get_runner(preferred: str | None = None):
    """First healthy runner wins. Returns None if nothing is available
    (callers degrade gracefully: phase 2 skipped, never an exception)."""
    pool = [ClaudeCLI(), CodexCLI()]
    if preferred:
        pool.sort(key=lambda r: r.name != preferred)
    for r in pool:
        if r.probe():
            return r
    return None
