"""
Tests for VivaMem 2.0 component 6: per-consumer namespaces (D16).

Run:  .venv/bin/python test_namespace.py
Spawns subprocesses so VIVAMEM_NAMESPACE is read at server import time.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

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


# NB: calling the decorated tools directly skips pydantic, so every param
# must be passed explicitly (Field defaults are FieldInfo objects).
SNIPPET = """
import json, server
rem = lambda c, a: json.loads(server.memory_remember(c, agent=a, kind="note",
                                                     tags="", importance=0.5))
rec = lambda q, ns: len(json.loads(server.memory_recall(
    q, k=5, agent="", kind="", since_days=0, snippet_chars=0,
    only_namespace=ns)).get("results", []))
print(json.dumps({
 "ns": server.NAMESPACE,
 "remember_default": rem("episodio di prova namespace", ""),
 "remember_explicit": rem("episodio esplicito di prova namespace", "altro-agente"),
 "state_head": server.memory_get_state(agent="").splitlines()[0],
 "recall_shared": rec("namespace prova episodio", False),
 "recall_ns": rec("namespace prova episodio", True),
}))
import sqlite3
con = sqlite3.connect(server.mem.db_path)
rows = con.execute("SELECT id, agent FROM episodes ORDER BY id").fetchall()
print(json.dumps(rows))
"""


def run_server(tmp: str, namespace: str | None):
    env = {**os.environ, "VIVAMEM_DB": os.path.join(tmp, "ns.db"),
           "VIVAMEM_STATE": os.path.join(tmp, "STATE.md")}
    env.pop("VIVAMEM_NAMESPACE", None)
    if namespace is not None:
        env["VIVAMEM_NAMESPACE"] = namespace
    py = str(Path(__file__).parent / ".venv" / "bin" / "python")
    r = subprocess.run([py, "-c", SNIPPET], env=env, capture_output=True,
                       text=True, timeout=60, cwd=str(Path(__file__).parent))
    if r.returncode != 0:
        raise RuntimeError(r.stderr[:500])
    out, rows = r.stdout.strip().splitlines()
    return json.loads(out), json.loads(rows)


def main():
    print("\n[1] Namespace set: empty agent defaults to it, explicit wins")
    with tempfile.TemporaryDirectory() as tmp:
        out, rows = run_server(tmp, "shop")
        check("namespace read", out["ns"] == "shop")
        agents = dict(rows)
        check("default write tagged with namespace",
              agents.get(out["remember_default"]["episode_id"]) == "shop",
              str(rows))
        check("explicit agent wins",
              agents.get(out["remember_explicit"]["episode_id"]) == "altro-agente")
        check("get_state is per-namespace",
              "working state di shop" in out["state_head"], out["state_head"])
        check("recall shared by default, scoped on demand",
              out["recall_shared"] >= 2 and out["recall_ns"] == 1,
              f"shared={out['recall_shared']} ns={out['recall_ns']}")

    print("\n[2] No namespace: behavior unchanged")
    with tempfile.TemporaryDirectory() as tmp:
        out, rows = run_server(tmp, None)
        check("empty namespace", out["ns"] == "")
        agents = dict(rows)
        check("default write stays 'unknown'",
              agents.get(out["remember_default"]["episode_id"]) == "unknown")
        check("get_state is global",
              "working state" not in out["state_head"], out["state_head"])


if __name__ == "__main__":
    main()
    print(f"\n{'=' * 40}\nRESULT: {PASS} passed, {FAIL} failed")
    sys.exit(1 if FAIL else 0)
