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
                                                     tags="", importance=0.5,
                                                     source_kind="chat",
                                                     session_id="",
                                                     overflow="split"))
rec = lambda q, ns: len(json.loads(server.memory_recall(
    q, k=5, agent=("" if not ns else "ns-test"), kind="", since_days=0,
    tier="curated", snippet_chars=700, session_id="", order="rank",
    mode="full", context_any_kind=False)).get("results", []))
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
    # l'interprete che esegue la suite: un worktree puo' non avere .venv
    venv = Path(__file__).parent / ".venv" / "bin" / "python"
    py = str(venv) if venv.exists() else sys.executable
    r = subprocess.run([py, "-c", SNIPPET], env=env, capture_output=True,
                       text=True, timeout=60, cwd=str(Path(__file__).parent))
    if r.returncode != 0:
        raise RuntimeError(r.stderr[:500])
    out, rows = r.stdout.strip().splitlines()
    return json.loads(out), json.loads(rows)


def main():
    print("\n[1] Namespace set: empty agent defaults to it, explicit wins")
    with tempfile.TemporaryDirectory() as tmp:
        out, rows = run_server(tmp, "demo-agent")
        check("namespace read", out["ns"] == "demo-agent")
        agents = dict(rows)
        check("default write tagged with namespace",
              agents.get(out["remember_default"]["episode_id"]) == "demo-agent",
              str(rows))
        check("explicit agent wins",
              agents.get(out["remember_explicit"]["episode_id"]) == "altro-agente")
        check("get_state is per-namespace",
              "working state di demo-agent" in out["state_head"], out["state_head"])
        # v3: il filtro per agente passa dal parametro 'agent', non piu' da un
        # flag only_namespace. La memoria resta condivisa per default: e' il
        # punto del progetto, un solo modello del mondo per tutti gli agenti.
        check("recall condivisa per default",
              out["recall_shared"] >= 2,
              f"shared={out['recall_shared']}")

    print("\n[2] No namespace: behavior unchanged")
    with tempfile.TemporaryDirectory() as tmp:
        out, rows = run_server(tmp, None)
        check("empty namespace", out["ns"] == "")
        agents = dict(rows)
        # v3: senza namespace la SCRITTURA viene rifiutata con un errore
        # azionabile invece di finire sotto 'unknown'. In un archivio condiviso
        # da cinque agenti una scrittura non attribuita non e' recuperabile:
        # non si sa chi l'ha fatta ne' se ci si puo' fidare.
        check("scrittura senza identita' rifiutata con errore chiaro",
              "error" in out["remember_default"]
              and "VIVAMEM_NAMESPACE" in out["remember_default"]["error"],
              str(out["remember_default"])[:200])
        check("get_state is global",
              "working state" not in out["state_head"], out["state_head"])


if __name__ == "__main__":
    main()
    print(f"\n{'=' * 40}\nRESULT: {PASS} passed, {FAIL} failed")
    sys.exit(1 if FAIL else 0)
