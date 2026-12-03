"""
test_runner_contract.py - contratto del runner con CLI FINTE (PKG-04, PKG-05,
PKG-06). Nessuna CLI reale viene invocata: `claude` e `codex` sono script di
shell in una cartella temporanea messa in PATH, con comportamento scelto da
FAKE_MODE. DB usa e getta; cache del probe e runner.toml in cartella temporanea.

Run:  .venv/bin/python test_runner_contract.py
"""

from __future__ import annotations

import json
import os
import stat
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

PASS = FAIL = 0


def check(name: str, cond: bool, detail: str = ""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  PASS  {name}")
    else:
        FAIL += 1
        print(f"  FAIL  {name}  {detail}")


FAKE_CLI = r"""#!/bin/sh
# CLI finta per i test del runner. Registra gli argomenti, legge il prompt da
# stdin e si comporta secondo FAKE_MODE.
echo "$0 $*" >> "$FAKE_LOG"
prompt="$(cat)"
case "${FAKE_MODE:-ok}" in
  ok)   echo "ok";;
  json) echo '{"proposed_edges": [], "proposed_lessons": [], "contradictions": [], "merge_judgments": []}';;
  fail) echo "boom: modello non disponibile" >&2; exit 3;;
  hang)
    # ignora SIGTERM per un secondo, tiene stdout aperto con un nipote:
    # prova sia killpg che l'assenza di deadlock sulle pipe
    trap '' TERM
    sleep 30 &
    sleep 5
    echo "late";;
esac
"""


def setup(tmp: str) -> dict:
    bin_dir = Path(tmp) / "bin"
    bin_dir.mkdir()
    for name in ("claude", "codex"):
        p = bin_dir / name
        p.write_text(FAKE_CLI)
        p.chmod(p.stat().st_mode | stat.S_IXUSR)
    os.environ["PATH"] = f"{bin_dir}:{os.environ.get('PATH', '')}"
    os.environ["FAKE_LOG"] = str(Path(tmp) / "calls.log")
    os.environ["FAKE_MODE"] = "ok"
    os.environ["VIVAMEM_PROBE_CACHE"] = str(Path(tmp) / "probe.json")
    cfg = Path(tmp) / "runner.toml"
    cfg.write_text('preferred = "codex-cli"\ntimeout_s = 7\nprobe_timeout_s = 4\n'
                   '[claude]\ncheap = "fake-claude-cheap"\n'
                   '[codex]\ncheap = "fake-codex-cheap"\nfrontier = "fake-codex-big"\n')
    os.environ["VIVAMEM_RUNNER_CONFIG"] = str(cfg)
    import importlib
    import runner
    importlib.reload(runner)  # rilegge PROBE_CACHE e CONFIG_PATH dall'env
    return {"runner": runner, "log": Path(os.environ["FAKE_LOG"]), "cfg": cfg}


def calls(log: Path) -> list[str]:
    return log.read_text().splitlines() if log.exists() else []


def test_config_and_describe(env):
    print("\n[1] runner.toml override + describe() (PKG-04)")
    r = env["runner"]
    d = r.describe()
    check("config loaded from VIVAMEM_RUNNER_CONFIG", d["config_loaded"] is True, str(d))
    check("preferred from toml", d["preferred"] == "codex-cli"
          and d["preferred_origin"] == "toml")
    codex = next(x for x in d["runners"] if x["name"] == "codex-cli")
    claude = next(x for x in d["runners"] if x["name"] == "claude-cli")
    check("codex cheap/frontier overridden and marked verified",
          codex["cheap"]["model"] == "fake-codex-cheap" and codex["cheap"]["origin"] == "toml"
          and codex["frontier"]["model"] == "fake-codex-big")
    check("claude frontier stays default and UNVERIFIED",
          claude["frontier"]["origin"] == "default" and claude["frontier"]["verified"] is False
          and "UNVERIFIED" in claude["note"])
    check("timeouts from toml", codex["timeout_s"] == 7 and codex["probe_timeout_s"] == 4)
    check("fake binaries found on PATH", codex["binary_found"] and claude["binary_found"])
    bad = Path(env["cfg"].parent / "bad.toml")
    bad.write_text("this is = not [valid toml\n")
    cfg = r.load_config(bad)
    check("invalid toml: defaults kept, error reported",
          cfg["_config_loaded"] is False and cfg["_config_error"]
          and cfg["codex"]["cheap"] == r.DEFAULTS_UNVERIFIED["codex"]["cheap"])


def test_probe_and_cache(env):
    print("\n[2] probe reale con cache su file (PKG-06)")
    r = env["runner"]
    import core
    tmp = Path(env["cfg"].parent)
    mem = core.VivaMem(str(tmp / "r.db"), str(tmp / "S.md"))
    got = r.get_runner(mem=mem)
    check("preferred runner chosen when probe succeeds", got is not None
          and got.name == "codex-cli", str(got and got.name))
    n1 = len(calls(env["log"]))
    check("probe invoked the fake CLI once", n1 == 1, str(calls(env["log"])))
    check("probe passed the toml model", "fake-codex-cheap" in calls(env["log"])[0])
    got2 = r.get_runner(mem=mem)
    check("second probe served from cache (no new call)",
          got2 is not None and len(calls(env["log"])) == n1)
    rows = mem.con.execute("SELECT purpose, rc, runner, model FROM runner_log").fetchall()
    check("runner_log row for probe (PKG-05)",
          len(rows) == 1 and tuple(rows[0]) == ("probe", 0, "codex-cli", "fake-codex-cheap"),
          str([tuple(x) for x in rows]))
    h = mem.health()
    check("health.runner exposes last_ok_ts and probe_cache_age_s",
          h["runner"]["last_ok_ts"] is not None and h["runner"]["probe_cache_age_s"] is not None,
          str(h["runner"]))
    mem.close()


def test_run_paths(env):
    print("\n[3] run: successo, rc!=0, timeout con killpg, niente deadlock")
    r = env["runner"]
    import core
    tmp = Path(env["cfg"].parent)
    mem = core.VivaMem(str(tmp / "r2.db"), str(tmp / "S2.md"))
    cli = r.CodexCLI(r.load_config())
    os.environ["FAKE_MODE"] = "json"
    out = cli.run("prompt di prova", tier="cheap", mem=mem)
    check("stdout captured", out.startswith("{") and "proposed_edges" in out, out[:60])
    os.environ["FAKE_MODE"] = "fail"
    try:
        cli.run("x", mem=mem)
        check("rc!=0 raises RunnerError", False, "no exception")
    except r.RunnerError as e:
        check("rc!=0 raises RunnerError with rc and stderr",
              "rc=3" in str(e) and "boom" in str(e), str(e))
    os.environ["FAKE_MODE"] = "hang"
    t0 = time.time()
    try:
        cli.run("x", timeout=1, mem=mem)
        check("timeout raises", False, "no exception")
    except r.RunnerError as e:
        dt = time.time() - t0
        check("timeout raised with process-group kill", "timeout" in str(e), str(e))
        # trap '' TERM + sleep 5 + nipote 'sleep 30 &' che tiene stdout: se
        # il gruppo non venisse ucciso o le pipe bloccassero, qui si
        # aspetterebbero 5-30 s. Con file temporanei e killpg SIGKILL dopo 2 s
        # il ritorno sta sotto i 5 s.
        check(f"returned in {dt:.1f}s (< 5s): no pipe deadlock, group killed", dt < 5.0)
    rows = mem.con.execute(
        "SELECT purpose, rc, error FROM runner_log ORDER BY id").fetchall()
    check("runner_log has ok, rc=3 and timeout rows",
          len(rows) == 3 and rows[0]["rc"] == 0 and rows[1]["rc"] == 3
          and rows[2]["rc"] is None and "timeout" in (rows[2]["error"] or ""),
          str([tuple(x) for x in rows]))
    h = mem.health()
    check("health.runner.last_error names the runner",
          h["runner"]["last_error"] and "codex-cli" in h["runner"]["last_error"],
          str(h["runner"]))
    os.environ["FAKE_MODE"] = "ok"
    mem.close()


def test_sleep_uses_runner_log(env):
    print("\n[4] sleep phase 2 logs the runner call and probes through get_runner(mem=)")
    r = env["runner"]
    import core
    import sleep as sleep_mod
    tmp = Path(env["cfg"].parent)
    mem = core.VivaMem(str(tmp / "r3.db"), str(tmp / "S3.md"))
    mem.remember("decisione sintetica per la fase 2", agent="agent-alpha",
                 kind="decision", importance=0.9)
    os.environ["FAKE_MODE"] = "json"
    Path(os.environ["VIVAMEM_PROBE_CACHE"]).unlink(missing_ok=True)
    sc = sleep_mod.SleepCycle(mem)
    out = sc.phase2()
    check("phase2 ok through fake CLI", out["status"] == "ok", str(out))
    purposes = [x[0] for x in mem.con.execute("SELECT purpose FROM runner_log ORDER BY id")]
    check("runner_log: probe then phase2", purposes == ["probe", "phase2"], str(purposes))
    job = mem.con.execute("SELECT runner, model, status FROM sleep_jobs").fetchone()
    check("job records runner and toml model",
          tuple(job) == ("codex-cli", "fake-codex-cheap", "done"), str(tuple(job)))
    mem.close()


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        env = setup(tmp)
        for fn in (test_config_and_describe, test_probe_and_cache, test_run_paths,
                   test_sleep_uses_runner_log):
            try:
                fn(env)
            except Exception as e:
                FAIL += 1
                import traceback
                print(f"  FAIL  {fn.__name__} ha sollevato: {e}")
                traceback.print_exc()
    print(f"\n{'=' * 40}\nRESULT: {PASS} passed, {FAIL} failed")
    sys.exit(1 if FAIL else 0)
