"""
test_skills_contract.py - le skill e i documenti descrivono il CODICE (C12,
SKL-01, SKL-07). Offline, senza DB: legge server.py con `ast` e confronta ogni
`tool(param=...)` citato in skills/*/SKILL.md, README.md, RUNBOOK.md e
INTEGRATION.md con le firme reali dei tool MCP.

Run:  .venv/bin/python test_skills_contract.py
"""

from __future__ import annotations

import ast
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
PASS = FAIL = 0


def check(name: str, cond: bool, detail: str = ""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  PASS  {name}")
    else:
        FAIL += 1
        print(f"  FAIL  {name}  {detail}")


def mcp_tools() -> dict[str, dict]:
    """{tool_name: {'params': {name: default_repr}, 'readonly': bool}} da server.py."""
    tree = ast.parse((ROOT / "server.py").read_text(encoding="utf-8"))
    tools: dict[str, dict] = {}
    for node in tree.body:
        if not isinstance(node, ast.FunctionDef):
            continue
        for dec in node.decorator_list:
            if (isinstance(dec, ast.Call) and isinstance(dec.func, ast.Attribute)
                    and dec.func.attr == "tool"):
                params = {}
                for a in node.args.args:
                    params[a.arg] = None
                ro = None
                for kw in dec.keywords:
                    if kw.arg == "annotations" and isinstance(kw.value, ast.Dict):
                        for k, v in zip(kw.value.keys, kw.value.values):
                            if isinstance(k, ast.Constant) and k.value == "readOnlyHint":
                                ro = bool(getattr(v, "value", None))
                tools[node.name] = {"params": params, "readonly": ro,
                                    "doc": ast.get_docstring(node) or ""}
    return tools


TOOL_RE = re.compile(r"\b(memory_[a-z_]+|graph_query|update_state|compile_context)\s*\(([^()]*)\)")
PARAM_RE = re.compile(r"\b([a-z_]+)\s*=")
DOC_FILES = [ROOT / "README.md", ROOT / "RUNBOOK.md", ROOT / "INTEGRATION.md"] + \
    sorted((ROOT / "skills").glob("*/SKILL.md"))


def test_tool_calls_exist(tools):
    print("\n[1] ogni tool(param=...) citato nei documenti esiste in server.py")
    for f in DOC_FILES:
        text = f.read_text(encoding="utf-8")
        for m in TOOL_RE.finditer(text):
            name, args = m.group(1), m.group(2)
            rel = f.relative_to(ROOT)
            if name not in tools:
                check(f"{rel}: tool '{name}' esiste", False, m.group(0)[:80])
                continue
            bad = [p for p in PARAM_RE.findall(args) if p not in tools[name]["params"]]
            check(f"{rel}: {name}({', '.join(PARAM_RE.findall(args)) or '...'})",
                  not bad, f"parametri inesistenti: {bad}")


def test_readme_suite_list(tools):
    print("\n[2] README elenca le suite che esistono davvero (SKL-07)")
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    listed = set(re.findall(r"\btest_[a-z0-9_]+\b", readme))
    existing = {p.stem for p in ROOT.glob("test_*.py")}
    check("nessuna suite fantasma nel README", listed <= existing,
          f"fantasma: {sorted(listed - existing)}")
    check("ogni suite esistente e' nel README", existing <= listed,
          f"mancanti: {sorted(existing - listed)}")
    run_sh = (ROOT / "run_tests.sh").read_text(encoding="utf-8")
    check("run_tests.sh elenca ogni suite", all(t in run_sh for t in existing),
          str(sorted(t for t in existing if t not in run_sh)))
    integ = (ROOT / "INTEGRATION.md").read_text(encoding="utf-8")
    check("INTEGRATION.md non cita piu' only_namespace", "only_namespace" not in integ)


def test_skill_content(tools):
    print("\n[3] contenuti obbligatori delle skill (SKL-02..05)")
    def skill(name):
        return (ROOT / "skills" / name / "SKILL.md").read_text(encoding="utf-8")
    cc = skill("vivamem-context-compile")
    check("compile: regola dell'unico proprietario dello startup (<vivamem-state>)",
          "<vivamem-state>" in cc and "memory_get_state" in cc)
    check("compile: 15k e' un default, token_counter dice se il conteggio e' esatto",
          "default" in cc and "token_counter" in cc)
    check("compile: namespace = attribuzione, non ACL",
          re.search(r"not (an )?(ACL|access control)", cc, re.I) is not None)
    mw = skill("vivamem-memory-write")
    check("write: completion separata dal checkpoint",
          "memory_task_complete" in mw and "memory_task_checkpoint" in mw)
    check("write: niente promessa 'lossless' nuda; contratto di cattura",
          "20" in mw and ("split" in mw) and ("transcript" in mw.lower()))
    check("write: source_kind, trust e memory_verify_episode",
          "source_kind" in mw and "memory_verify_episode" in mw)
    check("write: episodio prima, fatto dopo", "source_episode_id" in mw)
    sc = skill("vivamem-sleep-cycle")
    check("sleep: report via memory_health o recall tier=bulk order=recent",
          "last_sleep_report_episode_id" in sc and 'tier="bulk"' in sc
          and 'order="recent"' in sc)
    check("sleep: soglia 0.82 e esito distinct", "0.82" in sc and "distinct" in sc)
    check("sleep: memory_resolve_merge, non judge_merge(accept=)",
          "memory_resolve_merge" in sc and "judge_merge" not in sc)
    check("sleep: proposte e memory_resolve_proposal",
          "fact_proposals" in sc and "memory_resolve_proposal" in sc)
    check("sleep: lezioni candidate e memory_promote_lesson",
          "candidate" in sc and "memory_promote_lesson" in sc)
    check("sleep: nessuna 'full provenance'", "full provenance" not in sc.lower())
    gq = skill("vivamem-graph-query")
    check("graph: as_of_valid e as_of_known, mai at_time",
          "as_of_valid" in gq and "as_of_known" in gq and "at_time" not in gq)
    check("graph: source_episode_id nullable, object_is_entity, support_count",
          "object_is_entity" in gq and "support_count" in gq
          and re.search(r"(nullable|may be (null|missing)|puo' mancare|optional)", gq, re.I))
    check("graph: limite A14 (created_at = valid_from per i fatti migrati)",
          "created_at" in gq and "valid_from" in gq)


def test_annotations(tools):
    print("\n[4] annotazioni readOnlyHint coerenti con il comportamento (PKG-09)")
    writers = {"memory_remember", "memory_correct_episode", "memory_verify_episode",
               "memory_recall", "memory_search_transcripts", "memory_assert_fact",
               "memory_resolve_proposal", "memory_retract_fact", "memory_add_lesson",
               "memory_get_lessons", "memory_promote_lesson", "memory_lesson_used",
               "memory_retire_lesson", "update_state", "memory_task_checkpoint",
               "memory_task_complete", "memory_resolve_merge", "memory_revoke_alias",
               "memory_consolidate", "memory_close_loop",
               "memory_resolve_lesson_merge"}
    readers = {"memory_get_episode", "memory_episode_timeline", "memory_get_episodes",
               "memory_get_facts", "memory_get_state", "graph_query", "memory_timeline",
               "memory_health", "memory_stats", "compile_context",
               "memory_entity_brief", "memory_radar"}
    for t in sorted(writers):
        check(f"{t}: readOnlyHint=False", tools.get(t, {}).get("readonly") is False,
              str(tools.get(t, {}).get("readonly")))
    for t in sorted(readers):
        check(f"{t}: readOnlyHint=True", tools.get(t, {}).get("readonly") is True,
              str(tools.get(t, {}).get("readonly")))
    check("nessun tool senza classificazione",
          set(tools) == writers | readers, str(sorted(set(tools) ^ (writers | readers))))


if __name__ == "__main__":
    tools = mcp_tools()
    print(f"tool MCP trovati in server.py: {len(tools)}")
    for fn in (test_tool_calls_exist, test_readme_suite_list, test_skill_content,
               test_annotations):
        try:
            fn(tools)
        except Exception as e:
            FAIL += 1
            import traceback
            print(f"  FAIL  {fn.__name__} ha sollevato: {e}")
            traceback.print_exc()
    print(f"\n{'=' * 40}\nRESULT: {PASS} passed, {FAIL} failed")
    sys.exit(1 if FAIL else 0)
