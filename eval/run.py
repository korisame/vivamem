"""
eval/run.py - misura di CONTRATTO e di retrieval di VivaMem.

Nessuna delle patologie trovate nella v2 avrebbe fatto scattare un allarme,
perche' non esisteva una sola misura di qualita' del retrieval. Questo script
e' il test di regressione: gira a ogni cambio di ranking, di schema o di
modello, e il suo esito va scritto come episodio kind=result.

Due usi, da non confondere (constitution C5):
  - golden set PRIVATO (eval/golden.jsonl o VIVAMEM_GOLDEN): misura la qualita'
    del retrieval sul corpus reale. Il file non sta nel repo e non va
    ricostruito; se manca, questo script esce con codice 4.
  - golden set SINTETICO (eval/golden_synthetic.jsonl su un DB costruito da
    eval/synthetic_corpus.py): misura la correttezza dei CONTRATTI (filtri,
    budget, semantica temporale, TTL, redazione, trascrizioni, astensione).
    Non dice niente sulla qualita' del retrieval sul corpus reale.

Benchmark esterni (LoCoMo, LongMemEval, BEAM, MemoryBench): non usati qui.
Le affermazioni circolate su di loro (errori nelle risposte attese, judge
permissivi) non sono state verificate in questo repo e non vanno citate come
fatti. Una eventuale corsa futura deve seguire il template di
docs/audit-20260906/plan.md, sezione 7.

Le metriche vanno lette PER CATEGORIA e mai come media aggregata: una media
nasconde esattamente il caso che interessa (le query concettuali).

Formato di un caso (una riga JSON):
  {"id": "...", "cat": "lessicale|morfologia|entita|filtro|temporale|ttl|
                        astensione|transcript|redazione|...",
   "q": "domanda",
   "must_any": [id | "@etichetta"],          # almeno uno fra i risultati
   "filters": {"agent":..,"kind":..,"since_days":..,"session_id":..,"tier":..},
   "expect_absent_text": "...",              # redazione: mai nei risultati
   "graph": {"entity":..,"slot":..,"as_of_valid_days_ago":..,
             "as_of_known_days_ago":..,"expect_value":..,"expect_absent":..},
   "facts": {"subject":..,"expect_absent_value":..,"expect_in_history":..}}
Le etichette "@nome" si risolvono dalla tabella meta (chiave "syn:nome"),
scritta dal corpus sintetico: cosi' il golden non dipende dagli id numerici.

Uso:
  .venv/bin/python eval/run.py                                  # golden privato
  .venv/bin/python eval/run.py --golden eval/golden_synthetic.jsonl --db /tmp/syn.db
  .venv/bin/python eval/run.py --compare baseline.json          # exit 2 su regressione
  .venv/bin/python eval/run.py --fail-under filtro=1.0          # exit 3 sotto soglia
  .venv/bin/python eval/run.py --save out.json

Codici di uscita: 0 ok | 2 regressione (--compare) | 3 categoria sotto
--fail-under | 4 golden assente | 5 filter_violations > 0 sul sintetico.
"""

from __future__ import annotations

import json
import os
import statistics
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

DEFAULT_GOLDEN = Path(__file__).resolve().parent / "golden.jsonl"
SYNTHETIC_GOLDEN = Path(__file__).resolve().parent / "golden_synthetic.jsonl"


def golden_path(arg: str | None = None) -> Path:
    if arg:
        return Path(arg)
    env = os.environ.get("VIVAMEM_GOLDEN")
    return Path(env) if env else DEFAULT_GOLDEN


def load_golden(path: Path) -> list[dict]:
    out = []
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("//") and not line.startswith("#"):
            out.append(json.loads(line))
    return out


def _resolve_ids(mem, values: list) -> set[int]:
    out = set()
    for v in values or []:
        if isinstance(v, str) and v.startswith("@"):
            r = mem.con.execute("SELECT value FROM meta WHERE key=?",
                                (f"syn:{v[1:]}",)).fetchone()
            if r:
                out.add(int(r[0]))
        else:
            out.add(int(v))
    return out


def _violates(r, f: dict, since_ts) -> bool:
    if f.get("agent") and r.agent != f["agent"]:
        return True
    if f.get("kind") and r.kind != f["kind"]:
        return True
    if f.get("session_id") and r.session_id != f["session_id"]:
        return True
    if since_ts and r.ts < since_ts:
        return True
    return False


def _eval_case(mem, c: dict, k: int) -> dict:
    t0 = time.time()
    cat = c["cat"]
    f = c.get("filters") or {}
    row = {"id": c["id"], "cat": cat, "q": c.get("q", ""), "ok": None,
           "rank": None, "ids": [], "confidence": None, "coverage": None,
           "expected": [], "top_score": 0.0, "tokens_served": 0,
           "filter_violations": 0}
    if cat == "temporale" or c.get("graph"):
        g = c["graph"]
        now = time.time()
        at = now - g["as_of_valid_days_ago"] * 86400 if "as_of_valid_days_ago" in g else None
        kn = now - g["as_of_known_days_ago"] * 86400 if "as_of_known_days_ago" in g else None
        ent = mem.graph.get_entity(g["entity"], include_edges=True, at_time=at,
                                   known_at=kn)
        vals = [str(e["value"]) for e in (ent or {}).get("edges", [])
                if not g.get("slot") or e["slot"] == g["slot"]]
        ok = True
        if "expect_value" in g:
            ok = ok and any(_norm(v) == _norm(g["expect_value"]) for v in vals)
        if "expect_absent" in g:
            ok = ok and not any(_norm(v) == _norm(g["expect_absent"]) for v in vals)
        row.update(ok=ok, ids=vals, expected=[g.get("expect_value")])
    elif cat == "ttl" or c.get("facts"):
        fc = c["facts"]
        active = [str(x["object"]) for x in mem.get_facts(fc["subject"])]
        hist = [str(x["object"]) for x in mem.get_facts(fc["subject"],
                                                        include_history=True)]
        ok = True
        if "expect_absent_value" in fc:
            ok = ok and not any(_norm(v) == _norm(fc["expect_absent_value"]) for v in active)
        if "expect_in_history" in fc:
            ok = ok and any(_norm(v) == _norm(fc["expect_in_history"]) for v in hist)
        if "expect_value" in fc:
            ok = ok and any(_norm(v) == _norm(fc["expect_value"]) for v in active)
        row.update(ok=ok, ids=active, expected=[fc.get("expect_value")])
    else:
        since_days = f.get("since_days")
        res, conf, cov = mem.recall_with_confidence(
            c["q"], k=k, log=False, agent=f.get("agent"), kind=f.get("kind"),
            since_days=since_days, tier=f.get("tier", "curated"),
            session_id=f.get("session_id"))
        since_ts = time.time() - since_days * 86400 if since_days else None
        primary = [r for r in res if not r.context_of]
        ids = [r.id for r in primary]
        must = _resolve_ids(mem, c.get("must_any"))
        violations = sum(1 for r in primary if _violates(r, f, since_ts))
        # i vicini di contesto rispettano TUTTI i filtri di default (RCL-03)
        violations += sum(1 for r in res if r.context_of and _violates(r, f, since_ts))
        if cat == "astensione":
            # Il fallimento da temere non e' il silenzio, e' la sicurezza
            # inventata: il sistema deve SEGNALARE che il sostegno e' debole.
            ok = conf == "bassa"
            rank = None
        else:
            hit = [i for i in ids if i in must]
            ok = bool(hit) if must else None
            rank = ids.index(hit[0]) + 1 if hit else None
        if c.get("expect_absent_text"):
            absent = all(c["expect_absent_text"] not in r.content for r in res)
            ok = absent if ok is None else (ok and absent)
        row.update(ok=ok, rank=rank, ids=ids, confidence=conf, coverage=cov,
                   expected=sorted(must),
                   top_score=round(res[0].score, 5) if res else 0.0,
                   tokens_served=sum(r.est_tokens for r in res),
                   filter_violations=violations)
    row["ms"] = round((time.time() - t0) * 1000, 1)
    return row


def _norm(v) -> str:
    return " ".join(str(v).lower().split())


def run(db: str | None = None, k: int = 5, verbose: bool = True,
        golden: Path | None = None) -> dict:
    if db:
        os.environ["VIVAMEM_DB"] = db
    from core import VivaMem
    mem = VivaMem(db_path=db) if db else VivaMem()
    cases = load_golden(golden or golden_path())
    rows = [_eval_case(mem, c, k) for c in cases]
    scored = [r for r in rows if r["ok"] is not None]
    by_cat: dict[str, dict] = {}
    for r in scored:
        d = by_cat.setdefault(r["cat"], {"n": 0, "hit": 0, "ranks": []})
        d["n"] += 1
        if r["ok"]:
            d["hit"] += 1
            if r["rank"]:
                d["ranks"].append(r["rank"])
    for d in by_cat.values():
        d["hit_rate"] = round(d["hit"] / d["n"], 3)
        d["mean_rank"] = round(statistics.mean(d["ranks"]), 2) if d["ranks"] else None
    lat = sorted(r["ms"] for r in rows) or [0]
    toks = sorted(r["tokens_served"] for r in rows) or [0]
    summary = {
        "cases": len(rows), "scored": len(scored),
        "hit_rate_overall": round(sum(1 for r in scored if r["ok"]) / max(1, len(scored)), 3),
        "by_category": by_cat,
        "filter_violations": sum(r["filter_violations"] for r in rows),
        "latency_ms_p50": lat[len(lat) // 2],
        "latency_ms_p95": lat[min(len(lat) - 1, int(len(lat) * 0.95))],
        "tokens_p50": toks[len(toks) // 2],
        "tokens_p95": toks[min(len(toks) - 1, int(len(toks) * 0.95))],
        "false_weak": [r["id"] for r in rows
                       if r["cat"] not in ("astensione", "temporale", "ttl")
                       and r["confidence"] == "bassa"],
        "failures": [{"id": r["id"], "q": r["q"], "expected": r["expected"],
                      "got": r["ids"][:5], "conf": r["confidence"]}
                     for r in scored if not r["ok"]],
        "note": ("misura di CONTRATTO su corpus sintetico, non qualita' del "
                 "retrieval reale" if "synthetic" in str(golden or golden_path())
                 else "golden set privato"),
    }
    if verbose:
        print(json.dumps(summary, indent=1, ensure_ascii=False))
    return {"summary": summary, "rows": rows}


def compare(current: dict, baseline_path: str) -> dict:
    """Vincolo preso da HippoRAG 2: un cambiamento e' accettabile solo se NON
    peggiora le domande semplici mentre migliora quelle complesse."""
    base = json.loads(Path(baseline_path).read_text())["summary"]
    cur = current["summary"]
    verdict, deltas = "ok", {}
    for cat, d in cur["by_category"].items():
        b = base["by_category"].get(cat)
        if not b:
            continue
        delta = round(d["hit_rate"] - b["hit_rate"], 3)
        deltas[cat] = delta
        if delta < -0.05:
            verdict = "regressione"
    return {"verdict": verdict, "deltas": deltas,
            "overall": round(cur["hit_rate_overall"] - base["hit_rate_overall"], 3)}


def _arg(flag: str, default=None):
    return sys.argv[sys.argv.index(flag) + 1] if flag in sys.argv else default


if __name__ == "__main__":
    db = _arg("--db")
    k = int(_arg("--k", 5))
    gp = golden_path(_arg("--golden"))
    if not gp.exists():
        print(f"golden set assente: {gp}\n"
              f"Il golden set privato non sta nel repo e non va ricostruito. Per la "
              f"misura di contratto usa il corpus sintetico:\n"
              f"  python eval/synthetic_corpus.py --db /tmp/syn.db && "
              f"python eval/run.py --golden {SYNTHETIC_GOLDEN} --db /tmp/syn.db",
              file=sys.stderr)
        sys.exit(4)
    out = run(db, k, golden=gp)
    rc = 0
    if "--save" in sys.argv:
        dest = _arg("--save")
        Path(dest).write_text(json.dumps(out, indent=1, ensure_ascii=False))
        print(f"\nsalvato in {dest}")
    if "--compare" in sys.argv:
        cmp_ = compare(out, _arg("--compare"))
        print(json.dumps(cmp_, indent=1))
        if cmp_["verdict"] == "regressione":
            rc = 2
    for i, a in enumerate(sys.argv):
        if a == "--fail-under" and i + 1 < len(sys.argv):
            cat, rate = sys.argv[i + 1].split("=", 1)
            got = out["summary"]["by_category"].get(cat, {}).get("hit_rate")
            if got is None or got < float(rate):
                print(f"categoria {cat}: hit_rate {got} < soglia {rate}", file=sys.stderr)
                rc = 3
    if gp.resolve() == SYNTHETIC_GOLDEN.resolve() and out["summary"]["filter_violations"]:
        print(f"filter_violations={out['summary']['filter_violations']} sul "
              f"corpus sintetico: il contratto dei filtri e' rotto", file=sys.stderr)
        rc = rc or 5
    sys.exit(rc)
