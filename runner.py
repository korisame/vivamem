"""
runner.py - esecuzione di prompt su CLI ad ABBONAMENTO (mai API a pagamento).

Usato dal ciclo notturno. Tre correzioni sostanziali rispetto alla v2, tutte
misurate sul comportamento reale del cron:

1. TIMEOUT CHE NON SCADEVA. subprocess.run con timeout=180 ha prodotto notti
   da 4.303 secondi: i processi MCP figli ereditano le pipe stdout/stderr, e
   subprocess.run aspetta la CHIUSURA delle pipe, non la morte del figlio.
   Ora: start_new_session (gruppo di processi separato), output su file
   temporaneo invece che su pipe, e alla scadenza killpg dell'intero gruppo.

2. PROBE FINTO. probe() era shutil.which: codex passava il controllo e poi
   falliva con rc=127 perche' node non e' nel PATH del cron. 28 notti su 48
   chiuse in skipped_no_runner senza che nessuno lo sapesse. Ora il probe e'
   una chiamata REALE end-to-end con timeout corto, con esito in cache su file
   condiviso fra processi.

3. MODELLI NON VERIFICATI. I default qui sotto sono marcati UNVERIFIED: nessuno
   in questa riparazione ha potuto controllare quali id accettano le CLI
   installate (audit 2026-09-06, PKG-04). Si sovrascrivono da
   ~/.vivamem/runner.toml (o VIVAMEM_RUNNER_CONFIG) SENZA toccare il codice, e
   la docstring della v3 che lo prometteva ora corrisponde al codice:

     preferred = "claude-cli"       # oppure "codex-cli"
     timeout_s = 300
     probe_timeout_s = 20
     [claude]
     cheap = "..."
     frontier = "..."
     [codex]
     cheap = "..."
     frontier = "..."

   get_runner().describe() (o runner.describe()) stampa la configurazione
   EFFETTIVA, con l'origine di ogni valore (default|toml).

4. TELEMETRIA (PKG-05): ogni probe e ogni run inserisce una riga in
   runner_log quando il chiamante passa un VivaMem (`mem=`). memory_health()
   la espone come `runner`.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import signal
import subprocess
import tempfile
import time
from pathlib import Path

import archive_io as _archive_io

TIMEOUT_DEFAULT = 300
PROBE_TIMEOUT = 20
PROBE_CACHE = Path(os.environ.get(
    "VIVAMEM_PROBE_CACHE", str(Path.home() / ".vivamem" / "runner_probe.json")))
PROBE_TTL_S = 3600
CONFIG_PATH = Path(os.environ.get(
    "VIVAMEM_RUNNER_CONFIG", str(Path.home() / ".vivamem" / "runner.toml")))

# UNVERIFIED: id di modello NON controllati contro le CLI installate in questa
# riparazione. Sovrascrivere da runner.toml; vedi describe().
DEFAULTS_UNVERIFIED = {
    "preferred": None,
    "timeout_s": TIMEOUT_DEFAULT,
    "probe_timeout_s": PROBE_TIMEOUT,
    "claude": {"cheap": "claude-haiku-4-5-20251001", "frontier": "claude-opus-5"},
    "codex": {"cheap": "gpt-5-mini", "frontier": "gpt-5.2"},
}

# compatibilita' con i nomi v3
CHEAP_CLAUDE = DEFAULTS_UNVERIFIED["claude"]["cheap"]
FRONTIER_CLAUDE = DEFAULTS_UNVERIFIED["claude"]["frontier"]
CHEAP_CODEX = DEFAULTS_UNVERIFIED["codex"]["cheap"]
FRONTIER_CODEX = DEFAULTS_UNVERIFIED["codex"]["frontier"]


class RunnerError(RuntimeError):
    pass


# Limiti dei timeout (secondi interi): sotto 1 non ha senso, e il tetto di 3600s
# resta strettamente inferiore a STALE_CLAIM_S (7200s) in sleep.py.
TIMEOUT_MIN_S = 1
TIMEOUT_MAX_S = 3600
RUNNER_NAMES = ("claude-cli", "codex-cli")
KNOWN_KEYS = ("preferred", "timeout_s", "probe_timeout_s", "claude", "codex")

_FALLBACK_SECRET_RE = re.compile(
    r"(?i)(sk-[A-Za-z0-9_\-]{16,}|ghp_[A-Za-z0-9]{20,}|"
    r"github_pat_[A-Za-z0-9_]{20,}|xox[baprs]-[A-Za-z0-9\-]{10,}|"
    r"AKIA[0-9A-Z]{16}|IT\d{2}[A-Z]\d{10}[A-Za-z0-9]{12}|"
    r"(?:password|passwd|api[_\- ]?key|secret|bearer)\s*[:=]\s*\S{6,})"
)


def _redact_text(text: str) -> str:
    """Redige eventuali segreti in stderr/errori prima di salvarli o sollevarli."""
    if not text:
        return ""
    try:
        from core import redact as _redact
        cleaned, _ = _redact(text)
        return cleaned
    except Exception:
        return _FALLBACK_SECRET_RE.sub("[REDATTO]", text)


def _empty_config(path: Path) -> dict:
    return {
        "preferred": DEFAULTS_UNVERIFIED["preferred"],
        "timeout_s": DEFAULTS_UNVERIFIED["timeout_s"],
        "probe_timeout_s": DEFAULTS_UNVERIFIED["probe_timeout_s"],
        "claude": dict(DEFAULTS_UNVERIFIED["claude"]),
        "codex": dict(DEFAULTS_UNVERIFIED["codex"]),
        "_origin": {"preferred": "default", "timeout_s": "default",
                    "probe_timeout_s": "default",
                    "claude.cheap": "default", "claude.frontier": "default",
                    "codex.cheap": "default", "codex.frontier": "default"},
        "_config_path": str(path), "_config_loaded": False, "_config_error": None,
        "_config_errors": [], "_config_warnings": [], "_validated": True,
    }


def coerce_timeout(field: str, value, default: int) -> tuple[int, str | None]:
    """Un timeout valido e' un numero (int, o float intero) fra TIMEOUT_MIN_S
    e TIMEOUT_MAX_S. Stringhe ("5m", "300"), booleani, liste, tabelle e
    fuori-range tornano il default con la ragione: mai un'eccezione, perche'
    questo valore viene letto anche dallo strumento di diagnosi."""
    if isinstance(value, bool):
        return default, f"{field}={value!r}: booleano, serve un intero in secondi"
    if isinstance(value, float):
        if value != value or value in (float("inf"), float("-inf")) or not value.is_integer():
            return default, f"{field}={value!r}: serve un intero in secondi"
        value = int(value)
    if not isinstance(value, int):
        return default, (f"{field}={value!r}: tipo {type(value).__name__}, serve un "
                         f"intero in secondi senza virgolette (es. {field} = {default})")
    if value < TIMEOUT_MIN_S or value > TIMEOUT_MAX_S:
        return default, (f"{field}={value}: fuori dall'intervallo "
                         f"{TIMEOUT_MIN_S}..{TIMEOUT_MAX_S} secondi")
    return value, None


def validate_config(raw: dict | None) -> dict:
    """Confine di validazione (PKG-04, round 3). Prende un dict qualsiasi (da
    load_config o passato a mano) e restituisce una configurazione in cui
    OGNI campo ha il tipo giusto. I valori non validi vanno a default e
    finiscono in `_config_errors` (lista strutturata) e `_config_error`
    (riassunto): visibili in describe() e memory_health(), mai un crash."""
    raw = dict(raw or {})
    if raw.get("_validated"):
        return raw
    cfg = _empty_config(Path(raw.get("_config_path") or CONFIG_PATH))
    cfg["_config_loaded"] = bool(raw.get("_config_loaded"))
    cfg["_config_error"] = raw.get("_config_error")
    errors: list[dict] = list(raw.get("_config_errors") or [])
    warnings: list[str] = list(raw.get("_config_warnings") or [])
    origin_in = raw.get("_origin") or {}
    # un dict costruito a mano (test, chiamanti diretti) non viene dal toml
    origin_default = raw.get("_origin_default", "explicit")

    def bad(field, value, reason, fallback):
        if not reason.startswith(field):
            reason = f"{field}={value!r}: {reason}"
        errors.append({"field": field, "value": repr(value)[:80],
                       "reason": reason, "fallback": fallback})

    for k in ("timeout_s", "probe_timeout_s"):
        if k in raw and raw[k] is not None:
            v, err = coerce_timeout(k, raw[k], DEFAULTS_UNVERIFIED[k])
            cfg[k] = v
            if err:
                bad(k, raw[k], err, DEFAULTS_UNVERIFIED[k])
                cfg["_origin"][k] = "default"
            else:
                cfg["_origin"][k] = origin_in.get(k, origin_default)
    if "preferred" in raw and raw["preferred"] is not None:
        pv = raw["preferred"]
        if isinstance(pv, str) and pv.strip() in RUNNER_NAMES:
            cfg["preferred"] = pv.strip()
            cfg["_origin"]["preferred"] = origin_in.get("preferred", origin_default)
        elif isinstance(pv, str) and not pv.strip():
            cfg["preferred"] = None
        else:
            bad("preferred", pv, f"deve essere uno di {'|'.join(RUNNER_NAMES)}", None)
    for fam in ("claude", "codex"):
        sec = raw.get(fam)
        if sec is None:
            continue
        if not isinstance(sec, dict):
            bad(fam, sec, f"[{fam}] deve essere una tabella con cheap/frontier",
                "default")
            continue
        for tier in ("cheap", "frontier"):
            if tier not in sec or sec[tier] is None:
                continue
            mv = sec[tier]
            if isinstance(mv, str) and mv.strip():
                cfg[fam][tier] = mv.strip()
                cfg["_origin"][f"{fam}.{tier}"] = origin_in.get(f"{fam}.{tier}", origin_default)
            else:
                bad(f"{fam}.{tier}", mv, "deve essere una stringa non vuota (id modello)",
                    DEFAULTS_UNVERIFIED[fam][tier])
        for extra in sec:
            if extra not in ("cheap", "frontier"):
                warnings.append(f"[{fam}].{extra}: chiave sconosciuta, ignorata")
    for extra in raw:
        if not extra.startswith("_") and extra not in KNOWN_KEYS:
            warnings.append(f"{extra}: chiave sconosciuta, ignorata "
                            f"(chiavi valide: {', '.join(KNOWN_KEYS)})")
    cfg["_config_errors"] = errors
    cfg["_config_warnings"] = warnings
    if errors:
        summary = "; ".join(e["reason"] for e in errors)
        cfg["_config_error"] = (f"{cfg['_config_error']}; {summary}"
                                if cfg["_config_error"] else summary)
    return cfg


def load_config(path: Path | str | None = None) -> dict:
    """Default UNVERIFIED + override da runner.toml. Ogni valore porta la sua
    origine, cosi' describe() non deve indovinare. TOML malformato E valori
    di tipo sbagliato (timeout_s = "5m") degradano a default con l'errore in
    `_config_error`/`_config_errors`: nessuno dei due fa cadere il runner, il
    diagnostico o il ciclo notturno (C7)."""
    p = Path(path) if path is not None else CONFIG_PATH
    cfg = _empty_config(p)
    if not p.exists():
        return cfg
    try:
        import tomllib
        with open(p, "rb") as f:
            user = tomllib.load(f)
    except Exception as e:
        cfg["_config_error"] = f"{type(e).__name__}: {e}"
        cfg["_config_errors"] = [{"field": "(file)", "value": str(p),
                                  "reason": cfg["_config_error"], "fallback": "default"}]
        return cfg
    if not isinstance(user, dict):
        user = {}
    raw = {k: user[k] for k in user}
    raw["_config_path"] = str(p)
    raw["_config_loaded"] = True
    raw["_origin_default"] = "toml"
    return validate_config(raw)


def _extra_path() -> str:
    """Il cron parte con un PATH minimo e node non c'e': senza questo, codex
    supera il probe e muore con rc=127 al primo uso reale."""
    extra = [str(Path.home() / ".local/bin"), str(Path.home() / ".npm-global/bin"),
             "/opt/homebrew/bin", "/usr/local/bin"]
    nvm = Path.home() / ".nvm" / "versions" / "node"
    if nvm.exists():
        vers = sorted(nvm.iterdir(), reverse=True)
        if vers:
            extra.insert(0, str(vers[0] / "bin"))
    cur = os.environ.get("PATH", "")
    return ":".join([p for p in extra if p not in cur] + [cur])


def _run_capped_ex(cmd: list[str], prompt: str, timeout: int, name: str) -> dict:
    """Esecuzione con timeout che scade DAVVERO.

    L'output va su file temporanei: con le pipe, un figlio che sopravvive tiene
    aperto il descrittore e communicate() resta bloccata anche dopo la morte
    del padre. start_new_session mette il processo in un gruppo suo, cosi'
    killpg non tocca i server MCP legittimi della sessione corrente.

    Restituisce {stdout, stderr, rc, duration_s, timed_out}. Il chiamante
    decide se sollevare: cosi' la telemetria vede anche i fallimenti.
    """
    env = dict(os.environ)
    env["PATH"] = _extra_path()
    env["VIVAMEM_INTERNAL"] = "1"   # gli hook di quella sessione non scrivono
    t0 = time.time()
    timed_out = False
    with tempfile.TemporaryFile() as out, tempfile.TemporaryFile() as err:
        p = subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=out, stderr=err,
                             env=env, start_new_session=True, text=True)
        try:
            p.communicate(input=prompt, timeout=timeout)
        except subprocess.TimeoutExpired:
            timed_out = True
            try:
                os.killpg(os.getpgid(p.pid), signal.SIGTERM)
                time.sleep(2)
                if p.poll() is None:
                    os.killpg(os.getpgid(p.pid), signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                pass
            try:
                p.communicate(timeout=10)
            except Exception:
                pass
        out.seek(0); err.seek(0)
        stdout = out.read().decode("utf-8", "replace")
        stderr = err.read().decode("utf-8", "replace")
    return {"stdout": stdout.strip(), "stderr": stderr, "rc": p.returncode,
            "duration_s": round(time.time() - t0, 3), "timed_out": timed_out}


def _run_capped(cmd: list[str], prompt: str, timeout: int, name: str) -> str:
    r = _run_capped_ex(cmd, prompt, timeout, name)
    if r["timed_out"]:
        raise RunnerError(f"{name}: timeout {timeout}s (gruppo terminato)")
    if r["rc"] != 0:
        raise RunnerError(f"{name}: rc={r['rc']}: {_redact_text(r['stderr'])[:300]}")
    return r["stdout"]


def _log(mem, runner: str, model: str | None, purpose: str, r: dict,
         prompt_chars: int, error: str | None) -> None:
    """PKG-05: una riga per invocazione. Mai un'eccezione verso il chiamante."""
    if mem is None:
        return
    try:
        now = time.time()
        safe_err = _redact_text(error)[:500] if error is not None else None
        with mem.write():
            mem.con.execute(
                "INSERT INTO runner_log (ts, created_at, runner, model, purpose, rc, "
                "duration_s, prompt_chars, output_chars, error) "
                "VALUES (?,?,?,?,?,?,?,?,?,?)",
                (now, now, runner, model, purpose,
                 None if r.get("timed_out") else r.get("rc"),
                 r.get("duration_s"), prompt_chars, len(r.get("stdout") or ""),
                 safe_err))
    except Exception:
        pass


def probe_cache_age_s() -> float | None:
    """Eta' in secondi della voce di probe piu' recente, per health()."""
    try:
        cache = json.loads(PROBE_CACHE.read_text())
        ts = max((v.get("ts", 0) for v in cache.values()), default=None)
        return round(time.time() - ts, 1) if ts else None
    except Exception:
        return None


class _Base:
    name = "base"
    binary = ""
    family = ""

    def __init__(self, config: dict | None = None):
        # Ogni configurazione passa dal confine di validazione: un dict
        # costruito a mano con timeout_s="5m" degrada a default esattamente
        # come il toml, e la costruzione del runner non solleva mai.
        self.cfg = validate_config(config) if config else load_config()
        fam = self.cfg.get(self.family, {})
        self.cheap = fam.get("cheap")
        self.frontier = fam.get("frontier")
        self.timeout_s, _ = coerce_timeout("timeout_s", self.cfg.get("timeout_s"),
                                           TIMEOUT_DEFAULT)
        self.probe_timeout_s, _ = coerce_timeout(
            "probe_timeout_s", self.cfg.get("probe_timeout_s"), PROBE_TIMEOUT)

    def _cmd(self, model: str) -> list[str]:
        raise NotImplementedError

    def describe(self) -> dict:
        o = self.cfg.get("_origin", {})
        return {"name": self.name, "binary": self.binary,
                "binary_found": bool(shutil.which(self.binary, path=_extra_path())),
                "cheap": {"model": self.cheap,
                          "origin": o.get(f"{self.family}.cheap", "default"),
                          "verified": o.get(f"{self.family}.cheap") == "toml"},
                "frontier": {"model": self.frontier,
                             "origin": o.get(f"{self.family}.frontier", "default"),
                             "verified": o.get(f"{self.family}.frontier") == "toml"},
                "timeout_s": self.timeout_s, "probe_timeout_s": self.probe_timeout_s,
                "config_path": self.cfg.get("_config_path"),
                "config_loaded": self.cfg.get("_config_loaded"),
                "config_error": self.cfg.get("_config_error"),
                "config_errors": list(self.cfg.get("_config_errors") or []),
                "config_warnings": list(self.cfg.get("_config_warnings") or []),
                "note": "i modelli con origin=default sono UNVERIFIED"}

    def probe(self, mem=None) -> bool:
        """Chiamata reale, non presenza del binario. Esito in cache su file
        per non pagare il costo a ogni invocazione."""
        if not shutil.which(self.binary, path=_extra_path()):
            return False
        cache = {}
        try:
            cache = json.loads(PROBE_CACHE.read_text())
        except Exception:
            pass
        hit = cache.get(self.name)
        if hit and time.time() - hit.get("ts", 0) < PROBE_TTL_S:
            return bool(hit.get("ok"))
        prompt = "Rispondi solo: ok"
        try:
            r = _run_capped_ex(self._cmd(self.cheap), prompt, self.probe_timeout_s,
                               self.name)
            ok = (not r["timed_out"]) and r["rc"] == 0 and bool(r["stdout"].strip())
            err = None if ok else (
                "timeout" if r["timed_out"]
                else f"rc={r['rc']}: {_redact_text(r['stderr'])[:300]}")
        except Exception as e:
            ok, r, err = False, {"rc": None, "duration_s": None, "stdout": ""}, str(e)
        _log(mem, self.name, self.cheap, "probe", r, len(prompt), err)
        cache[self.name] = {"ok": ok, "ts": time.time()}
        try:
            _archive_io.write_atomic_json(PROBE_CACHE, cache, mode=0o600)
        except Exception:
            pass
        return ok

    def run(self, prompt: str, tier: str = "cheap",
            timeout: int | None = None, model: str | None = None,
            mem=None) -> str:
        model = model or (self.cheap if tier == "cheap" else self.frontier)
        timeout, _ = coerce_timeout("timeout", timeout, self.timeout_s)
        r = _run_capped_ex(self._cmd(model), prompt, timeout, self.name)
        err = None
        if r["timed_out"]:
            err = f"timeout {timeout}s (gruppo terminato)"
        elif r["rc"] != 0:
            err = f"rc={r['rc']}: {_redact_text(r['stderr'])[:300]}"
        _log(mem, self.name, model, "phase2", r, len(prompt), err)
        if err:
            raise RunnerError(f"{self.name}: {err}")
        return r["stdout"]


class ClaudeCLI(_Base):
    name = "claude-cli"
    binary = "claude"
    family = "claude"

    def _cmd(self, model: str) -> list[str]:
        return [
            "claude", "-p", "--model", model, "--output-format", "text",
            "--tools", "", "--strict-mcp-config",
        ]


class CodexCLI(_Base):
    name = "codex-cli"
    binary = "codex"
    family = "codex"

    def _cmd(self, model: str) -> list[str]:
        return [
            "codex", "exec", "--model", model, "--skip-git-repo-check",
            "-s", "read-only", "-",
        ]


def describe(config: dict | None = None) -> dict:
    """Configurazione EFFETTIVA. Non solleva mai: e' lo strumento con cui
    l'operatore scopre PERCHE' il cron fallisce, quindi deve funzionare anche
    (soprattutto) con un runner.toml sbagliato."""
    cfg = validate_config(config) if config else load_config()
    return {"preferred": cfg.get("preferred"),
            "preferred_origin": cfg.get("_origin", {}).get("preferred"),
            "config_path": cfg.get("_config_path"),
            "config_loaded": cfg.get("_config_loaded"),
            "config_error": cfg.get("_config_error"),
            "config_errors": list(cfg.get("_config_errors") or []),
            "config_warnings": list(cfg.get("_config_warnings") or []),
            "runners": [ClaudeCLI(cfg).describe(), CodexCLI(cfg).describe()],
            "probe_cache": str(PROBE_CACHE),
            "probe_cache_age_s": probe_cache_age_s()}


def config_status(config: dict | None = None) -> dict:
    """Riassunto leggero per memory_health(): legge e valida il toml, nessun
    probe, nessuna CLI, nessun accesso alla rete."""
    cfg = validate_config(config) if config else load_config()
    return {"path": cfg.get("_config_path"), "loaded": cfg.get("_config_loaded"),
            "error": cfg.get("_config_error"),
            "errors": list(cfg.get("_config_errors") or []),
            "warnings": list(cfg.get("_config_warnings") or []),
            "timeout_s": cfg.get("timeout_s"),
            "probe_timeout_s": cfg.get("probe_timeout_s"),
            "preferred": cfg.get("preferred")}


def get_runner(preferred: str | None = None, mem=None, config: dict | None = None):
    """Primo runner sano. Nessun failover elaborato: il router multi-modello
    e' stato cancellato in v3 perche' in 48 notti non ha instradato niente e il
    suo probe dichiarava sano un runner che falliva con rc=127."""
    cfg = validate_config(config) if config else load_config()
    pool = [ClaudeCLI(cfg), CodexCLI(cfg)]
    preferred = preferred or cfg.get("preferred")
    if preferred:
        pool.sort(key=lambda r: r.name != preferred)
    for r in pool:
        if r.probe(mem=mem):
            return r
    return None


if __name__ == "__main__":
    print(json.dumps(describe(), indent=1, ensure_ascii=False))
