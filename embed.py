"""
embed.py - quarto ramo del retrieval: similarita' semantica locale.

Perche' serve, misurato e non ipotizzato. Sul golden set reale il retrieval
lessicale sbaglia esattamente dove la domanda e la risposta non condividono
parole: 'chi si occupa dei clienti EMEA' contro un episodio che dice
'clienti EMEA vanno a Maria'; 'in che lingua scrivo a Luca' contro
'Luca parla tedesco'. Lo stemmer copre la morfologia, non il significato.

Perche' e' OPZIONALE e spento finche' non serve. Aggiungere un buon segnale a
una fusione rotta su un corpus sporco significa non capire piu' cosa ha
migliorato cosa: prima tiering, RRF sano e header contestuale, poi questo. Se
`model2vec` o `sqlite-vec` mancano, il modulo si disattiva da solo e VivaMem
funziona esattamente come prima.

Scelte tecniche:
  - embedding STATICI (model2vec): niente torch, niente GPU, niente server.
    Una moltiplicazione di matrici in numpy, ~20 ms per lotto di frasi.
  - sqlite-vec 0.1.9 pinnato, non la serie alpha: dichiara breaking change
    sul formato di storage.
  - forza bruta, nessun indice ANN: dopo il tiering il corpus curato sta sotto
    i 3.000 episodi. Un indice ANN aggiungerebbe staleness, rebuild e recall
    imperfetto per risolvere un problema di scala che non c'e'.
  - solo tier='curated': i dump non si embeddano.
  - colonna embed_model accanto a ogni vettore, cosi' un cambio di modello dice
    esattamente cosa reindicizzare.
  - l'indicizzazione avviene nel ciclo notturno, mai nel percorso di scrittura
    interattivo.

Audit 2026-09-06 (SEM-01..06):
  - indice a CHUNK: ogni episodio curato produce fino a MAX_CHUNKS pezzi da
    MAX_CHARS, ciascuno con l'header contestuale. Prima si embeddavano solo i
    primi 2000 caratteri e il resto del testo non poteva influenzare il ramo.
  - la ricerca fa KNN sui chunk e collassa per episodio (distanza minima).
  - gli errori NON diventano piu' risultati vuoti in silenzio: si contano in
    _STATUS e recall_log.branches.semantic_error li dichiara.
  - stats()/readiness() dicono quanto l'indice e' fresco e SE il modello e'
    in cache, senza mai caricarlo ne' toccare la rete.
  - VIVAMEM_EMBED_FAKE=1: encoder di prova deterministico (hash dei token)
    per testare schema, chunking e contatori senza modello. Lo storage resta
    sqlite-vec se e' installato (stessi SQL della produzione), altrimenti una
    tabella normale con coseno in Python. Non e' un ramo semantico vero e non
    va mai acceso in produzione.

Gate del parent (PARENT-REVIEW-GATES.md, 2026-09-06), round 2:

  GATE 1 - tabelle ADDITIVE. Tredici processi MCP vivi eseguono il codice
  v3, che legge e scrive `episode_vec` (vec0, episode_id PRIMARY KEY) ed
  `episode_vec_meta` (episode_id PRIMARY KEY). Questo modulo NON le tocca:
  niente DROP, niente DELETE, niente ALTER, niente VACUUM. L'indice a chunk
  vive in DUE TABELLE NUOVE, `episode_chunk_vec` ed `episode_chunk_meta`,
  create con IF NOT EXISTS alla prima enable(). I client vecchi continuano
  a usare il loro indice fino al riavvio; `SELECT episode_id FROM
  episode_vec` resta valido, con le righe originali, e le loro scritture
  continuano a riuscire. Nessuna migrazione live: la 006 non nomina queste
  tabelle. La coppia vecchia si rimuove SOLO a mano, quando l'ultimo client
  v3 e' spento (RUNBOOK, "Ramo semantico").

  GATE 2 - attivazione esplicita. Il modello (potion-multilingual-128M) e'
  costato, misurato dal parent sul Mac da 16 GiB: ~943 MiB di RSS stabile
  dopo GC e 1,4-1,7 GiB di picco PER PROCESSO. Tredici worker non possono
  caricarlo ciascuno. Quindi:
    - health(), stats(), readiness(), model_cache_info() e status() non
      caricano MAI il modello, non importano nemmeno model2vec/numpy
      (controllo con importlib.util.find_spec) e non toccano la rete;
    - encode() e' consentita SOLO se il processo ha scelto di farlo:
      VIVAMEM_EMBED_ENCODE=1 nell'ambiente di QUEL processo, oppure
      activate() chiamata dalla CLI dell'operatore (`embed.py --index`,
      `sleep.py --index-semantic`). Default: spento. Un recall in un worker
      senza opt-in salta il ramo e lo dichiara nel recall_log
      (branches.semantic_off); index_missing restituisce status='disabled';
    - nessun processo attiva gli altri, nessuna cache globale viene
      pre-popolata: la scelta e' per processo e reversibile.
  readiness() distingue: installed (dipendenze), model_cached (snapshot sul
  disco), enabled (opt-in in questo processo), indexed/fresh (indice nuovo
  popolato e senza arretrati), model_loaded (fatto, non intenzione) e la
  nota di attivazione sicura con la baseline di memoria del parent. Quei
  numeri sono una misura di runtime, non una garanzia.

Cache del modello. Il modello sta nella cache huggingface (HF_HOME, default
~/.cache/huggingface). Questo modulo NON scarica nulla (HF_HUB_OFFLINE=1): se
la cache manca, il ramo resta spento e readiness() lo dice. Procedura in
RUNBOOK.md, sezione "Ramo semantico".

CLI:
  .venv/bin/python embed.py --status         # stato, freschezza, cache (mai il modello)
  .venv/bin/python embed.py --readiness      # checklist, exit 0/1 (mai il modello)
  .venv/bin/python embed.py --index          # attiva QUESTO processo e indicizza cio' che manca
  .venv/bin/python embed.py --reindex        # idem, ricalcola tutto (solo tabelle nuove)
"""

from __future__ import annotations

import base64
import hashlib
import importlib.util
import json
import math
import os
import socket
import struct
import sys
import time
from pathlib import Path

MODEL_NAME = os.environ.get("VIVAMEM_EMBED_MODEL",
                            "minishlab/potion-multilingual-128M")
DIM = int(os.environ.get("VIVAMEM_EMBED_DIM", "256"))
BATCH = 256
MAX_CHARS = 2000   # per chunk: oltre, il vettore diventa una media di troppe cose
MAX_CHUNKS = 10    # per episodio
FAKE = os.environ.get("VIVAMEM_EMBED_FAKE", "").strip() == "1"

# Variabile di opt-in per processo (GATE 2). Letta a ogni chiamata, cosi' un
# test puo' accenderla e spegnerla, e cosi' un processo non eredita mai la
# decisione di un altro.
ENCODE_ENV = "VIVAMEM_EMBED_ENCODE"
SOCKET_ENV = "VIVAMEM_EMBED_SOCKET"
DEFAULT_SOCKET = str(Path.home() / ".vivamem" / "embed.sock")
MAX_EMBED_RESPONSE_BYTES = 16 * 1024 * 1024

# Tabelle. La coppia VECCHIA e' quella del codice v3 ancora in esecuzione nei
# client vivi: questo modulo la legge solo per descriverla in stats(). La
# coppia NUOVA e' l'indice a chunk. I nomi sono diversi apposta.
OLD_VEC_TABLE = "episode_vec"
OLD_META_TABLE = "episode_vec_meta"
VEC_TABLE = "episode_chunk_vec"
META_TABLE = "episode_chunk_meta"

# Baseline di memoria per processo misurata dal parent (2026-09-06, Mac 16 GiB,
# un processo di encode con potion-multilingual-128M). E' una misura di
# runtime su quella macchina, non una garanzia: va rimisurata dove si deploya.
MEMORY_BASELINE = {
    "model": "minishlab/potion-multilingual-128M",
    "steady_rss_mib": 943,
    "peak_rss_mib": [1447, 1671],
    "measured_on": "2026-09-06, Mac 16 GiB, parent",
    "note": "baseline di runtime per processo, non una garanzia; 13 worker "
            "che caricano ciascuno il modello non stanno in 16 GiB",
}

# Modalita' offline: il modello e' gia' in cache locale e un recall non deve
# MAI dipendere dalla rete. Senza questo, ogni caricamento faceva una chiamata
# HTTP a huggingface: latenza imprevedibile e un punto di rottura in piu'.
os.environ.setdefault("HF_HUB_OFFLINE", "1")
os.environ.setdefault("TRANSFORMERS_OFFLINE", "1")
os.environ.setdefault("HF_HUB_DISABLE_TELEMETRY", "1")

_MODEL = None
_ACTIVATED: str | None = None     # motivo dell'attivazione esplicita in-process
_STATUS: dict = {"available": None, "reason": "", "errors": 0,
                 "last_error": None, "last_search_failed": False,
                 "last_index_at": None, "last_skip": None}
_STATUS_KEY: tuple | None = None
_DAEMON_HEALTH_CACHE: dict[str, tuple[float, bool, dict | str]] = {}
_LAST_DISTANCES: dict[int, float] = {}


# ------------------------------------------------------ shared Rust daemon

def _socket_path() -> str | None:
    s = os.environ.get(SOCKET_ENV, "").strip()
    return s or None


def _daemon_request(sock_path: str, payload: dict, timeout: float = 15.0) -> dict:
    raw_req = (json.dumps(payload, separators=(",", ":")) + "\n").encode("utf-8")
    deadline = time.monotonic() + max(0.05, float(timeout))
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
        s.settimeout(max(0.05, deadline - time.monotonic()))
        s.connect(sock_path)
        rem = deadline - time.monotonic()
        if rem <= 0:
            raise TimeoutError(f"timeout vivamem-embed dopo {timeout:.1f}s")
        s.settimeout(max(0.05, rem))
        s.sendall(raw_req)
        buf = bytearray()
        while True:
            rem = deadline - time.monotonic()
            if rem <= 0:
                raise TimeoutError(f"timeout risposta vivamem-embed dopo {timeout:.1f}s")
            s.settimeout(max(0.05, rem))
            chunk = s.recv(65536)
            if not chunk:
                break
            nl = chunk.find(b"\n")
            if nl >= 0:
                buf.extend(chunk[:nl])
                if len(buf) > MAX_EMBED_RESPONSE_BYTES:
                    raise RuntimeError(
                        f"risposta vivamem-embed supera limite {MAX_EMBED_RESPONSE_BYTES} byte"
                    )
                break
            buf.extend(chunk)
            if len(buf) > MAX_EMBED_RESPONSE_BYTES:
                raise RuntimeError(
                    f"risposta vivamem-embed supera limite {MAX_EMBED_RESPONSE_BYTES} byte"
                )
    if not buf:
        raise RuntimeError("risposta vuota dal daemon vivamem-embed")
    resp = json.loads(buf.decode("utf-8"))
    if not resp.get("ok"):
        raise RuntimeError(resp.get("error", "errore sconosciuto da vivamem-embed"))
    return resp


def _daemon_health(sock_path: str, ttl: float = 30.0) -> tuple[bool, dict | str]:
    now = time.monotonic()
    hit = _DAEMON_HEALTH_CACHE.get(sock_path)
    if hit and (now - hit[0]) < ttl:
        return hit[1], hit[2]
    try:
        if not Path(sock_path).exists():
            res: tuple[bool, dict | str] = (False, f"socket assente: {sock_path}")
        else:
            resp = _daemon_request(sock_path, {"op": "health"}, timeout=2.0)
            res = (True, resp)
    except Exception as e:
        res = (False, f"{type(e).__name__}: {e}")
    _DAEMON_HEALTH_CACHE[sock_path] = (now, res[0], res[1])
    return res[0], res[1]


def _daemon_encode(sock_path: str, texts: list[str], dim: int = DIM) -> list[tuple[float, ...]]:
    out: list[tuple[float, ...]] = []
    if not texts:
        return out
    try:
        for i in range(0, len(texts), 64):
            batch = texts[i:i + 64]
            resp = _daemon_request(
                sock_path,
                {"op": "encode", "texts": batch, "max_length": 512, "dim": dim},
                timeout=30.0)
            raw = base64.b64decode(resp["vectors_b64"])
            rdim = int(resp.get("dim", dim))
            need = len(batch) * rdim * 4
            if len(raw) != need:
                raise RuntimeError(
                    f"dimensione payload inattesa: attesi {need}B, ricevuti {len(raw)}B")
            fmt = f"<{rdim}f"
            stride = rdim * 4
            for k in range(len(batch)):
                out.append(struct.unpack_from(fmt, raw, k * stride))
        return out
    except Exception:
        _DAEMON_HEALTH_CACHE.pop(sock_path, None)
        raise


def score_bulk_socket(texts: list[str]) -> tuple[list[float], list[list[str]]] | None:
    """Punteggio di densita' informativa per dump raw tramite vivamem-embed;
    restituisce None se il socket non e' disponibile (fallback Python)."""
    if FAKE or not texts:
        return ([], []) if not texts else None
    sock = _socket_path()
    if not sock or not Path(sock).exists():
        return None
    all_scores: list[float] = []
    all_signals: list[list[str]] = []
    try:
        for i in range(0, len(texts), 256):
            batch = [t[:MAX_CHARS] for t in texts[i:i + 256]]
            resp = _daemon_request(
                sock, {"op": "score_bulk", "texts": batch}, timeout=15.0)
            all_scores.extend(float(s) for s in resp["scores"])
            all_signals.extend(list(sig) for sig in resp["signals"])
        return all_scores, all_signals
    except Exception:
        return None


def cluster_similar_socket(texts: list[str], threshold: float = 0.84,
                           dim: int = DIM) -> dict | None:
    """Clustering per similarita' coseno via vivamem-embed; None se assente."""
    if FAKE or not texts or len(texts) > 2000:
        return {"ok": True, "n": len(texts), "pairs": [], "clusters": []} if len(texts) < 2 and not FAKE else None
    sock = _socket_path()
    if not sock or not Path(sock).exists():
        return None
    try:
        resp = _daemon_request(
            sock,
            {"op": "cluster_similar", "texts": [t[:MAX_CHARS] for t in texts],
             "threshold": float(threshold), "max_length": 512, "dim": int(dim)},
            timeout=30.0)
        return resp
    except Exception:
        return None


def rerank_socket(query: str, docs: list[str], dim: int = DIM) -> list[float] | None:
    """Reranking ibrido (semantica + coverage + frase) via vivamem-embed; None se assente."""
    if FAKE or not docs or len(docs) > 200:
        return [] if not docs and not FAKE else None
    sock = _socket_path()
    if not sock or not Path(sock).exists():
        return None
    try:
        resp = _daemon_request(
            sock,
            {"op": "rerank", "query": (query or "")[:MAX_CHARS],
             "docs": [d[:MAX_CHARS] for d in docs],
             "max_length": 512, "dim": int(dim)},
            timeout=15.0)
        return [float(s) for s in resp["scores"]]
    except Exception:
        return None


# --------------------------------------------------------------- installed

def _installed(name: str) -> bool:
    """Il pacchetto e' installato? Risposta senza importarlo: importare
    model2vec tira dentro numpy e tokenizers, e questa domanda la fa ogni
    health() di ogni worker."""
    try:
        return importlib.util.find_spec(name) is not None
    except Exception:
        return False


def status() -> dict:
    """Perche' il ramo semantico e' installato o no. Non solleva mai, non
    importa le dipendenze pesanti, non carica il modello."""
    global _STATUS_KEY
    sock = _socket_path()
    key = (bool(FAKE), sock or "")
    if _STATUS["available"] is not None and _STATUS_KEY == key and sock is None:
        return dict(_STATUS)
    if FAKE:
        _STATUS.update(available=True, reason="fake backend (VIVAMEM_EMBED_FAKE=1)",
                       model="fake-hash", dim=DIM, backend="fake")
        _STATUS_KEY = key
        return dict(_STATUS)
    if not _installed("sqlite_vec"):
        _STATUS.update(available=False, reason="sqlite-vec assente", backend="none")
        _STATUS_KEY = key
        return dict(_STATUS)
    if sock:
        ok, info = _daemon_health(sock)
        if ok and isinstance(info, dict):
            _STATUS.update(available=True, reason="ok",
                           model=info.get("model", MODEL_NAME), dim=DIM,
                           backend="rust-daemon", socket=sock)
            _STATUS_KEY = key
            return dict(_STATUS)
        _STATUS.update(available=False,
                       reason=f"daemon vivamem-embed non raggiungibile ({info})",
                       model=MODEL_NAME, dim=DIM, backend="rust-daemon", socket=sock)
        _STATUS_KEY = key
        return dict(_STATUS)
    missing = [n for n in ("model2vec", "numpy") if not _installed(n)]
    if missing:
        _STATUS.update(available=False,
                       reason=f"model2vec/numpy assenti: {', '.join(missing)}",
                       backend="python-model2vec")
        _STATUS_KEY = key
        return dict(_STATUS)
    _STATUS.update(available=True, reason="ok", model=MODEL_NAME, dim=DIM,
                   backend="python-model2vec")
    _STATUS_KEY = key
    return dict(_STATUS)


def model_cache_info() -> dict:
    """Il modello e' in cache? Risposta dal filesystem, senza caricarlo e
    senza rete. E' il dato che serve per distinguere "dipendenze installate"
    da "ramo pronto": in produzione il primo puo' essere vero e il secondo no."""
    if FAKE:
        return {"hf_home": None, "model_dir": None, "cached": True,
                "note": "fake backend"}
    if sock := _socket_path():
        ok, info = _daemon_health(sock)
        return {"hf_home": None, "model_dir": sock, "cached": bool(ok),
                "backend": "rust-daemon", "socket": sock,
                "daemon": info if ok else str(info)}
    hf_home = os.environ.get("HF_HOME")
    hub = os.environ.get("HF_HUB_CACHE") or (
        str(Path(hf_home) / "hub") if hf_home
        else str(Path.home() / ".cache" / "huggingface" / "hub"))
    model_dir = Path(hub) / ("models--" + MODEL_NAME.replace("/", "--"))
    snaps = model_dir / "snapshots"
    cached = False
    try:
        cached = snaps.is_dir() and any(
            (p / "tokenizer.json").is_file()
            and ((p / "model.safetensors").is_file()
                 or (p / "pytorch_model.bin").is_file()
                 or any(p.glob("*.safetensors")))
            for p in snaps.iterdir() if p.is_dir())
    except Exception:
        cached = False
    return {"hf_home": hf_home, "hub_cache": hub, "model_dir": str(model_dir),
            "cached": bool(cached), "offline": os.environ.get("HF_HUB_OFFLINE")}


# -------------------------------------------------------------- activation

def activate(reason: str) -> None:
    """Opt-in esplicito di QUESTO processo all'encode (GATE 2). La chiamano
    le CLI dell'operatore; un server MCP non la chiama mai da solo."""
    global _ACTIVATED
    _ACTIVATED = reason or "activate()"


def deactivate() -> None:
    """Revoca l'opt-in in-process (test e CLI). Non scarica il modello gia'
    caricato: quello se ne va con il processo."""
    global _ACTIVATED
    _ACTIVATED = None


def encode_allowed() -> tuple[bool, str]:
    """Questo processo puo' caricare il modello e calcolare vettori?
    Default: no. Vale anche col backend finto, cosi' i test esercitano la
    stessa politica della produzione. Un daemon Unix socket condiviso
    (VIVAMEM_EMBED_SOCKET) non carica il modello nel processo Python."""
    if _ACTIVATED:
        return True, f"attivato in-process: {_ACTIVATED}"
    if os.environ.get(ENCODE_ENV, "").strip() == "1":
        return True, f"{ENCODE_ENV}=1 nell'ambiente di questo processo"
    if not FAKE and (sock := _socket_path()):
        if Path(sock).exists():
            return True, f"daemon condiviso {SOCKET_ENV}={sock}"
        return False, f"socket daemon assente ({SOCKET_ENV}={sock}; fallback {ENCODE_ENV}=1)"
    return False, (f"encode spento per default in questo processo: "
                   f"{ENCODE_ENV}=1 oppure embed.py --index (RUNBOOK, "
                   f"'Ramo semantico')")


def model_loaded() -> bool:
    """Fatto, non intenzione: il modello e' residente in QUESTO processo."""
    return _MODEL is not None


def _model():
    global _MODEL
    if _MODEL is None:
        ok, why = encode_allowed()
        if not ok:
            raise RuntimeError(why)
        from model2vec import StaticModel
        try:
            _MODEL = StaticModel.from_pretrained(MODEL_NAME)
        except Exception as e:
            # Modello non in cache e nessuna rete: il ramo si spegne, il resto
            # di VivaMem continua a funzionare.
            _STATUS.update(available=False, reason=f"modello non caricabile: {e}")
            raise
    return _MODEL


def _fake_vectors(texts: list[str]):
    """Vettori deterministici per i test: bag-of-token con hashing e segno,
    normalizzati. Catturano la sovrapposizione lessicale, non il significato:
    servono a esercitare schema, chunking, collasso e contatori."""
    import math
    import re as _re
    out = []
    for t in texts:
        v = [0.0] * DIM
        for tok in _re.findall(r"\w+", (t or "").lower()):
            h = hashlib.blake2b(tok.encode("utf-8"), digest_size=8).digest()
            idx = int.from_bytes(h[:4], "little") % DIM
            sign = 1.0 if h[4] % 2 == 0 else -1.0
            v[idx] += sign
        n = math.sqrt(sum(x * x for x in v)) or 1.0
        out.append([x / n for x in v])
    return out


def encode(texts: list[str]):
    """Vettori normalizzati L2 e troncati a DIM (Matryoshka): la similarita'
    coseno diventa un semplice prodotto scalare. Solleva RuntimeError se il
    processo non ha l'opt-in (GATE 2), anche col backend finto."""
    ok, why = encode_allowed()
    if not ok:
        raise RuntimeError(why)
    if FAKE:
        return _fake_vectors([t[:MAX_CHARS] for t in texts])
    clipped = [t[:MAX_CHARS] for t in texts]
    if sock := _socket_path():
        return _daemon_encode(sock, clipped, dim=DIM)
    import numpy as np
    v = _model().encode(clipped)
    v = np.asarray(v, dtype="float32")
    if v.shape[1] > DIM:
        v = v[:, :DIM]
    n = np.linalg.norm(v, axis=1, keepdims=True)
    n[n == 0] = 1.0
    return v / n


def _pack(vec) -> bytes:
    return struct.pack(f"{len(vec)}f", *vec)


def _unpack(blob: bytes) -> list[float]:
    return list(struct.unpack(f"{len(blob) // 4}f", blob))


# ----------------------------------------------------------------- storage

def _table_columns(con, table: str) -> list[str]:
    try:
        return [r[1] for r in con.execute(f"PRAGMA table_info({table})")]
    except Exception:
        return []


def _table_exists(con, table: str) -> bool:
    try:
        return bool(con.execute(
            "SELECT COUNT(*) FROM sqlite_master WHERE type IN ('table','view') "
            "AND name=?", (table,)).fetchone()[0])
    except Exception:
        return False


def storage_backend() -> str:
    """'sqlite-vec' se l'estensione e' installata (anche col backend finto:
    stessi SQL della produzione), 'plain' solo come ripiego del backend
    finto quando l'estensione manca (CI senza extra)."""
    if _installed("sqlite_vec"):
        return "sqlite-vec"
    return "plain" if FAKE else "none"


def _load_extension(con) -> None:
    """Carica sqlite-vec una volta per connessione (idempotente)."""
    try:
        con.execute("SELECT vec_version()")
        return
    except Exception:
        pass
    import sqlite_vec
    con.enable_load_extension(True)
    try:
        sqlite_vec.load(con)
    finally:
        con.enable_load_extension(False)


def legacy_schema(con) -> dict:
    """Descrive la coppia VECCHIA (episode_vec / episode_vec_meta) senza
    toccarla: esiste? in che forma? quante righe? Serve all'operatore per
    sapere se ci sono ancora client v3 che la usano prima di rimuoverla a
    mano. Non solleva mai."""
    out = {"present": False, "shape": None, "rows": None}
    try:
        if not _table_exists(con, OLD_META_TABLE) and not _table_exists(con, OLD_VEC_TABLE):
            return out
        out["present"] = True
        cols = _table_columns(con, OLD_META_TABLE)
        if not cols:
            out["shape"] = "vec-only"
        elif "chunk_id" in cols:
            out["shape"] = "r1-chunks-in-old-names"
        else:
            out["shape"] = "v3-per-episode"
        if _table_exists(con, OLD_META_TABLE):
            out["rows"] = con.execute(
                f"SELECT COUNT(*) FROM {OLD_META_TABLE}").fetchone()[0]
    except Exception as e:
        out["error"] = str(e)
    return out


def enable(con) -> bool:
    """Carica l'estensione e crea le tabelle NUOVE dei chunk se mancano.
    False = ramo spento, e VivaMem continua a funzionare senza.

    GATE 1: non legge, non scrive, non altera e non elimina episode_vec ed
    episode_vec_meta, qualunque forma abbiano. Non carica il modello."""
    if not status()["available"]:
        return False
    try:
        backend = storage_backend()
        if backend == "sqlite-vec":
            _load_extension(con)
            con.execute(f"""
                CREATE VIRTUAL TABLE IF NOT EXISTS {VEC_TABLE} USING vec0(
                    chunk_id INTEGER PRIMARY KEY,
                    embedding FLOAT[{DIM}]
                )""")
        elif backend == "plain":
            con.execute(f"CREATE TABLE IF NOT EXISTS {VEC_TABLE} ("
                        "chunk_id INTEGER PRIMARY KEY, embedding BLOB NOT NULL)")
        else:
            _STATUS.update(available=False, reason="sqlite-vec assente")
            return False
        con.execute(f"""
            CREATE TABLE IF NOT EXISTS {META_TABLE} (
                chunk_id    INTEGER PRIMARY KEY,
                episode_id  INTEGER NOT NULL,
                seq         INTEGER NOT NULL,
                embed_model TEXT NOT NULL,
                dim         INTEGER NOT NULL,
                text_sha    TEXT NOT NULL,
                indexed_at  REAL NOT NULL
            )""")
        con.execute(f"CREATE INDEX IF NOT EXISTS idx_chunk_meta_episode "
                    f"ON {META_TABLE}(episode_id)")
        con.commit()
        return True
    except Exception as e:
        _STATUS.update(available=False, reason=f"caricamento fallito: {e}")
        return False


def chunk_texts(header: str, content: str) -> list[str]:
    """Pezzi da MAX_CHARS, ciascuno con l'header contestuale davanti, al
    massimo MAX_CHUNKS. Il vettore si calcola sul testo CON l'header: data,
    agente, tipo e tag sono segnale, e costano zero perche' esistono gia'."""
    content = content or ""
    body = max(1, MAX_CHARS - len(header or "") - 1)
    pieces = [content[i:i + body] for i in range(0, max(1, len(content)), body)]
    return [f"{header} {p}".strip() for p in pieces[:MAX_CHUNKS]]


def _pending_sql() -> str:
    return ("SELECT e.id, e.ts, e.header, e.content FROM episodes e "
            "WHERE e.tier='curated' AND NOT EXISTS ("
            f"  SELECT 1 FROM {META_TABLE} v WHERE v.episode_id = e.id "
            "  AND v.embed_model = ? AND v.dim = ?)")


def index_missing(mem, limit: int = 5000, reindex: bool = False) -> dict:
    """Indicizza gli episodi curati non ancora coperti dal modello corrente,
    a chunk, con commit per lotto (SEM-02). Restituisce i contatori che
    servono a capire quanto lavoro resta e se qualcosa e' fallito.

    GATE 2: se il processo non ha l'opt-in restituisce status='disabled'
    senza caricare nulla. GATE 1: `reindex` svuota SOLO le tabelle nuove."""
    ok, why = encode_allowed()
    if not ok:
        _STATUS["last_skip"] = why
        return {"status": "disabled", "reason": why, "policy": "opt-in",
                "model_loaded": model_loaded()}
    if not enable(mem.con):
        return {"status": "disabled", "reason": status()["reason"]}
    t0 = time.time()
    model_name = status().get("model", MODEL_NAME)
    if reindex:
        with mem.write():
            mem.con.execute(f"DELETE FROM {VEC_TABLE}")
            mem.con.execute(f"DELETE FROM {META_TABLE}")
    rows = mem.con.execute(
        _pending_sql() + " ORDER BY e.id DESC LIMIT ?",
        (model_name, DIM, limit)).fetchall()
    out = {"status": "up_to_date", "indexed_episodes": 0, "indexed_chunks": 0,
           "skipped": 0, "errors": 0, "seconds": 0.0, "model": model_name,
           "dim": DIM, "tables": [VEC_TABLE, META_TABLE]}
    if not rows:
        out["pending_after"] = 0
        if hasattr(mem, "invalidate_semantic_cache"):
            mem.invalidate_semantic_cache()
        return out
    for i in range(0, len(rows), BATCH):
        chunk = rows[i:i + BATCH]
        plan = []   # (episode_id, seq, text)
        for r in chunk:
            for seq, text in enumerate(chunk_texts(r["header"], r["content"])):
                plan.append((r["id"], seq, text))
        try:
            vecs = encode([p[2] for p in plan])
        except Exception as e:
            out["errors"] += 1
            out["skipped"] += len(chunk)
            _STATUS["errors"] += 1
            _STATUS["last_error"] = f"encode: {e}"
            continue
        try:
            with mem.write():
                ids = [r["id"] for r in chunk]
                ph = ",".join("?" * len(ids))
                old = [x[0] for x in mem.con.execute(
                    f"SELECT chunk_id FROM {META_TABLE} WHERE episode_id IN ({ph})",
                    ids)]
                if old:
                    oph = ",".join("?" * len(old))
                    mem.con.execute(f"DELETE FROM {VEC_TABLE} WHERE chunk_id IN ({oph})", old)
                    mem.con.execute(f"DELETE FROM {META_TABLE} WHERE chunk_id IN ({oph})", old)
                now = time.time()
                for (eid, seq, text), v in zip(plan, vecs):
                    cur = mem.con.execute(
                        f"INSERT INTO {META_TABLE} (episode_id, seq, embed_model, "
                        "dim, text_sha, indexed_at) VALUES (?,?,?,?,?,?)",
                        (eid, seq, model_name, DIM,
                         hashlib.sha256(text.encode("utf-8")).hexdigest(), now))
                    mem.con.execute(
                        f"INSERT INTO {VEC_TABLE}(chunk_id, embedding) VALUES (?, ?)",
                        (cur.lastrowid, _pack(v)))
            out["indexed_episodes"] += len(chunk)
            out["indexed_chunks"] += len(plan)
        except Exception as e:
            out["errors"] += 1
            out["skipped"] += len(chunk)
            _STATUS["errors"] += 1
            _STATUS["last_error"] = f"store: {e}"
    out["status"] = "ok" if out["errors"] == 0 else "partial"
    out["seconds"] = round(time.time() - t0, 1)
    out["pending_after"] = mem.con.execute(
        "SELECT COUNT(*) FROM (" + _pending_sql() + ")", (model_name, DIM)).fetchone()[0]
    _STATUS["last_index_at"] = time.time()
    if hasattr(mem, "invalidate_semantic_cache"):
        mem.invalidate_semantic_cache()
    return out


def _knn(con, qv, k: int) -> list[tuple[int, float]]:
    """(chunk_id, distance) ordinati per distanza crescente, dalle tabelle
    NUOVE."""
    if storage_backend() == "sqlite-vec":
        rows = con.execute(
            f"SELECT chunk_id, distance FROM {VEC_TABLE} "
            "WHERE embedding MATCH ? AND k = ? ORDER BY distance",
            (_pack(qv), k)).fetchall()
        return [(r[0], r[1]) for r in rows]
    rows = con.execute(f"SELECT chunk_id, embedding FROM {VEC_TABLE}").fetchall()
    scored = []
    for r in rows:
        v = _unpack(r[1])
        dot = sum(a * b for a, b in zip(qv, v))
        scored.append((r[0], 1.0 - dot))
    scored.sort(key=lambda x: (x[1], x[0]))
    return scored[:k]


def search(mem, query: str, limit: int = 100, *,
           eligible_ids: set[int] | None = None,
           query_vec=None) -> list:
    """KNN sui chunk, collasso per episodio alla distanza minima, al massimo
    `limit` episodi (SEM-03). Le righe hanno la stessa forma degli altri rami
    (tier compreso) e NON applicano filtri: l'eleggibilita' la decide core.
    Se `eligible_ids` e' fornito, sovra-campiona il KNN e in caso di poche
    corrispondenze valuta esattamente i chunk eleggibili (fino a 300 episodi)
    senza perdere risultati dietro filtri stretti (es. since_days).
    In caso di errore: [] + contatori aggiornati (SEM-04), mai un'eccezione
    verso il recall. Senza opt-in (GATE 2): [] e last_skip, nessun errore,
    nessun modello caricato."""
    global _LAST_DISTANCES
    _STATUS["last_search_failed"] = False
    ok, why = encode_allowed()
    if not ok:
        _STATUS["last_skip"] = why
        _LAST_DISTANCES = {}
        return []
    if not enable(mem.con):
        return []
    if eligible_ids is not None and not eligible_ids:
        _LAST_DISTANCES = {}
        return []
    try:
        qv = query_vec if query_vec is not None else encode([query])[0]
        backend = storage_backend()
        total_chunks = 0
        if eligible_ids is not None:
            total_chunks = int(mem.con.execute(
                f"SELECT COUNT(*) FROM {META_TABLE}").fetchone()[0])
            k_chunks = (min(total_chunks, max(limit * 8, 600))
                        if total_chunks > 0 else max(1, limit) * 3)
        else:
            k_chunks = max(1, limit) * 3
        hits = _knn(mem.con, qv, k_chunks) if k_chunks > 0 else []
        best: dict[int, float] = {}
        order: list[int] = []
        if hits:
            cph = ",".join("?" * len(hits))
            meta = {r[0]: r[1] for r in mem.con.execute(
                f"SELECT chunk_id, episode_id FROM {META_TABLE} "
                f"WHERE chunk_id IN ({cph})", [h[0] for h in hits])}
            for cid, dist in hits:
                eid = meta.get(cid)
                if eid is None:
                    continue
                if eligible_ids is not None and eid not in eligible_ids:
                    continue
                if eid not in best:
                    best[eid] = dist
                    order.append(eid)
                elif dist < best[eid]:
                    best[eid] = dist

        if (eligible_ids is not None and len(best) < limit
                and len(eligible_ids) <= 300
                and (k_chunks < total_chunks or not hits)):
            ep_list = sorted(eligible_ids)
            eph = ",".join("?" * len(ep_list))
            chunk_rows = mem.con.execute(
                f"SELECT chunk_id, episode_id FROM {META_TABLE} "
                f"WHERE episode_id IN ({eph})", ep_list).fetchall()
            chunk_to_ep = {int(r[0]): int(r[1]) for r in chunk_rows}
            cids = list(chunk_to_ep.keys())
            use_l2 = (backend == "sqlite-vec")
            for i in range(0, len(cids), 500):
                batch_cids = cids[i:i + 500]
                bph = ",".join("?" * len(batch_cids))
                vrows = mem.con.execute(
                    f"SELECT chunk_id, embedding FROM {VEC_TABLE} "
                    f"WHERE chunk_id IN ({bph})", batch_cids).fetchall()
                for cid, blob in vrows:
                    eid = chunk_to_ep.get(int(cid))
                    if eid is None:
                        continue
                    v = _unpack(blob)
                    if use_l2:
                        dist = math.sqrt(sum((a - b) * (a - b) for a, b in zip(qv, v)))
                    else:
                        dist = 1.0 - sum(a * b for a, b in zip(qv, v))
                    if eid not in best:
                        best[eid] = dist
                        order.append(eid)
                    elif dist < best[eid]:
                        best[eid] = dist

        if not order:
            _LAST_DISTANCES = {}
            return []
        order = sorted(order, key=lambda e: (best[e], e))[:limit]
        ph = ",".join("?" * len(order))
        got = {r["id"]: r for r in mem.con.execute(
            f"SELECT id, ts, agent, kind, content, tags, importance, header, "
            f"session_id, tier, source_kind, trust FROM episodes WHERE id IN ({ph})",
            order)}
        _LAST_DISTANCES = {e: best[e] for e in order if e in got}
        return [got[i] for i in order if i in got]
    except Exception as e:
        _STATUS["errors"] += 1
        _STATUS["last_error"] = f"search: {e}"
        _STATUS["last_search_failed"] = True
        _LAST_DISTANCES = {}
        return []


def last_search_failed() -> bool:
    return bool(_STATUS.get("last_search_failed"))


def last_distances() -> dict[int, float]:
    """Distanza minima per episodio dell'ultima search (sem_distance)."""
    return dict(_LAST_DISTANCES)


# ------------------------------------------------------------ observability

FRESH_MAX_AGE_S = 2 * 86400


def stats(mem) -> dict:
    """Freschezza e copertura dell'indice NUOVO (SEM-06), SENZA caricare il
    modello, senza importare model2vec e senza rete. Distingue (GATE 2):
      installed     dipendenze presenti (available)
      model_cached  snapshot del modello sul disco
      encode_enabled  opt-in di QUESTO processo
      model_loaded  il modello e' davvero residente in questo processo
      indexed / fresh  indice nuovo popolato / senza arretrati oltre 2 giorni
      ready         installed AND model_cached AND indexed (servirebbe, SE attivato)
      active        ready AND encode_enabled (serve davvero in questo processo)
    `legacy_schema` descrive la coppia vecchia senza toccarla (GATE 1)."""
    st = status()
    cache = model_cache_info()
    enabled, policy = encode_allowed()
    out = {"available": bool(st["available"]), "reason": st["reason"],
           "encode_backend": st.get("backend", "fake" if FAKE else "python-model2vec"),
           "model": st.get("model", MODEL_NAME), "dim": DIM,
           "model_cached": cache["cached"], "hf_home": cache.get("hf_home"),
           "encode_enabled": enabled, "encode_policy": policy,
           "model_loaded": model_loaded(),
           "storage_backend": storage_backend(),
           "tables": {"vec": VEC_TABLE, "meta": META_TABLE},
           "errors": _STATUS["errors"], "last_error": _STATUS["last_error"],
           "last_skip": _STATUS["last_skip"],
           "last_index_at": _STATUS["last_index_at"],
           "indexed_chunks": 0, "indexed_episodes": 0, "curated_total": 0,
           "pending_episodes": None, "oldest_pending_age_s": None,
           "coverage_pct": 0.0, "indexed": False, "fresh": False,
           "ready": False, "active": False, "schema": "absent",
           "legacy_schema": None, "memory_baseline": MEMORY_BASELINE}
    # compatibilita' con la chiave v3
    out["enabled"] = out["available"]
    try:
        out["legacy_schema"] = legacy_schema(mem.con)
        tot = mem.con.execute(
            "SELECT COUNT(*) FROM episodes WHERE tier='curated'").fetchone()[0]
        out["curated_total"] = tot
        cols = _table_columns(mem.con, META_TABLE)
        if not cols:
            out["pending_episodes"] = tot
            return out
        out["schema"] = "v6-chunks"
        model_name = st.get("model", MODEL_NAME)
        out["indexed_chunks"] = mem.con.execute(
            f"SELECT COUNT(*) FROM {META_TABLE}").fetchone()[0]
        out["indexed_episodes"] = mem.con.execute(
            f"SELECT COUNT(DISTINCT episode_id) FROM {META_TABLE} "
            "WHERE embed_model=? AND dim=?", (model_name, DIM)).fetchone()[0]
        pend = mem.con.execute(
            "SELECT COUNT(*), MIN(ts) FROM (" + _pending_sql() + ")",
            (model_name, DIM)).fetchone()
        out["pending_episodes"] = pend[0]
        out["oldest_pending_age_s"] = (round(time.time() - pend[1], 1)
                                       if pend[1] else None)
        last = mem.con.execute(
            f"SELECT MAX(indexed_at) FROM {META_TABLE}").fetchone()[0]
        out["last_index_at"] = out["last_index_at"] or last
        out["coverage_pct"] = round(100 * out["indexed_episodes"] / max(1, tot), 1)
        out["indexed"] = out["indexed_chunks"] > 0
        out["fresh"] = bool(out["indexed"] and (
            out["pending_episodes"] == 0
            or (out["oldest_pending_age_s"] or 0) <= FRESH_MAX_AGE_S))
        out["ready"] = bool(out["available"] and out["model_cached"] and out["indexed"])
        out["active"] = bool(out["ready"] and enabled)
        return out
    except Exception as e:
        out["reason"] = f"{out['reason']}; stats: {e}"
        return out


def readiness(mem=None) -> dict:
    """Checklist di prontezza per l'operatore: ogni voce e' un fatto
    verificabile, nessuna carica il modello ne' importa model2vec.

    `ready` = dipendenze + cache (+ indice popolato, se c'e' il DB): "questo
    processo POTREBBE servire il ramo". `active` = ready + opt-in: "lo serve
    davvero". `safe_activation` dice come accenderlo senza saturare la
    macchina."""
    st = status()
    cache = model_cache_info()
    enabled, policy = encode_allowed()
    out = {"installed": bool(st["available"]),
           "deps_installed": bool(st["available"]), "deps_reason": st["reason"],
           "encode_backend": st.get("backend", "fake" if FAKE else "python-model2vec"),
           "model": st.get("model", MODEL_NAME), "model_cached": cache["cached"],
           "model_dir": cache.get("model_dir"), "hf_home": cache.get("hf_home"),
           "offline_mode": os.environ.get("HF_HUB_OFFLINE") == "1",
           "fake_backend": FAKE, "storage_backend": storage_backend(),
           "enabled": enabled, "encode_policy": policy,
           "model_loaded": model_loaded(),
           "safe_activation": {
               "default": "spento in ogni processo",
               "how": f"{ENCODE_ENV}=1 nell'ambiente di UN processo scelto, "
                      f"oppure embed.py --index / sleep.py --index-semantic",
               "max_recommended_active_processes": 1,
               "never": "hook, tutti i worker MCP insieme, cache globale pre-popolata",
               "memory_baseline": MEMORY_BASELINE}}
    if mem is not None:
        s = stats(mem)
        out.update({"schema": s["schema"], "legacy_schema": s["legacy_schema"],
                    "indexed_chunks": s["indexed_chunks"],
                    "indexed": s["indexed"], "fresh": s["fresh"],
                    "coverage_pct": s["coverage_pct"],
                    "pending_episodes": s["pending_episodes"],
                    "ready": s["ready"], "active": s["active"]})
    else:
        out["ready"] = bool(out["deps_installed"] and out["model_cached"])
        out["active"] = bool(out["ready"] and enabled)
    out["next_step"] = (
        "installare le dipendenze: pip install 'vivamem[semantic]'"
        if not out["deps_installed"] else
        "provvedere la cache del modello (RUNBOOK.md, 'Ramo semantico')"
        if not out["model_cached"] else
        "indicizzare da un processo esplicito: .venv/bin/python embed.py --index"
        if mem is not None and not out.get("indexed") else
        f"pronto; per servirlo in QUESTO processo: {ENCODE_ENV}=1 "
        f"(un processo alla volta, RUNBOOK 'Ramo semantico')"
        if not enabled else
        "pronto e attivo in questo processo")
    return out


if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    if (not FAKE and not _socket_path()
            and not os.environ.get(ENCODE_ENV, "").strip()
            and Path(DEFAULT_SOCKET).exists()):
        os.environ[SOCKET_ENV] = DEFAULT_SOCKET
    from core import VivaMem
    m = VivaMem()
    if "--status" in sys.argv:
        print(json.dumps({**status(), **stats(m)}, indent=1, ensure_ascii=False))
    elif "--readiness" in sys.argv:
        r = readiness(m)
        print(json.dumps(r, indent=1, ensure_ascii=False))
        sys.exit(0 if r.get("ready") else 1)
    elif "--index" in sys.argv or "--reindex" in sys.argv:
        # Azione esplicita dell'operatore: e' QUESTO processo, e solo questo,
        # a caricare il modello (GATE 2). Muore alla fine del comando.
        activate("embed.py " + ("--reindex" if "--reindex" in sys.argv else "--index"))
        print(json.dumps(index_missing(m, reindex="--reindex" in sys.argv),
                         indent=1, ensure_ascii=False))
    else:
        print(__doc__.split("CLI:")[1])
        sys.exit(2)
