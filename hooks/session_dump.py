#!/usr/bin/env python3
"""PreCompact + SessionEnd hook: cattura delle trascrizioni.

Audit 2026-09-06 (RAW-05..10, round 3 per RAW-06/INV-4.2). Il contratto:

  1. ARCHIVIO ORIGINALE, COMPLETO, PRIVATO. Il delta del transcript (tutte le
     righe complete dopo l'offset gia' ingerito) viene appeso INTEGRO, senza
     redazione, a ~/.vivamem/transcripts/<agent>-<sid12>-<hash8>.log, con
     permessi 0600 sul file e 0700 sulla cartella. E' la copia lossless: non
     passa da redact() e non viene mai cancellata da nessun job (retention
     indefinita, RAW-11 corretta dal parent).
  2. DERIVATO REDATTO, RICERCABILE. Lo stesso delta, passato da redact()
     (best effort: regex, non una garanzia), viene spezzato in chunk da al
     massimo 4000 caratteri e salvato come episodi tier='bulk'
     (kind='event', tag session-dump,transcript-chunk, session_id,
     source_kind='transcript'). Un chunk con (session_id, content_sha) gia'
     presente non viene riscritto: rilanciare l'hook e' idempotente.
  3. INDICE. Una riga di indice per sessione (tag transcript-index) resta per
     compatibilita' con le ricerche `tags LIKE '%transcript-index%'`.

PROTOCOLLO DI DURABILITA' (round 3). Prima di questa versione il DB
avanzava l'offset e POI il file veniva appeso: un crash fra i due perdeva
il delta per sempre, in silenzio (review-round1.md 1.4). Ora:

  a. Ogni delta e' un SEGMENTO incorniciato: una riga di header ASCII
     (`===== vivamem-segment seq=N event=.. ts=.. tx=A-B src=.. bytes=L
     sha256=H =====`) seguita da esattamente L byte di corpo (il delta in
     chiaro + newline). L'header non contiene testo del transcript.
  b. ORDINE: (1) append del segmento sul file + flush + fsync; (2) UNA
     transazione DB con chunk redatti, riga in raw_segments, avanzamento di
     ingested_offset, archive_bytes = fine del segmento, archive_sha256 =
     sha256 dei primi archive_bytes byte del file. Il DB non riconosce mai
     byte che non sono gia' sul disco.
  c. RIPRESA (ogni esecuzione, prima di leggere il transcript), con un lock
     flock per archivio: si confronta la dimensione del file con i byte
     registrati (il massimo fra le righe che condividono l'archivio).
       - uguali: niente da fare;
       - file piu' lungo: la coda viene letta; se e' uno o piu' segmenti
         COMPLETI (header valido, sha e lunghezza che tornano, intervallo
         del transcript contiguo con l'offset registrato) viene ADOTTATA:
         la transazione (2) viene eseguita da quei byte, senza riscriverli
         e senza rileggere il transcript. Una coda che non e' un segmento
         completo (crash a meta' append) e' materiale mai riconosciuto: viene
         copiata in <archivio>.partial-<seq>-<ts>.raw (0600), MAI cancellata,
         e il file torna alla lunghezza registrata;
       - file piu' corto o assente con byte registrati: divergenza. Stato
         `truncated`/`missing` nel registro, nessun avanzamento (il transcript
         non viene consumato: niente si perde da quel lato), eccezione
         ArchiveDivergence visibile in memory_health(). `--repair` rigenera
         l'archivio byte per byte dal transcript SOLO se ogni segmento
         registrato torna con lo stesso sha256; altrimenti resta allo
         operatore.
  d. Esiti: dopo un crash in qualsiasi punto (prima dell'append, a meta',
     dopo l'append e prima del commit, dopo il commit) la ripetizione
     dell'hook porta file e registro allo stesso stato di un'esecuzione
     senza crash: ogni delta compare esattamente una volta nell'archivio
     (INV-4.2) ed esattamente una volta nei chunk (dedup per sha).

LIMITI ONESTI. fsync sul file e' richiesto al sistema operativo: un disco
che mente sull'fsync non e' coperto. SQLite e' in WAL con synchronous=NORMAL:
a un'interruzione di corrente il DB puo' perdere le ultime transazioni; in
quel caso il file ha una coda registrata-ma-non-nel-DB che viene adottata
alla ripresa (stesso esito). Il lock flock vale sul filesystem locale
fidato: su una condivisione di rete non e' garantito. La regione di coda
non registrata viene troncata SOLO dopo essere stata copiata a parte, e
solo perche' nessuna riga del registro l'ha mai riconosciuta.

Perche' non nel solo DB: misurato sull'archivio v2, 2.336 episodi su 3.875
erano code di transcript e pesavano 25,8 MB su 27,4 nello STESSO indice FTS
del materiale curato. Da v3 stanno in un indice bulk separato; il file
originale resta la copia integrale.
"""

from __future__ import annotations

import errno
import fcntl
import hashlib
import json
import os
import re
import resource
import shutil
import sqlite3
import stat
import subprocess
import sys
import tarfile
import time
from contextlib import contextmanager
from pathlib import Path

_ROOT_DIR = Path(__file__).resolve().parent.parent
if str(_ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(_ROOT_DIR))
import archive_io  # noqa: E402

from _lib import (INTERNAL, get_mem, iter_transcript, log, newest_codex_rollout,
                  read_hook_input, record_hook_error, safe_main)

TRANSCRIPTS = Path(os.environ.get(
    "VIVAMEM_TRANSCRIPTS", str(Path.home() / ".vivamem" / "transcripts")))
CHUNK_CHARS = 4000
ARCHIVE_STATES = ("ok", "missing", "truncated", "corrupt")
_STREAM_CHUNK = 1 << 20
_WARM_INMEM_LIMIT = 16 * 1024 * 1024
_DEFAULT_COMPRESS_DAYS = 7.0
_DEFAULT_SOLID_DAYS = 30.0
_DEFAULT_LOCK_TIMEOUT_S = 30.0
_ORPHAN_TMP_AGE_S = 3600.0
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_ZSTD_MOD = None
_ZSTD_WARM_OPTS: dict | None = None
_ZSTD_SOLID_OPTS: dict | None = None
_ZSTD_DECOMP_OPTS: dict | None = None


def _zstd():
    """Import lazy di compression.zstd (richiede Python 3.14+ / .venv/bin/python)."""
    global _ZSTD_MOD
    if _ZSTD_MOD is None:
        try:
            from compression import zstd as _mod
        except ImportError as e:
            raise RuntimeError(
                "compression.zstd non disponibile: usa Python 3.14+ "
                "(~/vivamem/.venv/bin/python)"
            ) from e
        _ZSTD_MOD = _mod
    return _ZSTD_MOD


def _zstd_warm_opts() -> dict:
    global _ZSTD_WARM_OPTS
    if _ZSTD_WARM_OPTS is None:
        z = _zstd()
        _ZSTD_WARM_OPTS = {
            z.CompressionParameter.compression_level: 19,
            z.CompressionParameter.checksum_flag: 1,
        }
    return _ZSTD_WARM_OPTS


def _zstd_solid_opts() -> dict:
    global _ZSTD_SOLID_OPTS
    if _ZSTD_SOLID_OPTS is None:
        z = _zstd()
        _ZSTD_SOLID_OPTS = {
            z.CompressionParameter.compression_level: 19,
            z.CompressionParameter.enable_long_distance_matching: 1,
            z.CompressionParameter.window_log: 29,
            z.CompressionParameter.checksum_flag: 1,
        }
    return _ZSTD_SOLID_OPTS


def _zstd_decomp_opts() -> dict:
    global _ZSTD_DECOMP_OPTS
    if _ZSTD_DECOMP_OPTS is None:
        z = _zstd()
        _ZSTD_DECOMP_OPTS = {
            z.DecompressionParameter.window_log_max: 29,
        }
    return _ZSTD_DECOMP_OPTS
_SOLID_TAR_RE = re.compile(r"^archive-(\d{4}-\d{2})\.tar\.zst$")
_SOLID_MANIFEST_RE = re.compile(r"^archive-(\d{4}-\d{2})\.manifest\.json$")

_HEADER_RE = re.compile(
    rb"^===== vivamem-segment seq=(?P<seq>\d+) event=(?P<event>[A-Za-z0-9_./-]*) "
    rb"ts=(?P<ts>[0-9T:+-]+) tx=(?P<a>\d+)-(?P<b>\d+) src=(?P<src>[0-9a-f]{12}) "
    rb"bytes=(?P<n>\d+) sha256=(?P<sha>[0-9a-f]{64}) =====\n$")
_MAX_HEADER = 400
_MARKER = b"===== vivamem-segment "


class ArchiveDivergence(RuntimeError):
    """File dell'archivio e registro non concordano in un modo che il
    protocollo non puo' riparare da solo (file mancante o troncato)."""

    def __init__(self, state: str, detail: str, archive: str):
        super().__init__(f"archivio {state}: {detail} ({archive})")
        self.state = state
        self.detail = detail
        self.archive = archive


def _now() -> float:
    """Separato per i test: con un orologio fisso l'archivio e' deterministico
    byte per byte e si puo' confrontare con un'esecuzione senza crash."""
    return time.time()


def _safe_token(s: str) -> str:
    return re.sub(r"[^A-Za-z0-9_./-]", "_", s or "")[:40]


def _src_tag(transcript_path: str) -> str:
    return hashlib.sha256(str(transcript_path).encode("utf-8")).hexdigest()[:12]


def chunk_messages(messages: list[str], cap: int = CHUNK_CHARS) -> list[str]:
    """Greedy sui confini di messaggio; un messaggio oltre `cap` viene
    spezzato a `cap` con marcatore [segue]."""
    out, buf = [], ""
    for m in messages:
        pieces = [m] if len(m) <= cap else [
            m[i:i + cap - 8] + (" [segue]" if i + cap - 8 < len(m) else "")
            for i in range(0, len(m), cap - 8)]
        for p in pieces:
            if buf and len(buf) + 1 + len(p) > cap:
                out.append(buf)
                buf = p
            else:
                buf = f"{buf}\n{p}" if buf else p
    if buf:
        out.append(buf)
    return out


def _open_nofollow(path: Path, flags: int, mode: int = 0o600) -> int:
    nf = getattr(os, "O_NOFOLLOW", 0)
    return os.open(str(path), flags | nf, mode)


def _validate_manifest_entry(mname: str, entry: dict, label: str = "manifest") -> tuple[int, str]:
    if not isinstance(entry, dict):
        raise ValueError(f"entry manifest non valida per {mname} in {label}")
    if "bytes" not in entry:
        raise ValueError(f"campo 'bytes' mancante per {mname} in {label}")
    if "sha256" not in entry:
        raise ValueError(f"campo 'sha256' mancante per {mname} in {label}")
    b = archive_io.parse_nonneg_int(entry["bytes"], field="bytes")
    sha = entry["sha256"]
    if not isinstance(sha, str) or not _SHA256_RE.match(sha):
        raise ValueError(f"campo 'sha256' non valido per {mname} in {label}: {sha!r}")
    return b, sha


def _safe_member_or_raise(mname: str, archive_name: str) -> None:
    if not archive_io.is_safe_member_name(mname):
        raise ValueError(f"membro tar non sicuro in {archive_name}: {mname!r}")


def archive_path_for(transcripts_dir: Path, agent: str, session_id: str) -> Path:
    # <agent>-<sid12>-<hash8>.log: i primi 12 caratteri da soli non bastano a
    # distinguere due sessioni (INV-4.2 vieta che due sessioni condividano un
    # archivio); l'hash dell'id intero rende il nome univoco e stabile.
    raw_agent = str(agent or "")
    raw_sid = str(session_id or "na")
    if ".." in raw_agent.replace("\\", "/").split("/") or ".." in raw_sid.replace("\\", "/").split("/"):
        raise ValueError(f"path traversal rifiutato in archive_path_for: agent={raw_agent!r}")
    safe_agent = archive_io.sanitize_token(raw_agent, fallback="agent", max_len=40)
    sid12 = archive_io.sanitize_token(raw_sid[:12], fallback="na", max_len=12)
    sid_hash = hashlib.sha256(raw_sid.encode("utf-8")).hexdigest()[:8]
    dest = transcripts_dir / f"{safe_agent}-{sid12}-{sid_hash}.log"
    if dest.resolve().parent != transcripts_dir.resolve():
        raise ValueError(f"path archivio fuori da transcripts_dir: {dest.name!r}")
    return dest


# ----------------------------------------------------------------- cornice

def build_header(seq: int, event: str, trigger: str, ts: float, offset_from: int,
                 offset_to: int, src: str, body: bytes) -> bytes:
    ev = _safe_token(f"{event}/{trigger}" if trigger else event)
    iso = time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(ts))
    return (f"===== vivamem-segment seq={seq} event={ev} ts={iso} "
            f"tx={offset_from}-{offset_to} src={src} bytes={len(body)} "
            f"sha256={hashlib.sha256(body).hexdigest()} =====\n").encode("ascii")


def parse_header(line: bytes) -> dict | None:
    m = _HEADER_RE.match(line)
    if not m:
        return None
    return {"seq": int(m["seq"]), "event": m["event"].decode(),
            "ts": m["ts"].decode(), "offset_from": int(m["a"]),
            "offset_to": int(m["b"]), "src": m["src"].decode(),
            "bytes": int(m["n"]), "sha256": m["sha"].decode()}


def parse_segments(data: bytes, base: int = 0) -> tuple[list[dict], int]:
    """Segmenti COMPLETI e verificati (sha e lunghezza) a partire dall'inizio
    di `data`; restituisce (segmenti, byte consumati). Il resto, se c'e', non
    e' un segmento completo."""
    out, pos = [], 0
    while pos < len(data):
        nl = data.find(b"\n", pos, pos + _MAX_HEADER)
        if nl < 0:
            break
        hdr = parse_header(data[pos:nl + 1])
        if not hdr:
            break
        body_start = nl + 1
        body_end = body_start + hdr["bytes"]
        if body_end > len(data):
            break
        body = data[body_start:body_end]
        if hashlib.sha256(body).hexdigest() != hdr["sha256"]:
            break
        hdr.update(header=data[pos:nl + 1].decode("ascii"), body=body,
                   archive_start=base + pos, archive_end=base + body_end)
        out.append(hdr)
        pos = body_end
    return out, pos


def warm_path_for(dest: Path) -> Path:
    return dest.with_name(dest.name + ".zst")


def solid_archive_path(transcripts_dir: Path, month: str) -> Path:
    return transcripts_dir / f"archive-{month}.tar.zst"


def solid_manifest_path(transcripts_dir: Path, month: str) -> Path:
    return transcripts_dir / f"archive-{month}.manifest.json"


def _month_for_mtime(mtime: float) -> str:
    return time.strftime("%Y-%m", time.localtime(mtime))


def _month_end_ts(month: str) -> float:
    year_s, mon_s = month.split("-")
    year, mon = int(year_s), int(mon_s)
    if mon == 12:
        return time.mktime((year + 1, 1, 1, 0, 0, 0, 0, 0, -1))
    return time.mktime((year, mon + 1, 1, 0, 0, 0, 0, 0, -1))


def _is_month_closed_enough(month: str, now: float, monthly_solid_days: float) -> bool:
    return (now - _month_end_ts(month)) > (monthly_solid_days * 86400.0)


def _load_manifest(path: Path) -> dict[str, dict]:
    if not path.exists() and not path.is_symlink():
        return {}
    return archive_io.load_solid_manifest(path)


def _load_manifests_for_dir(parent: Path,
                            manifest_cache: dict | None = None
                            ) -> list[tuple[Path, Path, dict | None, str | None]]:
    if manifest_cache is not None and parent in manifest_cache:
        return manifest_cache[parent]
    entries: list[tuple[Path, Path, dict | None, str | None]] = []
    if parent.exists():
        for mp in sorted(parent.glob("archive-*.manifest.json"), reverse=True):
            m = _SOLID_MANIFEST_RE.match(mp.name)
            if not m:
                continue
            tp = solid_archive_path(parent, m.group(1))
            try:
                data = _load_manifest(mp)
                entries.append((tp, mp, data, None))
            except Exception as e:
                entries.append((tp, mp, None,
                                f"manifest {mp.name} corrotto/illeggibile: {e}"))
    if manifest_cache is not None:
        manifest_cache[parent] = entries
    return entries


def locate_archive(dest: Path, manifest_cache: dict | None = None) -> dict | None:
    """Individua dove risiede attualmente l'archivio logico `dest`:
    plain (.log) ha sempre precedenza su warm (.log.zst) e solid (.tar.zst)."""
    res = archive_io.resolve_archive_path(dest, manifest_cache=manifest_cache)
    kind = res["storage_kind"]
    if kind == "missing":
        return None
    if kind in ("plain", "zst"):
        return {"kind": kind, "path": Path(res["resolved_path"])}
    if kind == "corrupt_manifest":
        return {"kind": "corrupt_manifest", "path": None,
                "manifest": None, "error": res["error"]}
    tp = Path(res["resolved_path"])
    m = _SOLID_TAR_RE.match(tp.name)
    mp = solid_manifest_path(tp.parent, m.group(1)) if m else None
    return {"kind": "solid", "path": tp, "manifest": mp,
            "entry": res["manifest_entry"]}


def _hash_stream(stream, prefix_lengths: list[int] | None = None,
                 max_bytes: int | None = None
                 ) -> tuple[int, str, dict[int, str]]:
    """Calcola in streaming (O(1) RAM) lunghezza totale, sha256 intero e
    sha256 dei prefissi richiesti in `prefix_lengths`, con cap anti-bomb."""
    limit = archive_io.MAX_DECOMPRESSED_MEMBER_BYTES if max_bytes is None else int(max_bytes)
    targets = sorted({int(n) for n in (prefix_lengths or []) if n > 0})
    if not targets:
        digest, total = archive_io.hash_stream(stream, max_bytes=limit)
        return total, digest, {}
    full_h = hashlib.sha256()
    pref_h = {n: hashlib.sha256() for n in targets}
    pref_done: dict[int, str] = {}
    total = 0
    while True:
        chunk_size = min(_STREAM_CHUNK, max(1, limit - total + 1))
        buf = stream.read(chunk_size)
        if not buf:
            break
        nxt = total + len(buf)
        if nxt > limit:
            raise ValueError(f"stream supera limite massimo {limit} byte")
        full_h.update(buf)
        for n in targets:
            if n in pref_done:
                continue
            if total < n:
                if nxt >= n:
                    pref_h[n].update(buf[:n - total])
                    pref_done[n] = pref_h[n].hexdigest()
                else:
                    pref_h[n].update(buf)
        total = nxt
    return total, full_h.hexdigest(), pref_done


def _copy_and_hash(src, dst, prefix_lengths: list[int] | None = None,
                   max_bytes: int | None = None
                   ) -> tuple[int, str, dict[int, str]]:
    limit = archive_io.MAX_DECOMPRESSED_MEMBER_BYTES if max_bytes is None else int(max_bytes)
    full_h = hashlib.sha256()
    targets = sorted({int(n) for n in (prefix_lengths or []) if n > 0})
    pref_h = {n: hashlib.sha256() for n in targets}
    pref_done: dict[int, str] = {}
    total = 0
    while True:
        chunk_size = min(_STREAM_CHUNK, max(1, limit - total + 1))
        buf = src.read(chunk_size)
        if not buf:
            break
        nxt = total + len(buf)
        if nxt > limit:
            raise ValueError(f"stream supera limite massimo {limit} byte")
        dst.write(buf)
        full_h.update(buf)
        for n in targets:
            if n in pref_done:
                continue
            if total < n:
                if nxt >= n:
                    pref_h[n].update(buf[:n - total])
                    pref_done[n] = pref_h[n].hexdigest()
                else:
                    pref_h[n].update(buf)
        total = nxt
    return total, full_h.hexdigest(), pref_done


class _HashingReader:
    def __init__(self, stream, max_bytes: int | None = None):
        self._stream = stream
        self._max_bytes = (
            archive_io.MAX_DECOMPRESSED_MEMBER_BYTES
            if max_bytes is None else int(max_bytes)
        )
        self.h = hashlib.sha256()
        self.total = 0

    def read(self, size: int = -1) -> bytes:
        data = self._stream.read(size)
        if data:
            nxt = self.total + len(data)
            if nxt > self._max_bytes:
                raise ValueError(f"stream supera limite massimo {self._max_bytes} byte")
            self.h.update(data)
            self.total = nxt
        return data


def _read_solid_member_bytes(tar_path: Path, member_name: str,
                             max_bytes: int | None = None) -> bytes | None:
    _safe_member_or_raise(member_name, tar_path.name)
    cap = (
        archive_io.MAX_DECOMPRESSED_MEMBER_BYTES
        if max_bytes is None
        else min(int(max_bytes), archive_io.MAX_DECOMPRESSED_MEMBER_BYTES)
    )
    fd = _open_nofollow(tar_path, os.O_RDONLY)
    with os.fdopen(fd, "rb") as raw_fh:
        with _zstd().open(raw_fh, "rb", options=_zstd_decomp_opts()) as zf:
            with tarfile.open(fileobj=zf, mode="r|") as tf:
                member_count = 0
                total_bytes = 0
                for member in tf:
                    member_count += 1
                    if member_count > archive_io.MAX_TAR_MEMBERS:
                        raise ValueError(f"troppi membri in {tar_path.name} (> {archive_io.MAX_TAR_MEMBERS})")
                    _safe_member_or_raise(member.name, tar_path.name)
                    if not member.isfile():
                        continue
                    if member.size > archive_io.MAX_DECOMPRESSED_MEMBER_BYTES:
                        raise ValueError(f"membro {member.name} supera limite singolo byte")
                    total_bytes += max(0, member.size)
                    if total_bytes > archive_io.MAX_DECOMPRESSED_ARCHIVE_BYTES:
                        raise ValueError(f"archivio {tar_path.name} supera limite byte decompresso")
                    if member.name == member_name:
                        if member.size > cap:
                            raise ValueError(f"{member_name} supera limite {cap} byte")
                        ef = tf.extractfile(member)
                        if ef is None:
                            return b""
                        return archive_io.read_limited(ef, max_bytes=cap, label=member_name)
    return None


def _stream_solid_member(tar_path: Path, member_name: str,
                         prefix_lengths: list[int] | None = None,
                         max_bytes: int | None = None
                         ) -> tuple[int, str, dict[int, str]] | None:
    _safe_member_or_raise(member_name, tar_path.name)
    cap = (
        archive_io.MAX_DECOMPRESSED_MEMBER_BYTES
        if max_bytes is None
        else min(int(max_bytes), archive_io.MAX_DECOMPRESSED_MEMBER_BYTES)
    )
    fd = _open_nofollow(tar_path, os.O_RDONLY)
    with os.fdopen(fd, "rb") as raw_fh:
        with _zstd().open(raw_fh, "rb", options=_zstd_decomp_opts()) as zf:
            with tarfile.open(fileobj=zf, mode="r|") as tf:
                member_count = 0
                total_bytes = 0
                for member in tf:
                    member_count += 1
                    if member_count > archive_io.MAX_TAR_MEMBERS:
                        raise ValueError(f"troppi membri in {tar_path.name} (> {archive_io.MAX_TAR_MEMBERS})")
                    _safe_member_or_raise(member.name, tar_path.name)
                    if not member.isfile():
                        continue
                    if member.size > archive_io.MAX_DECOMPRESSED_MEMBER_BYTES:
                        raise ValueError(f"membro {member.name} supera limite singolo byte")
                    total_bytes += max(0, member.size)
                    if total_bytes > archive_io.MAX_DECOMPRESSED_ARCHIVE_BYTES:
                        raise ValueError(f"archivio {tar_path.name} supera limite byte decompresso")
                    if member.name == member_name:
                        if member.size > cap:
                            raise ValueError(f"{member_name} supera limite {cap} byte")
                        ef = tf.extractfile(member)
                        if ef is None:
                            return 0, hashlib.sha256(b"").hexdigest(), {}
                        return _hash_stream(ef, prefix_lengths=prefix_lengths, max_bytes=cap)
    return None


def _read_archive_bytes(path: Path, max_bytes: int | None = None) -> bytes:
    """Legge i byte decompressi da .log, .log.zst o archive-YYYY-MM.tar.zst."""
    cap = (
        archive_io.MAX_DECOMPRESSED_MEMBER_BYTES
        if max_bytes is None
        else min(int(max_bytes), archive_io.MAX_DECOMPRESSED_MEMBER_BYTES)
    )
    if path.exists() and not path.is_symlink():
        if path.name.endswith(".zst") and not _SOLID_TAR_RE.match(path.name):
            fd = _open_nofollow(path, os.O_RDONLY)
            with os.fdopen(fd, "rb") as raw_fh:
                with _zstd().open(raw_fh, "rb", options=_zstd_decomp_opts()) as zf:
                    return archive_io.read_limited(zf, max_bytes=cap, label=path.name)
        return archive_io.read_file_limited(path, max_bytes=cap)
    loc = locate_archive(path)
    if loc is None:
        raise FileNotFoundError(str(path))
    if loc["kind"] == "corrupt_manifest":
        raise ArchiveDivergence("corrupt", loc["error"], str(path))
    if loc["kind"] == "zst":
        fd = _open_nofollow(loc["path"], os.O_RDONLY)
        with os.fdopen(fd, "rb") as raw_fh:
            with _zstd().open(raw_fh, "rb", options=_zstd_decomp_opts()) as zf:
                return archive_io.read_limited(zf, max_bytes=cap, label=loc["path"].name)
    if loc["kind"] == "solid":
        label = loc["manifest"].name if loc.get("manifest") else loc["path"].name
        entry_bytes, _ = _validate_manifest_entry(path.name, loc["entry"], label=label)
        member_cap = min(entry_bytes, cap)
        with _solid_lock(loc["path"], exclusive=False):
            data = _read_solid_member_bytes(loc["path"], path.name, max_bytes=member_cap)
        if data is None:
            raise FileNotFoundError(f"{path.name} non trovato in {loc['path']}")
        return data
    return archive_io.read_file_limited(loc["path"], max_bytes=cap)


def read_segments(path: Path) -> list[dict]:
    """Tutti i segmenti completi dell'archivio, dal file (per --verify e per i
    test), leggendo in modo trasparente .log, .log.zst e archivi solidi. I
    byte prima del primo header (archivi scritti prima del round 3) non sono
    segmenti e non vengono restituiti."""
    data = _read_archive_bytes(path)
    first = data.find(b"===== vivamem-segment ")
    if first < 0:
        return []
    segs, _ = parse_segments(data[first:], base=first)
    return segs


# ------------------------------------------------------------------ I/O raw

def _fsync_dir(path: Path) -> None:
    archive_io.fsync_dir(path)


def _append_bytes(dest: Path, data: bytes) -> int:
    """Append + fsync. Separato perche' i test ci iniettano il crash (prima,
    a meta', dopo). Restituisce la dimensione del file dopo l'append."""
    created = not dest.exists()
    fd = _open_nofollow(dest, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
    try:
        view = memoryview(data)
        while len(view):
            n = os.write(fd, view)
            if n <= 0:
                raise OSError(errno.EIO, f"short write to {dest}")
            view = view[n:]
        os.fsync(fd)
        size = os.fstat(fd).st_size
    finally:
        os.close(fd)
    if created:
        _fsync_dir(dest.parent)
    try:
        os.chmod(dest, stat.S_IRUSR | stat.S_IWUSR)
    except Exception:
        pass
    return size


def _quarantine_tail(dest: Path, committed: int, size: int, seq: int, now: float) -> Path:
    """Coda mai registrata (append interrotto): copiata a parte in streaming
    con limite anti-bomb, poi il file torna alla lunghezza registrata."""
    tail_len = size - committed
    if tail_len < 0:
        raise ValueError(f"tail_len negativo: {tail_len}")
    if tail_len > archive_io.MAX_DECOMPRESSED_MEMBER_BYTES:
        raise ValueError(
            f"coda non registrata supera limite {archive_io.MAX_DECOMPRESSED_MEMBER_BYTES} byte ({tail_len})"
        )
    side = dest.with_name(f"{dest.stem}.partial-{seq}-{int(now)}.raw")
    src_fd = _open_nofollow(dest, os.O_RDONLY)
    dst_fd = _open_nofollow(side, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
    try:
        with os.fdopen(src_fd, "rb") as src_f:
            src_fd = -1
            src_f.seek(committed)
            left = tail_len
            while left > 0:
                buf = src_f.read(min(_STREAM_CHUNK, left))
                if not buf:
                    break
                view = memoryview(buf)
                while len(view):
                    n = os.write(dst_fd, view)
                    if n <= 0:
                        raise OSError(errno.EIO, f"short write to {side}")
                    view = view[n:]
                left -= len(buf)
        os.fsync(dst_fd)
    finally:
        if src_fd >= 0:
            os.close(src_fd)
        os.close(dst_fd)
    tr_fd = _open_nofollow(dest, os.O_RDWR)
    try:
        with os.fdopen(tr_fd, "r+b") as f:
            tr_fd = -1
            f.truncate(committed)
            f.flush()
            os.fsync(f.fileno())
    finally:
        if tr_fd >= 0:
            os.close(tr_fd)
    return side


def _prefix_sha(dest: Path, length: int) -> str:
    fd = _open_nofollow(dest, os.O_RDONLY)
    with os.fdopen(fd, "rb") as f:
        digest, _ = archive_io.hash_stream(
            f,
            limit=max(0, int(length)),
            max_bytes=max(archive_io.MAX_DECOMPRESSED_MEMBER_BYTES, int(length)),
        )
    return digest


def _sweep_lock_path(transcripts_dir: Path) -> Path:
    return transcripts_dir / ".lock-sweep.lock"


@contextmanager
def _acquire_lock_file_safe(lock: Path, *, exclusive: bool = True,
                            timeout_s: float = _DEFAULT_LOCK_TIMEOUT_S):
    """Loop POSIX inode-safe: open(O_CREAT|O_NOFOLLOW) -> flock_with_timeout ->
    verifica fstat == lstat (ripete se unlinkato/sostituito durante l'attesa)."""
    deadline = time.monotonic() + max(0.0, timeout_s)
    lock_flag = fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError(f"flock timeout su {lock.name} dopo {timeout_s:.1f}s")
        fd = _open_nofollow(lock, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            try:
                os.fchmod(fd, 0o600)
            except OSError:
                pass
            archive_io.flock_with_timeout(fd, lock_flag, timeout_s=remaining)
            fst = os.fstat(fd)
            try:
                lst = os.lstat(str(lock))
            except FileNotFoundError:
                continue
            if (stat.S_ISLNK(lst.st_mode)
                    or fst.st_ino != lst.st_ino
                    or fst.st_dev != lst.st_dev):
                continue
            yield fd
            return
        finally:
            os.close(fd)


@contextmanager
def _sweep_lock(transcripts_dir: Path, timeout_s: float = _DEFAULT_LOCK_TIMEOUT_S):
    """Lock di directory per coordinare _remove_orphan_lock() e lo sweep finale.
    Lock foglia: non acquisire mai _solid_lock o lock bloccanti mentre tenuto."""
    lock = _sweep_lock_path(transcripts_dir)
    with _acquire_lock_file_safe(lock, exclusive=True, timeout_s=timeout_s):
        yield


@contextmanager
def _archive_lock(dest: Path, timeout_s: float = _DEFAULT_LOCK_TIMEOUT_S):
    """Un ingest per archivio alla volta, anche fra processi (PreCompact e
    SessionEnd possono sovrapporsi), inode-safe contro _remove_orphan_lock()."""
    lock = dest.with_name(dest.name + ".lock")
    with _acquire_lock_file_safe(lock, exclusive=True, timeout_s=timeout_s):
        yield


def _try_acquire_lock_fd(dest: Path) -> int | None:
    """Acquisisce LOCK_EX non bloccante su <dest>.lock verificando fstat==lstat;
    None se gia' occupato."""
    lock = dest.with_name(dest.name + ".lock")
    for _ in range(8):
        fd = _open_nofollow(lock, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            try:
                os.fchmod(fd, 0o600)
            except OSError:
                pass
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            fst = os.fstat(fd)
            try:
                lst = os.lstat(str(lock))
            except FileNotFoundError:
                os.close(fd)
                continue
            if (stat.S_ISLNK(lst.st_mode)
                    or fst.st_ino != lst.st_ino
                    or fst.st_dev != lst.st_dev):
                os.close(fd)
                continue
            return fd
        except BlockingIOError:
            os.close(fd)
            return None
        except OSError as e:
            os.close(fd)
            if e.errno in (errno.EAGAIN, errno.EACCES):
                return None
            raise
    return None


def _is_lock_held(dest: Path) -> bool:
    """Verifica senza creare file di lock se <dest>.lock e' attualmente tenuto."""
    lock = dest.with_name(dest.name + ".lock")
    if not lock.exists():
        return False
    try:
        fd = _open_nofollow(lock, os.O_RDONLY)
    except FileNotFoundError:
        return False
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            fcntl.flock(fd, fcntl.LOCK_UN)
        except BlockingIOError:
            return True
        except OSError as e:
            if e.errno in (errno.EAGAIN, errno.EACCES):
                return True
            raise
        return False
    finally:
        os.close(fd)


@contextmanager
def _solid_lock(archive_path: Path, exclusive: bool = True,
                timeout_s: float = _DEFAULT_LOCK_TIMEOUT_S):
    """Lock inode-safe con timeout su un archivio mensile solid .tar.zst.
    In sola lettura (exclusive=False), apre <tar>.lock in O_RDONLY|O_NOFOLLOW
    con LOCK_SH solo se esiste gia' (non crea mai file .lock)."""
    lock = archive_path.with_name(archive_path.name + ".lock")
    if not exclusive:
        deadline = time.monotonic() + max(0.0, timeout_s)
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError(f"flock timeout su {lock.name} dopo {timeout_s:.1f}s")
            try:
                fd = _open_nofollow(lock, os.O_RDONLY)
            except FileNotFoundError:
                yield
                return
            try:
                archive_io.flock_with_timeout(fd, fcntl.LOCK_SH, timeout_s=remaining)
                fst = os.fstat(fd)
                try:
                    lst = os.lstat(str(lock))
                except FileNotFoundError:
                    yield
                    return
                if (stat.S_ISLNK(lst.st_mode)
                        or fst.st_ino != lst.st_ino
                        or fst.st_dev != lst.st_dev):
                    continue
                yield
                return
            finally:
                os.close(fd)
    with _acquire_lock_file_safe(lock, exclusive=True, timeout_s=timeout_s):
        yield


def _remove_orphan_lock(canonical: Path, held_fd: int | None = None,
                        require_empty: bool = False,
                        _sweep_locked: bool = False) -> bool:
    """Rimuove <canonical>.lock coordinandosi via .lock-sweep.lock se non e'
    tenuto da nessun processo (o con held_fd gia' lockato verificando inode)."""
    lock = canonical.with_name(canonical.name + ".lock")
    if not _sweep_locked:
        with _sweep_lock(canonical.parent):
            return _remove_orphan_lock(
                canonical, held_fd=held_fd, require_empty=require_empty,
                _sweep_locked=True,
            )
    if not lock.exists() or lock.is_symlink():
        return False
    if held_fd is not None:
        try:
            fst = os.fstat(held_fd)
            lst = os.lstat(str(lock))
        except FileNotFoundError:
            return False
        if (stat.S_ISLNK(lst.st_mode)
                or fst.st_ino != lst.st_ino
                or fst.st_dev != lst.st_dev):
            return False
        if require_empty and lst.st_size != 0:
            return False
        try:
            lock.unlink()
            return True
        except OSError:
            return False
    try:
        fd = _open_nofollow(lock, os.O_RDONLY)
    except OSError:
        return False
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except (BlockingIOError, OSError):
            return False
        try:
            fst = os.fstat(fd)
            lst = os.lstat(str(lock))
        except FileNotFoundError:
            return False
        if (stat.S_ISLNK(lst.st_mode)
                or fst.st_ino != lst.st_ino
                or fst.st_dev != lst.st_dev):
            return False
        if require_empty and lst.st_size != 0:
            return False
        try:
            lock.unlink()
            return True
        except OSError:
            return False
    finally:
        os.close(fd)


def _open_files_lsof(transcripts_dir: Path) -> set[Path]:
    """Ritorna l'insieme dei file aperti sotto `transcripts_dir` (entrambi i
    path raw e resolved). Fail-closed: solleva RuntimeError se lsof manca o
    ritorna un errore reale (exit code diverso da 0/1, stderr su rc=1 o OSError)."""
    if not transcripts_dir.exists():
        return set()
    lsof_bin = shutil.which("lsof") or (
        "/usr/sbin/lsof" if os.path.exists("/usr/sbin/lsof") else None
    )
    if not lsof_bin:
        raise RuntimeError("lsof non disponibile: impossibile verificare i file aperti")
    try:
        res = subprocess.run(
            [lsof_bin, "-n", "-P", "-Fn", "+d", str(transcripts_dir)],
            capture_output=True, text=True, timeout=15,
        )
    except (OSError, subprocess.SubprocessError) as e:
        raise RuntimeError(f"esecuzione lsof fallita: {e}") from e
    if res.returncode not in (0, 1):
        raise RuntimeError(
            f"lsof terminato con exit code {res.returncode}: {res.stderr.strip()}"
        )
    if res.returncode == 1 and res.stderr.strip():
        raise RuntimeError(f"lsof ha segnalato un errore: {res.stderr.strip()}")
    opened: set[Path] = set()
    for line in res.stdout.splitlines():
        if line.startswith("n") and len(line) > 1:
            p = Path(line[1:])
            opened.add(p)
            try:
                opened.add(p.resolve())
            except OSError:
                pass
    return opened


def _transcript_index_exists(mem, session_id: str) -> bool:
    """RAW-09: controlla l'esistenza dell'indice di sessione sia nel DB caldo
    (`episodes`) sia nell'archivio freddo (`bulk_episodes`), senza rompersi
    su DB `:memory:` o quando `bulk_archive.db` non esiste."""
    if mem.con.execute(
        "SELECT 1 FROM episodes WHERE session_id=? AND tier='bulk' "
        "AND tags LIKE '%transcript-index%' LIMIT 1",
        (session_id,),
    ).fetchone():
        return True
    bulk_con = getattr(mem, "_bulk_con", None)
    if callable(bulk_con):
        bcon = bulk_con()
        if bcon is not None:
            try:
                return bool(bcon.execute(
                    "SELECT 1 FROM bulk_episodes WHERE session_id=? AND tier='bulk' "
                    "AND tags LIKE '%transcript-index%' LIMIT 1",
                    (session_id,),
                ).fetchone())
            except sqlite3.OperationalError:
                return False
    return False


def _validate_rows_against_digest(rows: list[dict], total_bytes: int,
                                  prefix_shas: dict[int, str],
                                  dest: Path) -> tuple[str, str] | None:
    committed = max((int(r["archive_bytes"] or 0) for r in rows), default=0)
    if committed > 0 and total_bytes < committed:
        return "truncated", f"{committed - total_bytes} byte mancanti"
    for r in rows:
        rb = int(r["archive_bytes"] or 0)
        rsha = r["archive_sha256"]
        if rsha and rb:
            got = prefix_shas.get(rb)
            if got != rsha:
                return (
                    "corrupt",
                    f"sha256 dei primi {rb} byte diverso dal registro "
                    f"(sessione {r['session_id']})",
                )
    return None


def _rows_for_archive(mem, dest: Path) -> list[dict]:
    if mem is None:
        return []
    candidates = {str(dest)}
    try:
        candidates.add(str(dest.resolve()))
    except OSError:
        pass
    seen: set[tuple[str, str]] = set()
    rows: list[dict] = []
    for c in candidates:
        for r in mem.con.execute("SELECT * FROM raw_sources WHERE archive_path=?", (c,)):
            d = dict(r)
            key = (d["session_id"], d["transcript_path"])
            if key not in seen:
                seen.add(key)
                rows.append(d)
    return rows


def restore_archive_if_needed(mem, dest: Path, now: float | None = None) -> dict | None:
    """Se `dest` e' stato compresso (.log.zst o archive-YYYY-MM.tar.zst), lo
    ripristina atomicamente in chiaro verificando byte count e SHA-256 prima
    di ogni append/commit."""
    if dest.exists():
        return None
    loc = locate_archive(dest)
    if loc is None or loc["kind"] == "plain":
        return None
    now = now if now is not None else _now()
    if loc["kind"] == "corrupt_manifest":
        if mem is not None:
            _set_state(mem, dest, "corrupt", loc["error"], now)
        raise ArchiveDivergence("corrupt", loc["error"], str(dest))
    z = _zstd()
    decomp_opts = _zstd_decomp_opts()
    rows = _ledger(mem, dest)["rows"] if mem is not None else []
    prefix_lengths = [int(r["archive_bytes"]) for r in rows
                      if r.get("archive_sha256") and r.get("archive_bytes")]
    tmp = dest.with_name(f"{dest.name}.restore-{os.getpid()}-{int(now)}.tmp")
    fd = _open_nofollow(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    total_bytes = 0
    full_sha = ""
    prefix_shas: dict[int, str] = {}
    mtime: float | None = None
    try:
        with os.fdopen(fd, "wb") as out_f:
            if loc["kind"] == "zst":
                src_path = loc["path"]
                mtime = src_path.stat().st_mtime
                try:
                    sfd = _open_nofollow(src_path, os.O_RDONLY)
                    with os.fdopen(sfd, "rb") as raw_src:
                        with z.open(raw_src, "rb", options=decomp_opts) as zf:
                            total_bytes, full_sha, prefix_shas = _copy_and_hash(
                                zf, out_f, prefix_lengths=prefix_lengths,
                                max_bytes=archive_io.MAX_DECOMPRESSED_MEMBER_BYTES)
                except (z.ZstdError, EOFError, OSError, ValueError) as e:
                    raise ArchiveDivergence(
                        "corrupt", f"decompressione {src_path.name} fallita: {e}", str(dest))
            else:
                tar_path = loc["path"]
                entry = loc["entry"]
                label = loc["manifest"].name if loc.get("manifest") else tar_path.name
                try:
                    entry_bytes, entry_sha = _validate_manifest_entry(dest.name, entry, label=label)
                    _safe_member_or_raise(dest.name, tar_path.name)
                except ValueError as e:
                    raise ArchiveDivergence("corrupt", str(e), str(dest))
                member_cap = min(entry_bytes, archive_io.MAX_DECOMPRESSED_MEMBER_BYTES)
                if not tar_path.exists():
                    raise ArchiveDivergence(
                        "missing", f"archivio solido {tar_path.name} assente", str(dest))
                mtime = entry.get("mtime")
                found = False
                try:
                    with _solid_lock(tar_path, exclusive=False):
                        tfd = _open_nofollow(tar_path, os.O_RDONLY)
                        with os.fdopen(tfd, "rb") as raw_tar:
                            with z.open(raw_tar, "rb", options=decomp_opts) as zf:
                                with tarfile.open(fileobj=zf, mode="r|") as tf:
                                    member_count = 0
                                    seen_total = 0
                                    for member in tf:
                                        member_count += 1
                                        if member_count > archive_io.MAX_TAR_MEMBERS:
                                            raise ValueError(
                                                f"troppi membri in {tar_path.name} (> {archive_io.MAX_TAR_MEMBERS})"
                                            )
                                        _safe_member_or_raise(member.name, tar_path.name)
                                        if not member.isfile():
                                            continue
                                        if member.size > archive_io.MAX_DECOMPRESSED_MEMBER_BYTES:
                                            raise ValueError(f"membro {member.name} supera limite singolo byte")
                                        seen_total += max(0, member.size)
                                        if seen_total > archive_io.MAX_DECOMPRESSED_ARCHIVE_BYTES:
                                            raise ValueError(f"archivio {tar_path.name} supera limite decompresso")
                                        if member.name == dest.name:
                                            if member.size > member_cap:
                                                raise ValueError(f"{dest.name} supera limite {member_cap} byte")
                                            ef = tf.extractfile(member)
                                            if ef is None:
                                                total_bytes = 0
                                                full_sha = hashlib.sha256(b"").hexdigest()
                                                prefix_shas = {}
                                            else:
                                                total_bytes, full_sha, prefix_shas = _copy_and_hash(
                                                    ef, out_f, prefix_lengths=prefix_lengths,
                                                    max_bytes=member_cap)
                                            found = True
                                            break
                except (z.ZstdError, tarfile.TarError, EOFError, OSError, ValueError) as e:
                    raise ArchiveDivergence(
                        "corrupt", f"lettura {tar_path.name} fallita: {e}", str(dest))
                if not found:
                    raise ArchiveDivergence(
                        "missing", f"{dest.name} assente in {tar_path.name}", str(dest))
                if total_bytes != entry_bytes:
                    raise ArchiveDivergence(
                        "corrupt",
                        f"dimensione {total_bytes} != manifest {entry_bytes} in {tar_path.name}",
                        str(dest))
                if full_sha != entry_sha:
                    raise ArchiveDivergence(
                        "corrupt",
                        f"sha256 diverso dal manifest in {tar_path.name}",
                        str(dest))
            out_f.flush()
            os.fsync(out_f.fileno())
        bad = _validate_rows_against_digest(rows, total_bytes, prefix_shas, dest)
        if bad is not None:
            st, detail = bad
            if mem is not None:
                _set_state(mem, dest, st, detail, now)
            raise ArchiveDivergence(st, detail, str(dest))
        if mtime is not None:
            try:
                os.utime(tmp, (mtime, mtime))
            except OSError:
                pass
        os.chmod(tmp, stat.S_IRUSR | stat.S_IWUSR)
        os.replace(tmp, dest)
        _fsync_dir(dest.parent)
    except Exception:
        try:
            tmp.unlink()
        except OSError:
            pass
        raise
    if loc["kind"] == "zst":
        try:
            loc["path"].unlink()
            _fsync_dir(dest.parent)
        except OSError:
            pass
    return {"restored_from": loc["kind"], "source": str(loc["path"]),
            "bytes": total_bytes, "sha256": full_sha}


# ----------------------------------------------------------------- registro

def _ledger(mem, dest: Path) -> dict:
    rows = [dict(r) for r in mem.con.execute(
        "SELECT * FROM raw_sources WHERE archive_path=?", (str(dest),))]
    committed = max((r["archive_bytes"] for r in rows), default=0)
    seq = mem.con.execute("SELECT COALESCE(MAX(seq),0) FROM raw_segments "
                          "WHERE archive_path=?", (str(dest),)).fetchone()[0]
    return {"rows": rows, "committed": committed, "seq": int(seq)}


def _set_state(mem, dest: Path, state: str, error: str | None, now: float) -> None:
    assert state in ARCHIVE_STATES
    with mem.write():
        mem.con.execute(
            "UPDATE raw_sources SET archive_state=?, archive_error=?, "
            "archive_checked_at=? WHERE archive_path=?",
            (state, error, now, str(dest)))


def _commit_segment(mem, *, session_id: str, transcript_path: str, agent: str,
                    dest: Path, seq: int, header: str, body: bytes,
                    offset_from: int, offset_to: int, archive_start: int,
                    archive_end: int, event: str, now: float) -> dict:
    """La transazione DB di un segmento gia' sul disco. Separata perche' i
    test iniettano qui il crash 'dopo append, prima del commit'."""
    from core import MAX_CONTENT_CHARS, content_sha, redact
    restore_archive_if_needed(mem, dest, now=now)
    raw_delta = body.decode("utf-8", "replace")
    if raw_delta.endswith("\n"):
        raw_delta = raw_delta[:-1]
    redacted, n_red = redact(raw_delta)
    chunks = chunk_messages(redacted.split("\n")) if redacted else []
    sid12 = (session_id or "na")[:12]
    file_sha = _prefix_sha(dest, archive_end)
    new_chunks = 0
    with mem.write():
        row = mem.con.execute(
            "SELECT id FROM raw_sources WHERE session_id=? AND transcript_path=?",
            (session_id, transcript_path)).fetchone()
        if not row:
            mem.con.execute(
                "INSERT INTO raw_sources (session_id, agent, transcript_path, "
                "archive_path, ingested_offset, archive_bytes, created_at, updated_at) "
                "VALUES (?,?,?,?,0,0,?,?)",
                (session_id, agent, transcript_path, str(dest), now, now))
        for c in chunks:
            c_norm = (c or "").strip()
            if not c_norm:
                continue
            c_norm, _ = redact(c_norm)
            parts = ([c_norm] if len(c_norm) <= MAX_CONTENT_CHARS
                     else [c_norm[i:i + MAX_CONTENT_CHARS]
                           for i in range(0, len(c_norm), MAX_CONTENT_CHARS)])
            if len(parts) == 1:
                sha = content_sha(parts[0])
                if mem.bulk_episode_exists(session_id, sha):
                    continue
                mem.remember_ex(parts[0], agent=agent, kind="event",
                                tags=["session-dump", "transcript-chunk"],
                                importance=0.1, tier="bulk", session_id=session_id,
                                source_kind="transcript", overflow="split")
                new_chunks += 1
            else:
                if all(mem.bulk_episode_exists(session_id, content_sha(p)) for p in parts):
                    continue
                parent_id = None
                for idx_p, p in enumerate(parts):
                    if mem.bulk_episode_exists(session_id, content_sha(p)):
                        continue
                    ptags = ["session-dump", "transcript-chunk"]
                    if idx_p > 0:
                        ptags.append("continuation")
                    res_p = mem.remember_ex(
                        p, agent=agent, kind="event", tags=ptags,
                        importance=0.1, tier="bulk", session_id=session_id,
                        source_kind="transcript", overflow="split",
                        parent_episode_id=parent_id)
                    if parent_id is None:
                        parent_id = res_p["episode_id"]
                    new_chunks += 1
        # RAW-09: indice per sessione, una volta sola (DB caldo + bulk_archive.db)
        if not _transcript_index_exists(mem, session_id):
            mem.remember_ex(
                f"[indice transcript sessione {sid12}, agente {agent}] "
                f"archivio originale: {dest} (0600, non redatto)\n"
                f"Recupero: memory_search_transcripts(query, session_id) sui "
                f"chunk redatti, oppure lettura diretta del file.",
                agent=agent, kind="event",
                tags=["transcript-index", "session-dump"], importance=0.1,
                tier="bulk", session_id=session_id, source_kind="transcript")
        mem.con.execute(
            "INSERT INTO raw_segments (session_id, transcript_path, archive_path, "
            "seq, offset_from, offset_to, archive_start, archive_end, header, "
            "body_sha256, body_bytes, event, created_at) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (session_id, transcript_path, str(dest), seq, offset_from, offset_to,
             archive_start, archive_end, header, hashlib.sha256(body).hexdigest(),
             len(body), event, now))
        mem.con.execute(
            "UPDATE raw_sources SET ingested_offset=?, chunks=chunks+?, "
            "redactions=redactions+?, last_event=?, updated_at=?, "
            "archive_bytes=?, archive_sha256=?, segments=?, archive_state='ok', "
            "archive_error=NULL, archive_checked_at=? "
            "WHERE session_id=? AND transcript_path=?",
            (offset_to, new_chunks, n_red, event, now, archive_end, file_sha, seq,
             now, session_id, transcript_path))
    return {"chunks": new_chunks, "redactions": n_red, "archive_bytes": archive_end}


# ------------------------------------------------------------------- ripresa

def reconcile(mem, dest: Path, session_id: str, transcript_path: str, agent: str,
              now: float | None = None) -> dict:
    """Passo c del protocollo. Restituisce {state, adopted, quarantined}."""
    now = now if now is not None else _now()
    led = _ledger(mem, dest)
    committed, seq = led["committed"], led["seq"]
    out = {"state": "ok", "adopted": [], "quarantined": None, "committed": committed}
    size = dest.stat().st_size if dest.exists() else None
    if size is None:
        if committed > 0:
            _set_state(mem, dest, "missing", f"registrati {committed} byte, file assente", now)
            raise ArchiveDivergence("missing", f"registrati {committed} byte, file assente",
                                    str(dest))
        return out
    if size < committed:
        detail = f"registrati {committed} byte, sul disco {size}"
        _set_state(mem, dest, "truncated", detail, now)
        raise ArchiveDivergence("truncated", detail, str(dest))
    if size == committed:
        if led["rows"] and any(r["archive_state"] != "ok" for r in led["rows"]):
            _set_state(mem, dest, "ok", None, now)
        return out
    # coda oltre i byte registrati: mai riconosciuta dal DB
    tail_len = size - committed
    if tail_len > archive_io.MAX_DECOMPRESSED_MEMBER_BYTES:
        detail = f"coda non registrata oltre limite ({tail_len} byte)"
        _set_state(mem, dest, "corrupt", detail, now)
        raise ArchiveDivergence("corrupt", detail, str(dest))
    rfd = _open_nofollow(dest, os.O_RDONLY)
    with os.fdopen(rfd, "rb") as f:
        f.seek(committed)
        tail = archive_io.read_limited(f, max_bytes=tail_len, label=f"{dest.name} tail")
    segs, used = parse_segments(tail, base=committed)
    my_src = _src_tag(transcript_path)
    by_src = {_src_tag(r["transcript_path"]): r for r in led["rows"]}
    for s in segs:
        # a chi appartiene: alla riga (sessione, transcript) con quel src
        owner = by_src.get(s["src"])
        if owner is None and s["src"] == my_src:
            owner = {"transcript_path": transcript_path, "ingested_offset": 0}
        if (owner is None or s["seq"] != seq + 1
                or s["offset_from"] != owner["ingested_offset"]):
            used = s["archive_start"] - committed
            break
        _commit_segment(mem, session_id=session_id,
                        transcript_path=owner["transcript_path"], agent=agent,
                        dest=dest, seq=s["seq"], header=s["header"], body=s["body"],
                        offset_from=s["offset_from"], offset_to=s["offset_to"],
                        archive_start=s["archive_start"], archive_end=s["archive_end"],
                        event=s["event"], now=now)
        owner["ingested_offset"] = s["offset_to"]
        seq = s["seq"]
        committed = s["archive_end"]
        out["adopted"].append({"seq": s["seq"], "bytes": s["bytes"],
                               "tx": [s["offset_from"], s["offset_to"]]})
    out["committed"] = committed
    if committed < size:
        with open(dest, "rb") as f:
            f.seek(committed)
            head = f.read(len(_MARKER))
        if head == _MARKER[:len(head)]:
            # Inizia come un segmento ma non lo e' per intero: append
            # interrotto. Mai riconosciuta dal registro: da parte, non via.
            side = _quarantine_tail(dest, committed, size, seq + 1, now)
            out["quarantined"] = {"bytes": size - committed, "path": str(side)}
            if led["rows"]:
                _set_state(mem, dest, "ok",
                           f"coda di {size - committed} byte non registrata messa in "
                           f"{side.name}", now)
        else:
            # Byte scritti prima del round 3 (o da altro) senza cornice: sono
            # originale e restano dove sono; il prossimo segmento parte dopo.
            out["legacy_bytes"] = size - committed
            out["committed"] = size
    return out


# -------------------------------------------------------------------- ingest

def ingest(mem, transcript_path: str, session_id: str, agent: str,
           event: str, trigger: str = "", transcripts_dir: Path = TRANSCRIPTS
           ) -> dict:
    """Un delta del transcript -> archivio raw + chunk redatti + registro.
    Restituisce i contatori; con nessuna riga nuova non scrive nulla."""
    now = _now()
    transcripts_dir.mkdir(parents=True, exist_ok=True)
    try:
        os.chmod(transcripts_dir, stat.S_IRWXU)
    except Exception:
        pass
    dest = archive_path_for(transcripts_dir, agent, session_id)
    with _archive_lock(dest):
        restore_archive_if_needed(mem, dest, now=now)
        rec = reconcile(mem, dest, session_id, transcript_path, agent, now)
        row = mem.con.execute(
            "SELECT * FROM raw_sources WHERE session_id=? AND transcript_path=?",
            (session_id, transcript_path)).fetchone()
        offset = row["ingested_offset"] if row else 0
        led = _ledger(mem, dest)
        seq = led["seq"] + 1
        committed = rec["committed"]   # = dimensione del file dopo la ripresa

        messages, end = [], offset
        for role, text, pos in iter_transcript(transcript_path, offset):
            end = pos
            if role and text:
                messages.append(f"[{role}] {text}")
        if end <= offset:
            return {"status": "no_new_lines", "offset": offset, "chunks": 0,
                    "archive": str(dest), "recovered": rec["adopted"],
                    "quarantined": rec["quarantined"]}
        raw_delta = "\n".join(messages)
        body = raw_delta.encode("utf-8") + b"\n"
        header = build_header(seq, event, trigger, now, offset, end,
                              _src_tag(transcript_path), body)

        # (1) file: append + fsync. (2) DB. Mai il contrario.
        size = _append_bytes(dest, header + body)
        res = _commit_segment(mem, session_id=session_id, transcript_path=transcript_path,
                              agent=agent, dest=dest, seq=seq,
                              header=header.decode("ascii"), body=body,
                              offset_from=offset, offset_to=end,
                              archive_start=committed, archive_end=size,
                              event=event, now=now)
    return {"status": "ok", "offset_from": offset, "offset_to": end,
            "chunks": res["chunks"], "redactions": res["redactions"],
            "archive": str(dest), "archive_bytes": size, "segment": seq,
            "recovered": rec["adopted"], "quarantined": rec["quarantined"]}


# ---------------------------------------------------------- compressione fredda

def _atomic_write_json(path: Path, data: dict) -> None:
    archive_io.write_atomic_json(path, data, mode=0o600)


def _stat_sig(st: os.stat_result) -> tuple[int, int, int]:
    return (st.st_ino, st.st_size, st.st_mtime_ns)


def _prefix_sha_cand(cand: dict, length: int) -> str:
    left = int(length)
    if left <= 0:
        return hashlib.sha256(b"").hexdigest()
    if cand["is_zst"]:
        fd = _open_nofollow(cand["path"], os.O_RDONLY)
        with os.fdopen(fd, "rb") as raw_fh:
            with _zstd().open(raw_fh, "rb", options=_zstd_decomp_opts()) as stream:
                digest, _ = archive_io.hash_stream(
                    stream, limit=left, max_bytes=max(archive_io.MAX_DECOMPRESSED_MEMBER_BYTES, left))
                return digest
    else:
        fd = _open_nofollow(cand["path"], os.O_RDONLY)
        with os.fdopen(fd, "rb") as stream:
            digest, _ = archive_io.hash_stream(
                stream, limit=left, max_bytes=max(archive_io.MAX_DECOMPRESSED_MEMBER_BYTES, left))
            return digest


def _compress_one_warm(mem, src: Path, now: float) -> dict:
    """Comprime atomicamente un .log chiuso (7-30g) in .log.zst livello 19,
    verifica byte count e SHA-256 decompressi e rimuove il .log originale.
    Per file <= 16 MiB usa zstd.compress() cosi' l'header include decompressed_size."""
    z = _zstd()
    warm_opts = _zstd_warm_opts()
    decomp_opts = _zstd_decomp_opts()
    zst_dest = warm_path_for(src)
    tmp = src.with_name(f"{src.name}.zst.tmp-{os.getpid()}-{int(now)}")
    fd = _try_acquire_lock_fd(src)
    if fd is None:
        return {"status": "skipped_locked", "file": str(src)}
    try:
        if not src.exists() or src.is_symlink():
            return {"status": "skipped_missing", "file": str(src)}
        st_before = src.stat()
        rows = _rows_for_archive(mem, src)
        prefix_lengths = [int(r["archive_bytes"]) for r in rows
                          if r.get("archive_sha256") and r.get("archive_bytes")]
        tmp_fd = _open_nofollow(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        try:
            if st_before.st_size <= _WARM_INMEM_LIMIT:
                raw_bytes = archive_io.read_file_limited(src, max_bytes=_WARM_INMEM_LIMIT)
                raw_len = len(raw_bytes)
                raw_sha = hashlib.sha256(raw_bytes).hexdigest()
                raw_prefs = {
                    int(n): hashlib.sha256(raw_bytes[:int(n)]).hexdigest()
                    for n in prefix_lengths if 0 < int(n) <= raw_len
                }
                bad = _validate_rows_against_digest(rows, raw_len, raw_prefs, src)
                if bad is not None:
                    os.close(tmp_fd)
                    try:
                        tmp.unlink()
                    except OSError:
                        pass
                    st_name, detail = bad
                    return {"status": "error", "file": str(src),
                            "error": f"{st_name}: {detail}"}
                compressed = z.compress(raw_bytes, options=warm_opts)
                with os.fdopen(tmp_fd, "wb") as raw_out:
                    raw_out.write(compressed)
                    raw_out.flush()
                    os.fsync(raw_out.fileno())
            else:
                with os.fdopen(tmp_fd, "wb") as raw_out:
                    with z.open(raw_out, "wb", options=warm_opts) as zout:
                        sfd = _open_nofollow(src, os.O_RDONLY)
                        with os.fdopen(sfd, "rb") as fin:
                            raw_len, raw_sha, raw_prefs = _copy_and_hash(
                                fin, zout, prefix_lengths=prefix_lengths,
                                max_bytes=archive_io.MAX_DECOMPRESSED_MEMBER_BYTES)
                    raw_out.flush()
                    os.fsync(raw_out.fileno())
                bad = _validate_rows_against_digest(rows, raw_len, raw_prefs, src)
                if bad is not None:
                    try:
                        tmp.unlink()
                    except OSError:
                        pass
                    st_name, detail = bad
                    return {"status": "error", "file": str(src),
                            "error": f"{st_name}: {detail}"}
            # Verifica round-trip completa prima di sostituire/cancellare.
            vfd = _open_nofollow(tmp, os.O_RDONLY)
            with os.fdopen(vfd, "rb") as vraw:
                with z.open(vraw, "rb", options=decomp_opts) as zin:
                    dec_len, dec_sha, dec_prefs = _hash_stream(
                        zin, prefix_lengths=prefix_lengths,
                        max_bytes=max(raw_len, archive_io.MAX_DECOMPRESSED_MEMBER_BYTES))
            if dec_len != raw_len or dec_sha != raw_sha:
                try:
                    tmp.unlink()
                except OSError:
                    pass
                return {"status": "error", "file": str(src),
                        "error": f"round-trip mismatch: {dec_len}!={raw_len} o sha diverso"}
            bad_dec = _validate_rows_against_digest(rows, dec_len, dec_prefs, src)
            if bad_dec is not None:
                try:
                    tmp.unlink()
                except OSError:
                    pass
                st_name, detail = bad_dec
                return {"status": "error", "file": str(src),
                        "error": f"post-decompress {st_name}: {detail}"}
            st_after = src.stat()
            if _stat_sig(st_after) != _stat_sig(st_before):
                try:
                    tmp.unlink()
                except OSError:
                    pass
                return {"status": "skipped_changed", "file": str(src)}
            try:
                os.utime(tmp, (st_before.st_atime, st_before.st_mtime))
            except OSError:
                pass
            os.chmod(tmp, stat.S_IRUSR | stat.S_IWUSR)
            zst_bytes = tmp.stat().st_size
            os.replace(tmp, zst_dest)
            _fsync_dir(src.parent)
            src.unlink()
            _fsync_dir(src.parent)
        except Exception:
            try:
                tmp.unlink()
            except OSError:
                pass
            raise
        return {
            "status": "ok",
            "file": src.name,
            "target": zst_dest.name,
            "bytes_in": raw_len,
            "bytes_out": zst_bytes,
            "sha256": raw_sha,
        }
    finally:
        os.close(fd)


def _merge_month_solid(mem, transcripts_dir: Path, month: str,
                       candidates: list[dict], now: float) -> dict:
    """Impacchetta atomicamente i candidati (>30g, .log o .log.zst) dentro
    archive-YYYY-MM.tar.zst (zstd -19 --long=29) con manifest.json.
    Verifica ogni singolo membro estratto prima di cancellare i file individuali."""
    z = _zstd()
    solid_opts = _zstd_solid_opts()
    decomp_opts = _zstd_decomp_opts()
    tar_path = solid_archive_path(transcripts_dir, month)
    manifest_path = solid_manifest_path(transcripts_dir, month)
    tmp_tar = tar_path.with_name(f"{tar_path.name}.tmp-{os.getpid()}-{int(now)}")
    try:
        soft_lim, _ = resource.getrlimit(resource.RLIMIT_NOFILE)
    except Exception:
        soft_lim = 256
    fd_budget = max(0, min(soft_lim - 64, 512))

    with _solid_lock(tar_path):
        held_fds: dict[str, int] = {}
        try:
            # Tieni lock non bloccanti su tutti i candidati che entrano nel budget fd.
            ready: list[dict] = []
            skipped_locked: list[str] = []
            errors: list[dict] = []
            for cand in sorted(candidates, key=lambda c: c["canonical"].name):
                canonical: Path = cand["canonical"]
                src: Path = cand["path"]
                if not src.exists() or src.is_symlink():
                    continue
                if cand["is_zst"] and canonical.exists():
                    continue
                if len(held_fds) < fd_budget:
                    fd = _try_acquire_lock_fd(canonical)
                    if fd is None:
                        skipped_locked.append(src.name)
                        continue
                    held_fds[canonical.name] = fd
                try:
                    st = src.stat()
                except FileNotFoundError:
                    continue
                rows = _rows_for_archive(mem, canonical)
                cand_copy = dict(cand)
                cand_copy["stat_sig"] = _stat_sig(st)
                cand_copy["mtime"] = st.st_mtime
                cand_copy["rows"] = rows
                cand_copy["prefix_lengths"] = [
                    int(r["archive_bytes"]) for r in rows
                    if r.get("archive_sha256") and r.get("archive_bytes")
                ]
                ready.append(cand_copy)

            if not ready:
                return {"status": "empty", "archive": tar_path.name,
                        "skipped_locked": skipped_locked, "errors": errors,
                        "orphan_locks_removed": 0}

            # Valida preventivamente tutti i nuovi candidati prima di riscrivere il solido.
            validated: list[dict] = []
            for cand in ready:
                src = cand["path"]
                try:
                    sfd = _open_nofollow(src, os.O_RDONLY)
                    with os.fdopen(sfd, "rb") as raw_fh:
                        if cand["is_zst"]:
                            with z.open(raw_fh, "rb", options=decomp_opts) as zin:
                                raw_len, raw_sha, raw_prefs = _hash_stream(
                                    zin, prefix_lengths=cand["prefix_lengths"],
                                    max_bytes=archive_io.MAX_DECOMPRESSED_MEMBER_BYTES)
                        else:
                            raw_len, raw_sha, raw_prefs = _hash_stream(
                                raw_fh, prefix_lengths=cand["prefix_lengths"],
                                max_bytes=archive_io.MAX_DECOMPRESSED_MEMBER_BYTES)
                except (z.ZstdError, EOFError, OSError, ValueError) as e:
                    errors.append({"file": src.name, "error": f"lettura sorgente fallita: {e}"})
                    continue
                bad = _validate_rows_against_digest(
                    cand["rows"], raw_len, raw_prefs, cand["canonical"])
                if bad is not None:
                    errors.append({"file": src.name, "error": f"{bad[0]}: {bad[1]}"})
                    continue
                cand["bytes"] = raw_len
                cand["sha256"] = raw_sha
                validated.append(cand)

            if not validated:
                return {"status": "empty", "archive": tar_path.name,
                        "skipped_locked": skipped_locked, "errors": errors,
                        "orphan_locks_removed": 0}

            existing_manifest = _load_manifest(manifest_path)
            new_by_name = {c["canonical"].name: c for c in validated}
            expected_manifest: dict[str, dict] = {}
            rows_by_name: dict[str, list[dict]] = {
                c["canonical"].name: c["rows"] for c in validated}

            tmp_fd = _open_nofollow(tmp_tar, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            try:
                with os.fdopen(tmp_fd, "wb") as raw_out:
                    with z.open(raw_out, "wb", options=solid_opts) as zout:
                        with tarfile.open(fileobj=zout, mode="w|") as tout:
                            # Copia membri gia' presenti nel solido verificandoli.
                            if tar_path.exists():
                                tfd = _open_nofollow(tar_path, os.O_RDONLY)
                                with os.fdopen(tfd, "rb") as traw:
                                    with z.open(traw, "rb", options=decomp_opts) as zin:
                                        with tarfile.open(fileobj=zin, mode="r|") as tin:
                                            existing_count = 0
                                            existing_bytes = 0
                                            for member in tin:
                                                existing_count += 1
                                                if existing_count > archive_io.MAX_TAR_MEMBERS:
                                                    raise ValueError(
                                                        f"troppi membri in {tar_path.name} (> {archive_io.MAX_TAR_MEMBERS})"
                                                    )
                                                mname = member.name
                                                _safe_member_or_raise(mname, tar_path.name)
                                                if not member.isfile():
                                                    continue
                                                if member.size > archive_io.MAX_DECOMPRESSED_MEMBER_BYTES:
                                                    raise ValueError(
                                                        f"membro {mname} supera limite singolo byte"
                                                    )
                                                existing_bytes += max(0, member.size)
                                                if existing_bytes > archive_io.MAX_DECOMPRESSED_ARCHIVE_BYTES:
                                                    raise ValueError(
                                                        f"archivio {tar_path.name} supera limite decompresso"
                                                    )
                                                if mname in new_by_name:
                                                    cand_n = new_by_name[mname]
                                                    prev = existing_manifest.get(mname)
                                                    if prev is not None:
                                                        old_bytes, old_sha = _validate_manifest_entry(
                                                            mname, prev, manifest_path.name)
                                                        if member.size != old_bytes:
                                                            raise RuntimeError(
                                                                f"membro esistente {mname} in {tar_path.name} "
                                                                "non coincide col manifest")
                                                        if cand_n["bytes"] == old_bytes and cand_n["sha256"] == old_sha:
                                                            pass
                                                        elif (cand_n["bytes"] > old_bytes
                                                              and _prefix_sha_cand(cand_n, old_bytes) == old_sha):
                                                            continue
                                                        else:
                                                            raise RuntimeError(
                                                                f"{mname}: diverge dal membro gia' presente in {tar_path.name}")
                                                    else:
                                                        ef_old = tin.extractfile(member)
                                                        if ef_old is None:
                                                            old_len = 0
                                                            old_sha = hashlib.sha256(b"").hexdigest()
                                                        else:
                                                            old_len, old_sha, _ = _hash_stream(
                                                                ef_old,
                                                                max_bytes=archive_io.MAX_DECOMPRESSED_MEMBER_BYTES)
                                                        if cand_n["bytes"] == old_len and cand_n["sha256"] == old_sha:
                                                            continue
                                                        if (cand_n["bytes"] > old_len
                                                                and _prefix_sha_cand(cand_n, old_len) == old_sha):
                                                            continue
                                                        raise RuntimeError(
                                                            f"{mname}: diverge dal membro gia' presente in {tar_path.name}")
                                                ef = tin.extractfile(member)
                                                if ef is None:
                                                    continue
                                                hr = _HashingReader(ef, max_bytes=archive_io.MAX_DECOMPRESSED_MEMBER_BYTES)
                                                ti = tarfile.TarInfo(name=mname)
                                                ti.size = member.size
                                                ti.mode = 0o600
                                                ti.mtime = member.mtime
                                                tout.addfile(ti, hr)
                                                prev = existing_manifest.get(mname)
                                                if prev is not None:
                                                    prev_bytes, prev_sha = _validate_manifest_entry(
                                                        mname, prev, manifest_path.name)
                                                    if hr.total != prev_bytes or hr.h.hexdigest() != prev_sha:
                                                        raise RuntimeError(
                                                            f"membro esistente {mname} in {tar_path.name} "
                                                            "non coincide col manifest")
                                                    expected_manifest[mname] = {
                                                        "sha256": prev_sha,
                                                        "bytes": prev_bytes,
                                                        "mtime": prev.get("mtime", float(member.mtime)),
                                                    }
                                                else:
                                                    expected_manifest[mname] = {
                                                        "sha256": hr.h.hexdigest(),
                                                        "bytes": hr.total,
                                                        "mtime": float(member.mtime),
                                                    }
                                                if mname not in rows_by_name:
                                                    rows_by_name[mname] = _rows_for_archive(
                                                        mem, transcripts_dir / mname)

                            # Aggiungi i nuovi candidati (saltando quelli gia' copiati identici).
                            for cand in validated:
                                mname = cand["canonical"].name
                                _safe_member_or_raise(mname, tar_path.name)
                                if mname in expected_manifest:
                                    continue
                                if len(expected_manifest) >= archive_io.MAX_TAR_MEMBERS:
                                    raise ValueError(
                                        f"troppi membri in {tar_path.name} (> {archive_io.MAX_TAR_MEMBERS})"
                                    )
                                ti = tarfile.TarInfo(name=mname)
                                ti.size = cand["bytes"]
                                ti.mode = 0o600
                                ti.mtime = int(cand["mtime"])
                                cfd = _open_nofollow(cand["path"], os.O_RDONLY)
                                with os.fdopen(cfd, "rb") as raw_cand:
                                    if cand["is_zst"]:
                                        with z.open(raw_cand, "rb", options=decomp_opts) as zin:
                                            hr = _HashingReader(zin, max_bytes=cand["bytes"])
                                            tout.addfile(ti, hr)
                                    else:
                                        hr = _HashingReader(raw_cand, max_bytes=cand["bytes"])
                                        tout.addfile(ti, hr)
                                if hr.total != cand["bytes"] or hr.h.hexdigest() != cand["sha256"]:
                                    raise RuntimeError(
                                        f"sorgente {mname} modificato durante il packing")
                                expected_manifest[mname] = {
                                    "sha256": cand["sha256"],
                                    "bytes": cand["bytes"],
                                    "mtime": cand["mtime"],
                                }
                    raw_out.flush()
                    os.fsync(raw_out.fileno())

                # Verifica completa di OGNI singolo membro estratto dal nuovo tar.zst.
                seen_members: set[str] = set()
                cfd_chk = _open_nofollow(tmp_tar, os.O_RDONLY)
                with os.fdopen(cfd_chk, "rb") as raw_chk:
                    with z.open(raw_chk, "rb", options=decomp_opts) as zchk:
                        with tarfile.open(fileobj=zchk, mode="r|") as tchk:
                            chk_count = 0
                            chk_total = 0
                            for member in tchk:
                                chk_count += 1
                                if chk_count > archive_io.MAX_TAR_MEMBERS:
                                    raise ValueError(
                                        f"troppi membri in {tmp_tar.name} (> {archive_io.MAX_TAR_MEMBERS})"
                                    )
                                mname = member.name
                                _safe_member_or_raise(mname, tmp_tar.name)
                                if not member.isfile():
                                    continue
                                if member.size > archive_io.MAX_DECOMPRESSED_MEMBER_BYTES:
                                    raise ValueError(f"membro {mname} supera limite singolo byte")
                                chk_total += max(0, member.size)
                                if chk_total > archive_io.MAX_DECOMPRESSED_ARCHIVE_BYTES:
                                    raise ValueError(f"archivio {tmp_tar.name} supera limite decompresso")
                                exp = expected_manifest.get(mname)
                                if exp is None:
                                    raise RuntimeError(f"membro inatteso {mname} in {tmp_tar.name}")
                                mrows = rows_by_name.get(mname, [])
                                mprefs = [int(r["archive_bytes"]) for r in mrows
                                          if r.get("archive_sha256") and r.get("archive_bytes")]
                                ef = tchk.extractfile(member)
                                if ef is None:
                                    dec_len, dec_sha, dec_prefs = 0, hashlib.sha256(b"").hexdigest(), {}
                                else:
                                    dec_len, dec_sha, dec_prefs = _hash_stream(
                                        ef, prefix_lengths=mprefs,
                                        max_bytes=int(exp["bytes"]))
                                if dec_len != int(exp["bytes"]) or dec_sha != exp["sha256"]:
                                    raise RuntimeError(
                                        f"verifica estrazione fallita per {mname}")
                                bad = _validate_rows_against_digest(
                                    mrows, dec_len, dec_prefs, transcripts_dir / mname)
                                if bad is not None:
                                    raise RuntimeError(
                                        f"verifica registro fallita per {mname}: {bad[0]}: {bad[1]}")
                                seen_members.add(mname)
                if seen_members != set(expected_manifest.keys()):
                    missing = sorted(set(expected_manifest.keys()) - seen_members)
                    raise RuntimeError(f"membri mancanti dopo verifica: {missing}")

                os.chmod(tmp_tar, stat.S_IRUSR | stat.S_IWUSR)
                zst_bytes = tmp_tar.stat().st_size
                backup_tar: Path | None = None
                had_tar = tar_path.exists()
                if had_tar:
                    backup_tar = tar_path.with_name(
                        f"{tar_path.name}.bak-{os.getpid()}-{int(now)}")
                    try:
                        os.link(tar_path, backup_tar)
                    except OSError:
                        try:
                            shutil.copy2(tar_path, backup_tar)
                            bfd = _open_nofollow(backup_tar, os.O_RDONLY)
                            try:
                                os.fsync(bfd)
                            finally:
                                os.close(bfd)
                        except Exception:
                            try:
                                backup_tar.unlink()
                            except OSError:
                                pass
                            raise
                    _fsync_dir(transcripts_dir)
                replaced_tar = False
                try:
                    os.replace(tmp_tar, tar_path)
                    replaced_tar = True
                    _fsync_dir(transcripts_dir)
                    _atomic_write_json(manifest_path, expected_manifest)
                except Exception:
                    if replaced_tar:
                        try:
                            if backup_tar is not None and backup_tar.exists():
                                os.replace(backup_tar, tar_path)
                                _fsync_dir(transcripts_dir)
                            elif not had_tar and tar_path.exists():
                                tar_path.unlink()
                                _fsync_dir(transcripts_dir)
                        except OSError:
                            pass
                    elif backup_tar is not None:
                        try:
                            backup_tar.unlink()
                            _fsync_dir(transcripts_dir)
                        except OSError:
                            pass
                    raise
                if backup_tar is not None:
                    try:
                        backup_tar.unlink()
                        _fsync_dir(transcripts_dir)
                    except OSError:
                        pass
            except Exception:
                try:
                    tmp_tar.unlink()
                except OSError:
                    pass
                raise

            removed: list[str] = []
            orphan_locks_removed = 0
            raw_total = 0
            for cand in validated:
                src = cand["path"]
                canonical = cand["canonical"]
                raw_total += cand["bytes"]
                already_locked = canonical.name in held_fds
                lfd = None
                try:
                    if not already_locked:
                        lfd = _try_acquire_lock_fd(canonical)
                        if lfd is None:
                            skipped_locked.append(src.name)
                            continue
                    if src.exists() and _stat_sig(src.stat()) == cand["stat_sig"]:
                        src.unlink()
                        removed.append(src.name)
                        if not canonical.exists() and not warm_path_for(canonical).exists():
                            active_fd = held_fds[canonical.name] if already_locked else lfd
                            if _remove_orphan_lock(canonical, held_fd=active_fd):
                                orphan_locks_removed += 1
                    else:
                        skipped_locked.append(src.name)
                finally:
                    if lfd is not None:
                        os.close(lfd)
            if removed or orphan_locks_removed:
                _fsync_dir(transcripts_dir)
            return {
                "status": "ok",
                "archive": tar_path.name,
                "manifest": manifest_path.name,
                "members_added": len(validated),
                "members_total": len(expected_manifest),
                "files_removed": len(removed),
                "orphan_locks_removed": orphan_locks_removed,
                "bytes_raw": raw_total,
                "bytes_archive_raw_total": sum(int(v["bytes"]) for v in expected_manifest.values()),
                "bytes_zst": zst_bytes,
                "skipped_locked": skipped_locked,
                "errors": errors,
            }
        finally:
            for fd in held_fds.values():
                os.close(fd)


def compress_cold_transcripts(transcripts_dir: Path = TRANSCRIPTS,
                              days: float = _DEFAULT_COMPRESS_DAYS,
                              monthly_solid_days: float = _DEFAULT_SOLID_DAYS,
                              dry_run: bool = False,
                              mem=None,
                              now: float | None = None,
                              force_solid: bool = False,
                              closed_months_only: bool = False) -> dict:
    """Compressione lossless a tre fasce dei transcript in `transcripts_dir`:
      - attivi (mtime <= days, oppure aperti/loccati): restano .log in chiaro
      - warm (days < mtime <= monthly_solid_days): <name>.log.zst (zstd -19)
      - cold (mtime > monthly_solid_days): archive-YYYY-MM.tar.zst (zstd -19 --long=29)
        + archive-YYYY-MM.manifest.json.
    Con closed_months_only=True (usato dal CLI salvo --force-solid), un mese
    YYYY-MM viene impacchettato solo quando interamente chiuso + monthly_solid_days."""
    if days < 0 or monthly_solid_days < days:
        raise ValueError("richiesti days >= 0 e monthly_solid_days >= days")
    now = now if now is not None else _now()
    transcripts_dir = Path(transcripts_dir)
    out = {
        "dry_run": bool(dry_run),
        "transcripts_dir": str(transcripts_dir),
        "days": float(days),
        "monthly_solid_days": float(monthly_solid_days),
        "closed_months_only": bool(closed_months_only and not force_solid),
        "active_kept": 0,
        "warm_compressed": [],
        "cold_packed": [],
        "skipped_open": [],
        "skipped_locked": [],
        "orphan_locks_removed": 0,
        "orphan_tmp_removed": 0,
        "errors": [],
        "bytes_raw_processed": 0,
        "bytes_compressed": 0,
        "bytes_saved": 0,
    }
    if not transcripts_dir.exists():
        return out

    try:
        opened = _open_files_lsof(transcripts_dir)
    except RuntimeError as e:
        out["errors"].append({"file": str(transcripts_dir),
                              "error": f"lsof fallito: {e} (compressione sospesa per sicurezza)"})
        return out

    if not dry_run:
        removed_tmp = 0
        for p in sorted(transcripts_dir.iterdir(), key=lambda x: x.name):
            if p.is_symlink() or not p.is_file():
                continue
            try:
                p_res = p.resolve()
            except OSError:
                p_res = p
            if p in opened or p_res in opened:
                continue
            if ".tmp-" in p.name or p.name.endswith(".tmp"):
                try:
                    st_tmp = p.stat()
                except FileNotFoundError:
                    continue
                if (now - st_tmp.st_mtime) > _ORPHAN_TMP_AGE_S:
                    try:
                        p.unlink()
                        removed_tmp += 1
                    except OSError as e:
                        out["errors"].append({
                            "file": p.name,
                            "error": f"rimozione tmp orfano fallita: {e}",
                        })
            elif ".bak-" in p.name:
                m_bak = re.match(r"^(archive-(\d{4}-\d{2})\.tar\.zst)\.bak-", p.name)
                if m_bak:
                    tp = transcripts_dir / m_bak.group(1)
                    mp = solid_manifest_path(transcripts_dir, m_bak.group(2))
                    info = f"tar_exists={tp.exists()}, manifest_exists={mp.exists()}"
                else:
                    info = "backup residuo non riconosciuto"
                out["errors"].append({
                    "file": p.name,
                    "error": f"file .bak residuo rilevato ({info}); verifica manuale richiesta",
                })
        if removed_tmp:
            _fsync_dir(transcripts_dir)
            out["orphan_tmp_removed"] = removed_tmp

    enforce_closed = bool(closed_months_only and not force_solid)
    warm_candidates: list[Path] = []
    cold_by_month: dict[str, list[dict]] = {}
    for p in sorted(transcripts_dir.iterdir(), key=lambda x: x.name):
        if p.name.startswith(".") or not p.is_file() or p.is_symlink():
            continue
        if (p.name.endswith((".lock", ".tmp"))
                or ".tmp-" in p.name
                or ".bak-" in p.name
                or ".partial-" in p.name):
            continue
        if _SOLID_TAR_RE.match(p.name) or _SOLID_MANIFEST_RE.match(p.name):
            continue
        if p.name.endswith(".log"):
            st = p.stat()
            age_days = (now - st.st_mtime) / 86400.0
            if age_days <= days:
                out["active_kept"] += 1
                continue
            try:
                p_res = p.resolve()
            except OSError:
                p_res = p
            if p in opened or p_res in opened:
                out["skipped_open"].append(p.name)
                continue
            if _is_lock_held(p):
                out["skipped_locked"].append(p.name)
                continue
            if age_days > monthly_solid_days:
                month = _month_for_mtime(st.st_mtime)
                if not enforce_closed or _is_month_closed_enough(month, now, monthly_solid_days):
                    cold_by_month.setdefault(month, []).append(
                        {"path": p, "canonical": p, "is_zst": False, "bytes": st.st_size})
                else:
                    warm_candidates.append(p)
            else:
                warm_candidates.append(p)
        elif p.name.endswith(".log.zst"):
            canonical = p.with_name(p.name[:-4])
            if canonical.exists():
                continue
            st = p.stat()
            age_days = (now - st.st_mtime) / 86400.0
            if age_days <= monthly_solid_days:
                continue
            try:
                p_res = p.resolve()
                c_res = canonical.resolve()
            except OSError:
                p_res, c_res = p, canonical
            if p in opened or p_res in opened or canonical in opened or c_res in opened:
                out["skipped_open"].append(p.name)
                continue
            if _is_lock_held(canonical):
                out["skipped_locked"].append(p.name)
                continue
            month = _month_for_mtime(st.st_mtime)
            if enforce_closed and not _is_month_closed_enough(month, now, monthly_solid_days):
                continue
            cold_by_month.setdefault(month, []).append(
                {"path": p, "canonical": canonical, "is_zst": True, "bytes": st.st_size})

    if dry_run:
        for p in warm_candidates:
            sz = p.stat().st_size
            out["warm_compressed"].append({"file": p.name, "target": warm_path_for(p).name,
                                           "bytes_in": sz, "bytes_out": None, "dry_run": True})
            out["bytes_raw_processed"] += sz
        for month, cands in sorted(cold_by_month.items()):
            raw_sum = sum(c["bytes"] for c in cands)
            out["cold_packed"].append({
                "archive": solid_archive_path(transcripts_dir, month).name,
                "members_added": len(cands),
                "bytes_input": raw_sum,
                "dry_run": True,
            })
            out["bytes_raw_processed"] += raw_sum
        return out

    for p in warm_candidates:
        res = _compress_one_warm(mem, p, now)
        st = res["status"]
        if st == "ok":
            out["warm_compressed"].append(res)
            out["bytes_raw_processed"] += res["bytes_in"]
            out["bytes_compressed"] += res["bytes_out"]
        elif st == "skipped_locked":
            out["skipped_locked"].append(p.name)
        elif st == "error":
            out["errors"].append({"file": p.name, "error": res["error"]})

    for month, cands in sorted(cold_by_month.items()):
        try:
            res = _merge_month_solid(mem, transcripts_dir, month, cands, now)
        except Exception as e:
            out["errors"].append({"file": solid_archive_path(transcripts_dir, month).name,
                                  "error": f"{type(e).__name__}: {e}"})
            continue
        out["skipped_locked"].extend(res.get("skipped_locked", []))
        out["errors"].extend(res.get("errors", []))
        out["orphan_locks_removed"] += int(res.get("orphan_locks_removed", 0))
        if res["status"] == "ok":
            out["cold_packed"].append(res)
            out["bytes_raw_processed"] += res["bytes_raw"]
            out["bytes_compressed"] += res["bytes_zst"]

    # Pulizia safe dei .log.lock orfani da 0 byte senza .log ne' .log.zst,
    # coordinata tramite .lock-sweep.lock (lock foglia).
    sweep_removed = 0
    with _sweep_lock(transcripts_dir):
        for p in sorted(transcripts_dir.iterdir(), key=lambda x: x.name):
            if p.name.startswith(".") or not p.name.endswith(".log.lock"):
                continue
            if not p.is_file() or p.is_symlink():
                continue
            try:
                p_res = p.resolve()
            except OSError:
                p_res = p
            if p in opened or p_res in opened:
                continue
            canonical = p.with_name(p.name[:-5])
            if canonical.exists() or warm_path_for(canonical).exists():
                continue
            if _remove_orphan_lock(canonical, require_empty=True, _sweep_locked=True):
                sweep_removed += 1
    if sweep_removed:
        _fsync_dir(transcripts_dir)
        out["orphan_locks_removed"] += sweep_removed

    out["bytes_saved"] = max(0, out["bytes_raw_processed"] - out["bytes_compressed"])
    return out


# ------------------------------------------------------------- verifica/repair

def verify_archive(mem, dest: Path, deep: bool = True,
                   manifest_cache: dict | None = None) -> dict:
    """Stato di UN archivio contro il registro (.log, .log.zst o
    archive-YYYY-MM.tar.zst). deep: sha256 dello stream decompresso rispetto al
    prefisso registrato di ogni riga (non restituisce mai il testo)."""
    led = _ledger(mem, dest)
    out = {"archive": str(dest), "ledger_bytes": led["committed"],
           "segments": led["seq"], "file_bytes": None, "state": "ok",
           "detail": None, "storage": None}
    loc = locate_archive(dest, manifest_cache=manifest_cache)
    if loc is None:
        if led["committed"] > 0:
            out.update(state="missing", detail="file assente")
        return out
    if loc["kind"] == "corrupt_manifest":
        out.update(state="corrupt", storage="solid",
                   storage_path=str(loc["path"]) if loc.get("path") else None,
                   detail=loc["error"])
        return out
    out["storage"] = loc["kind"]
    if loc["kind"] != "plain":
        out["storage_path"] = str(loc["path"])
    prefix_lengths = [int(r["archive_bytes"]) for r in led["rows"]
                      if r.get("archive_sha256") and r.get("archive_bytes")]

    if loc["kind"] == "plain":
        size = dest.stat().st_size
        out["file_bytes"] = size
        if size < led["committed"]:
            out.update(state="truncated", detail=f"{led['committed'] - size} byte mancanti")
            return out
        if size > led["committed"]:
            out["detail"] = f"coda di {size - led['committed']} byte non registrata (verra' adottata o messa da parte al prossimo hook)"
            out["uncommitted_tail"] = size - led["committed"]
        if deep:
            for r in led["rows"]:
                if r["archive_sha256"] and r["archive_bytes"]:
                    if _prefix_sha(dest, r["archive_bytes"]) != r["archive_sha256"]:
                        out.update(state="corrupt",
                                   detail=f"sha256 dei primi {r['archive_bytes']} byte diverso "
                                          f"dal registro (sessione {r['session_id']})")
                        return out
        return out

    if loc["kind"] == "zst":
        z = _zstd()
        decomp_opts = _zstd_decomp_opts()
        zp = loc["path"]
        if not deep:
            try:
                zst_size = zp.stat().st_size
                if zst_size == 0:
                    if led["committed"] > 0:
                        out.update(state="corrupt", file_bytes=0,
                                   detail="file .log.zst vuoto (0 byte)")
                        return out
                    size = None
                else:
                    with open(zp, "rb") as zfh:
                        fi = z.get_frame_info(zfh.read(64))
                    size = fi.decompressed_size
            except Exception as e:
                out.update(state="corrupt", detail=f"header zstd non valido: {e}")
                return out
            if size is not None:
                out["file_bytes"] = size
                if size < led["committed"]:
                    out.update(state="truncated", detail=f"{led['committed'] - size} byte mancanti")
                elif size > led["committed"]:
                    out["uncommitted_tail"] = size - led["committed"]
                return out
        try:
            zfd = _open_nofollow(zp, os.O_RDONLY)
            with os.fdopen(zfd, "rb") as zraw:
                with z.open(zraw, "rb", options=decomp_opts) as zf:
                    dec_len, _, dec_prefs = _hash_stream(
                        zf, prefix_lengths=prefix_lengths,
                        max_bytes=archive_io.MAX_DECOMPRESSED_MEMBER_BYTES)
        except (z.ZstdError, EOFError, OSError, ValueError) as e:
            out.update(state="corrupt", detail=f"stream zstd non valido: {e}")
            return out
        out["file_bytes"] = dec_len
        if dec_len < led["committed"]:
            out.update(state="truncated", detail=f"{led['committed'] - dec_len} byte mancanti")
            return out
        if dec_len > led["committed"]:
            out["detail"] = f"coda di {dec_len - led['committed']} byte non registrata (verra' adottata o messa da parte al prossimo hook)"
            out["uncommitted_tail"] = dec_len - led["committed"]
        if deep:
            bad = _validate_rows_against_digest(led["rows"], dec_len, dec_prefs, dest)
            if bad is not None:
                out.update(state=bad[0], detail=bad[1])
        return out

    # kind == "solid"
    tar_path = loc["path"]
    entry = loc["entry"]
    label = loc["manifest"].name if loc.get("manifest") else tar_path.name
    try:
        entry_bytes, entry_sha = _validate_manifest_entry(dest.name, entry, label=label)
    except ValueError as e:
        out.update(state="corrupt", detail=str(e))
        return out
    if not tar_path.exists():
        if led["committed"] > 0:
            out.update(state="missing", detail=f"archivio solido {tar_path.name} assente")
        return out
    if not deep:
        out["file_bytes"] = entry_bytes
        if entry_bytes < led["committed"]:
            out.update(state="truncated", detail=f"{led['committed'] - entry_bytes} byte mancanti")
        elif entry_bytes > led["committed"]:
            out["uncommitted_tail"] = entry_bytes - led["committed"]
        return out
    z = _zstd()
    try:
        with _solid_lock(tar_path, exclusive=False):
            res = _stream_solid_member(
                tar_path, dest.name, prefix_lengths=prefix_lengths,
                max_bytes=entry_bytes)
    except (z.ZstdError, tarfile.TarError, EOFError, OSError, ValueError) as e:
        out.update(state="corrupt", detail=f"lettura {tar_path.name} fallita: {e}")
        return out
    if res is None:
        out.update(state="missing" if led["committed"] > 0 else "corrupt",
                   detail=f"{dest.name} assente in {tar_path.name}")
        return out
    dec_len, dec_sha, dec_prefs = res
    out["file_bytes"] = dec_len
    if dec_len != entry_bytes:
        out.update(state="corrupt",
                   detail=f"dimensione {dec_len} != manifest {entry_bytes} in {tar_path.name}")
        return out
    if dec_sha != entry_sha:
        out.update(state="corrupt",
                   detail=f"sha256 diverso dal manifest in {tar_path.name}")
        return out
    if dec_len < led["committed"]:
        out.update(state="truncated", detail=f"{led['committed'] - dec_len} byte mancanti")
        return out
    if dec_len > led["committed"]:
        out["detail"] = f"coda di {dec_len - led['committed']} byte non registrata (verra' adottata o messa da parte al prossimo hook)"
        out["uncommitted_tail"] = dec_len - led["committed"]
    bad = _validate_rows_against_digest(led["rows"], dec_len, dec_prefs, dest)
    if bad is not None:
        out.update(state=bad[0], detail=bad[1])
    return out


def repair_archive(mem, dest: Path, now: float | None = None) -> dict:
    """Rigenera un archivio mancante/troncato dal transcript, byte per byte,
    SOLO se ogni segmento registrato torna con lo stesso sha256 e i segmenti
    coprono per intero i byte registrati. Il file esistente (plain, .log.zst o
    membro solid), se c'e', deve essere un prefisso del risultato. Nessuna
    cancellazione."""
    now = now if now is not None else _now()
    led = _ledger(mem, dest)
    segs = [dict(r) for r in mem.con.execute(
        "SELECT * FROM raw_segments WHERE archive_path=? ORDER BY seq", (str(dest),))]
    if not segs or segs[-1]["archive_end"] != led["committed"] or segs[0]["archive_start"] != 0:
        return {"status": "not_repairable",
                "reason": "segmenti registrati non coprono i byte registrati "
                          "(archivio scritto prima del round 3?)"}
    buf = bytearray()
    for s in segs:
        if s["archive_start"] != len(buf):
            return {"status": "not_repairable", "reason": f"buco prima del seq {s['seq']}"}
        tp = s["transcript_path"]
        if not Path(tp).exists():
            return {"status": "not_repairable", "reason": f"transcript assente: {tp}"}
        msgs = []
        for role, text, pos in iter_transcript(tp, s["offset_from"]):
            if pos > s["offset_to"]:
                break
            if role and text:
                msgs.append(f"[{role}] {text}")
        body = "\n".join(msgs).encode("utf-8") + b"\n"
        if hashlib.sha256(body).hexdigest() != s["body_sha256"]:
            return {"status": "not_repairable",
                    "reason": f"seq {s['seq']}: il transcript non riproduce il corpo registrato"}
        buf += s["header"].encode("ascii") + body
    loc = locate_archive(dest)
    existing = b""
    if loc is not None:
        if loc["kind"] == "corrupt_manifest":
            return {"status": "not_repairable",
                    "reason": f"manifest corrotto/illeggibile: {loc['error']}"}
        try:
            existing = _read_archive_bytes(dest)
        except Exception as e:
            return {"status": "not_repairable",
                    "reason": f"archivio compresso esistente illeggibile ({loc['kind']}): {e}"}
        if existing and buf[:len(existing)] != existing:
            return {"status": "not_repairable",
                    "reason": "il file esistente non e' un prefisso della rigenerazione"}
        if loc["kind"] != "plain" and existing == bytes(buf):
            return {"status": "already_ok", "storage": loc["kind"],
                    "bytes": len(buf), "segments": len(segs)}
    tmp = dest.with_name(dest.name + f".repair-{int(now)}.tmp")
    fd = _open_nofollow(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        view = memoryview(buf)
        while len(view):
            n = os.write(fd, view)
            if n <= 0:
                raise OSError(errno.EIO, f"short write to {tmp}")
            view = view[n:]
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(tmp, dest)
    _fsync_dir(dest.parent)
    _set_state(mem, dest, "ok", f"rigenerato dal transcript il "
               f"{time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(now))}", now)
    return {"status": "repaired", "bytes": len(buf), "segments": len(segs)}


def _verify_solid_group(mem, tar_path: Path, items: list[tuple[Path, dict]],
                        deep: bool, manifest_cache: dict | None = None) -> list[dict]:
    """Verifica in un solo pass streaming tutti i membri richiesti di un
    archive-YYYY-MM.tar.zst (O(N) invece di O(N^2))."""
    if not deep or not tar_path.exists():
        return [verify_archive(mem, dest, deep=deep, manifest_cache=manifest_cache)
                for dest, _ in items]
    wanted: dict[str, tuple[Path, dict, dict, list[int]]] = {}
    for dest, entry in items:
        led = _ledger(mem, dest)
        prefs = [int(r["archive_bytes"]) for r in led["rows"]
                 if r.get("archive_sha256") and r.get("archive_bytes")]
        wanted[dest.name] = (dest, entry, led, prefs)
    results_by_name: dict[str, dict] = {}
    z = _zstd()
    decomp_opts = _zstd_decomp_opts()
    try:
        with _solid_lock(tar_path, exclusive=False):
            tfd = _open_nofollow(tar_path, os.O_RDONLY)
            with os.fdopen(tfd, "rb") as traw:
                with z.open(traw, "rb", options=decomp_opts) as zf:
                    with tarfile.open(fileobj=zf, mode="r|") as tf:
                        member_count = 0
                        total_bytes = 0
                        for member in tf:
                            member_count += 1
                            if member_count > archive_io.MAX_TAR_MEMBERS:
                                raise ValueError(
                                    f"troppi membri in {tar_path.name} (> {archive_io.MAX_TAR_MEMBERS})"
                                )
                            _safe_member_or_raise(member.name, tar_path.name)
                            if not member.isfile():
                                continue
                            if member.size > archive_io.MAX_DECOMPRESSED_MEMBER_BYTES:
                                raise ValueError(f"membro {member.name} supera limite singolo byte")
                            total_bytes += max(0, member.size)
                            if total_bytes > archive_io.MAX_DECOMPRESSED_ARCHIVE_BYTES:
                                raise ValueError(f"archivio {tar_path.name} supera limite decompresso")
                            if member.name not in wanted:
                                continue
                            dest, entry, led, prefs = wanted[member.name]
                            out = {"archive": str(dest), "ledger_bytes": led["committed"],
                                   "segments": led["seq"], "file_bytes": None,
                                   "state": "ok", "detail": None, "storage": "solid",
                                   "storage_path": str(tar_path)}
                            try:
                                entry_bytes, entry_sha = _validate_manifest_entry(
                                    member.name, entry, label=tar_path.name)
                            except ValueError as ve:
                                out.update(state="corrupt", detail=str(ve))
                                results_by_name[member.name] = out
                                continue
                            ef = tf.extractfile(member)
                            if ef is None:
                                dec_len, dec_sha, dec_prefs = 0, hashlib.sha256(b"").hexdigest(), {}
                            else:
                                dec_len, dec_sha, dec_prefs = _hash_stream(
                                    ef, prefix_lengths=prefs, max_bytes=entry_bytes)
                            out["file_bytes"] = dec_len
                            if dec_len != entry_bytes:
                                out.update(state="corrupt",
                                           detail=f"dimensione {dec_len} != manifest {entry_bytes} in {tar_path.name}")
                            elif dec_sha != entry_sha:
                                out.update(state="corrupt",
                                           detail=f"sha256 diverso dal manifest in {tar_path.name}")
                            elif dec_len < led["committed"]:
                                out.update(state="truncated",
                                           detail=f"{led['committed'] - dec_len} byte mancanti")
                            else:
                                if dec_len > led["committed"]:
                                    out["detail"] = f"coda di {dec_len - led['committed']} byte non registrata (verra' adottata o messa da parte al prossimo hook)"
                                    out["uncommitted_tail"] = dec_len - led["committed"]
                                bad = _validate_rows_against_digest(
                                    led["rows"], dec_len, dec_prefs, dest)
                                if bad is not None:
                                    out.update(state=bad[0], detail=bad[1])
                            results_by_name[member.name] = out
    except (z.ZstdError, tarfile.TarError, EOFError, OSError, ValueError) as e:
        for mname, (dest, _, led, _) in wanted.items():
            if mname not in results_by_name:
                results_by_name[mname] = {
                    "archive": str(dest), "ledger_bytes": led["committed"],
                    "segments": led["seq"], "file_bytes": None, "state": "corrupt",
                    "detail": f"lettura {tar_path.name} fallita: {e}",
                    "storage": "solid", "storage_path": str(tar_path),
                }
    for mname, (dest, _, led, _) in wanted.items():
        if mname not in results_by_name:
            results_by_name[mname] = {
                "archive": str(dest), "ledger_bytes": led["committed"],
                "segments": led["seq"], "file_bytes": None,
                "state": "missing" if led["committed"] > 0 else "corrupt",
                "detail": f"{mname} assente in {tar_path.name}",
                "storage": "solid", "storage_path": str(tar_path),
            }
    return [results_by_name[dest.name] for dest, _ in items]


def verify_all(mem, deep: bool = True) -> dict:
    archives = [Path(r[0]) for r in mem.con.execute(
        "SELECT DISTINCT archive_path FROM raw_sources ORDER BY archive_path")]
    results: list[dict] = []
    solid_groups: dict[Path, list[tuple[Path, dict]]] = {}
    manifest_cache: dict = {}
    for dest in archives:
        loc = locate_archive(dest, manifest_cache=manifest_cache)
        if loc is not None and loc["kind"] == "solid":
            solid_groups.setdefault(loc["path"], []).append((dest, loc["entry"]))
        else:
            results.append(verify_archive(mem, dest, deep=deep,
                                          manifest_cache=manifest_cache))
    for tar_path, items in sorted(solid_groups.items(), key=lambda x: str(x[0])):
        results.extend(_verify_solid_group(mem, tar_path, items, deep=deep,
                                           manifest_cache=manifest_cache))
    counts = {"checked": len(results)}
    for st in ARCHIVE_STATES:
        counts[st] = sum(1 for r in results if r["state"] == st)
    counts["uncommitted_tail"] = sum(1 for r in results if r.get("uncommitted_tail"))
    counts["storage_plain"] = sum(1 for r in results if r.get("storage") == "plain")
    counts["storage_zst"] = sum(1 for r in results if r.get("storage") == "zst")
    counts["storage_solid"] = sum(1 for r in results if r.get("storage") == "solid")
    return {"counts": counts, "problems": [r for r in results if r["state"] != "ok"]}


# ---------------------------------------------------------------------- hook

def _arg_value(argv: list[str], flag: str, default: str | None = None) -> str | None:
    if flag in argv:
        idx = argv.index(flag)
        if idx + 1 >= len(argv):
            raise ValueError(f"valore mancante per {flag}")
        return argv[idx + 1]
    return default


def main():
    if "--compress-cold" in sys.argv:
        days = float(_arg_value(sys.argv, "--days", str(_DEFAULT_COMPRESS_DAYS)))
        solid_days = float(_arg_value(sys.argv, "--monthly-solid-days", str(_DEFAULT_SOLID_DAYS)))
        tdir_s = _arg_value(sys.argv, "--transcripts-dir")
        tdir = Path(tdir_s) if tdir_s else TRANSCRIPTS
        dry_run = "--dry-run" in sys.argv
        force_solid = "--force-solid" in sys.argv
        mem = None
        if not dry_run:
            mem = get_mem()
        else:
            db_path = Path(os.environ.get(
                "VIVAMEM_DB", str(Path.home() / ".vivamem" / "memory.db")))
            if db_path.exists():
                try:
                    mem = get_mem()
                except Exception:
                    mem = None
        out = compress_cold_transcripts(
            tdir, days=days, monthly_solid_days=solid_days,
            dry_run=dry_run, mem=mem,
            force_solid=force_solid, closed_months_only=not force_solid,
        )
        print(json.dumps(out, ensure_ascii=False, indent=1))
        if out.get("errors"):
            sys.exit(1)
        return
    if "--verify" in sys.argv or "--repair" in sys.argv:
        mem = get_mem()
        if "--repair" in sys.argv:
            target = sys.argv[sys.argv.index("--repair") + 1]
            print(json.dumps(repair_archive(mem, Path(target)), ensure_ascii=False, indent=1))
        else:
            print(json.dumps(verify_all(mem, deep=True), ensure_ascii=False, indent=1))
        return
    if INTERNAL:
        return  # sessione lanciata da VivaMem stessa: niente auto-ingestione
    data = read_hook_input()
    tp = (data.get("transcript_path") or data.get("rollout_path")
          or data.get("session_file") or "")
    if not tp and os.environ.get("CODEX_HOME"):
        tp = newest_codex_rollout()
    sid = data.get("session_id", "") or "na"
    event = data.get("hook_event_name", "unknown")
    if not tp:
        log(f"{event}: nessun transcript path nel payload, dump saltato")
        return
    if not Path(tp).exists():
        log(f"{event}: transcript {tp} inesistente, dump saltato")
        return
    agent = os.environ.get("VIVAMEM_AGENT", "").strip() or "claude-code"
    trigger = data.get("trigger", "")
    mem = get_mem()
    try:
        out = ingest(mem, tp, sid, agent, event, trigger)
    except Exception as e:
        record_hook_error(f"session_dump: {type(e).__name__}: {e}", mem)
        raise
    log(f"{event}: {out}")


if __name__ == "__main__":
    safe_main(main)
