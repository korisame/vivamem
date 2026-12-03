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

import hashlib
import json
import os
import re
import stat
import sys
import time
from contextlib import contextmanager
from pathlib import Path

from _lib import (INTERNAL, get_mem, iter_transcript, log, newest_codex_rollout,
                  read_hook_input, record_hook_error, safe_main)

TRANSCRIPTS = Path(os.environ.get(
    "VIVAMEM_TRANSCRIPTS", str(Path.home() / ".vivamem" / "transcripts")))
CHUNK_CHARS = 4000
ARCHIVE_STATES = ("ok", "missing", "truncated", "corrupt")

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


def archive_path_for(transcripts_dir: Path, agent: str, session_id: str) -> Path:
    # <agent>-<sid12>-<hash8>.log: i primi 12 caratteri da soli non bastano a
    # distinguere due sessioni (INV-4.2 vieta che due sessioni condividano un
    # archivio); l'hash dell'id intero rende il nome univoco e stabile.
    sid12 = (session_id or "na")[:12]
    sid_hash = hashlib.sha256((session_id or "na").encode("utf-8")).hexdigest()[:8]
    return transcripts_dir / f"{agent}-{sid12}-{sid_hash}.log"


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


def read_segments(path: Path) -> list[dict]:
    """Tutti i segmenti completi dell'archivio, dal file (per --verify e per i
    test). I byte prima del primo header (archivi scritti prima del round 3)
    non sono segmenti e non vengono restituiti."""
    data = path.read_bytes()
    first = data.find(b"===== vivamem-segment ")
    if first < 0:
        return []
    segs, _ = parse_segments(data[first:], base=first)
    return segs


# ------------------------------------------------------------------ I/O raw

def _fsync_dir(path: Path) -> None:
    try:
        fd = os.open(str(path), os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except Exception:
        pass


def _append_bytes(dest: Path, data: bytes) -> int:
    """Append + fsync. Separato perche' i test ci iniettano il crash (prima,
    a meta', dopo). Restituisce la dimensione del file dopo l'append."""
    created = not dest.exists()
    fd = os.open(str(dest), os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
    try:
        view = memoryview(data)
        while len(view):
            n = os.write(fd, view)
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
    """Coda mai registrata (append interrotto): copiata a parte, poi il file
    torna alla lunghezza registrata. Nessun byte riconosciuto viene toccato."""
    side = dest.with_name(f"{dest.stem}.partial-{seq}-{int(now)}.raw")
    with open(dest, "rb") as f:
        f.seek(committed)
        tail = f.read(size - committed)
    fd = os.open(str(side), os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
    try:
        os.write(fd, tail)
        os.fsync(fd)
    finally:
        os.close(fd)
    with open(dest, "r+b") as f:
        f.truncate(committed)
        f.flush()
        os.fsync(f.fileno())
    return side


def _prefix_sha(dest: Path, length: int) -> str:
    h = hashlib.sha256()
    with open(dest, "rb") as f:
        left = length
        while left > 0:
            buf = f.read(min(1 << 20, left))
            if not buf:
                break
            h.update(buf)
            left -= len(buf)
    return h.hexdigest()


@contextmanager
def _archive_lock(dest: Path):
    """Un ingest per archivio alla volta, anche fra processi (PreCompact e
    SessionEnd possono sovrapporsi). flock: filesystem locale fidato."""
    lock = dest.with_name(dest.name + ".lock")
    fd = os.open(str(lock), os.O_RDWR | os.O_CREAT, 0o600)
    try:
        try:
            import fcntl
            fcntl.flock(fd, fcntl.LOCK_EX)
        except ImportError:
            pass
        yield
    finally:
        os.close(fd)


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
    from core import content_sha, redact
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
            sha = content_sha(c)
            dup = mem.con.execute(
                "SELECT 1 FROM episodes WHERE session_id=? AND content_sha=? LIMIT 1",
                (session_id, sha)).fetchone()
            if dup:
                continue
            mem.remember_ex(c, agent=agent, kind="event",
                            tags=["session-dump", "transcript-chunk"],
                            importance=0.1, tier="bulk", session_id=session_id,
                            source_kind="transcript", overflow="split")
            new_chunks += 1
        # RAW-09: indice per sessione, una volta sola
        idx = mem.con.execute(
            "SELECT id FROM episodes WHERE session_id=? AND tier='bulk' "
            "AND tags LIKE '%transcript-index%' LIMIT 1", (session_id,)).fetchone()
        if not idx:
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
    with open(dest, "rb") as f:
        f.seek(committed)
        tail = f.read(size - committed)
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


# ------------------------------------------------------------- verifica/repair

def verify_archive(mem, dest: Path, deep: bool = True) -> dict:
    """Stato di UN archivio contro il registro. deep: sha256 del prefisso
    registrato di ogni riga (legge il file, non ne restituisce il testo)."""
    led = _ledger(mem, dest)
    out = {"archive": str(dest), "ledger_bytes": led["committed"],
           "segments": led["seq"], "file_bytes": None, "state": "ok", "detail": None}
    if not dest.exists():
        if led["committed"] > 0:
            out.update(state="missing", detail="file assente")
        return out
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


def repair_archive(mem, dest: Path, now: float | None = None) -> dict:
    """Rigenera un archivio mancante/troncato dal transcript, byte per byte,
    SOLO se ogni segmento registrato torna con lo stesso sha256 e i segmenti
    coprono per intero i byte registrati. Il file esistente, se c'e', deve
    essere un prefisso del risultato. Nessuna cancellazione."""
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
    existing = dest.read_bytes() if dest.exists() else b""
    if existing and buf[:len(existing)] != existing:
        return {"status": "not_repairable",
                "reason": "il file esistente non e' un prefisso della rigenerazione"}
    tmp = dest.with_name(dest.name + f".repair-{int(now)}.tmp")
    fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        os.write(fd, bytes(buf))
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(tmp, dest)
    _fsync_dir(dest.parent)
    _set_state(mem, dest, "ok", f"rigenerato dal transcript il "
               f"{time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(now))}", now)
    return {"status": "repaired", "bytes": len(buf), "segments": len(segs)}


def verify_all(mem, deep: bool = True) -> dict:
    archives = [r[0] for r in mem.con.execute(
        "SELECT DISTINCT archive_path FROM raw_sources ORDER BY archive_path")]
    results = [verify_archive(mem, Path(a), deep=deep) for a in archives]
    counts = {"checked": len(results)}
    for st in ARCHIVE_STATES:
        counts[st] = sum(1 for r in results if r["state"] == st)
    counts["uncommitted_tail"] = sum(1 for r in results if r.get("uncommitted_tail"))
    return {"counts": counts, "problems": [r for r in results if r["state"] != "ok"]}


# ---------------------------------------------------------------------- hook

def main():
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
