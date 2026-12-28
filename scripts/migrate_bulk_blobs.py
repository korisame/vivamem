#!/usr/bin/env python3
"""Migra bulk_archive.db dallo schema legacy (TABLE bulk_episodes) allo schema
deduplicato globalmente (bulk_blobs + bulk_episodes_raw + VIEW bulk_episodes +
bulk_episodes_fts ricostruito).

Idempotente: se il DB e' gia' migrato verifica integrita', FK e FTS5 ed esce
con codice 0. Supporta --dry-run e --optimize-memory-vacuum (opzionale).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import sqlite3
import stat
import subprocess
import sys
from pathlib import Path

LSOF_BIN = "/usr/sbin/lsof"


class OpenHandleError(RuntimeError):
    """Sollevata quando bulk_archive.db (-wal/-shm) ha handle aperti o lsof fallisce."""

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import core  # noqa: E402


NEW_BULK_DDL = """
PRAGMA auto_vacuum=INCREMENTAL;
PRAGMA journal_mode=DELETE;
PRAGMA synchronous=OFF;
PRAGMA temp_store=MEMORY;
PRAGMA foreign_keys=ON;

CREATE TABLE bulk_blobs (
    content_sha BLOB PRIMARY KEY,
    content     TEXT NOT NULL
);

CREATE TABLE bulk_episodes_raw (
    id                INTEGER PRIMARY KEY,
    ts                REAL NOT NULL,
    agent             TEXT NOT NULL DEFAULT 'unknown',
    kind              TEXT NOT NULL DEFAULT 'note',
    tags              TEXT NOT NULL DEFAULT '',
    importance        REAL NOT NULL DEFAULT 0.5,
    access_count      INTEGER NOT NULL DEFAULT 0,
    last_access       REAL,
    tier              TEXT NOT NULL DEFAULT 'bulk',
    header            TEXT NOT NULL DEFAULT '',
    source_kind       TEXT,
    trust             INTEGER,
    session_id        TEXT,
    content_sha       BLOB NOT NULL REFERENCES bulk_blobs(content_sha),
    parent_episode_id INTEGER
);

CREATE VIEW bulk_episodes AS
SELECT r.id, r.ts, r.agent, r.kind, b.content, r.tags, r.importance,
       r.access_count, r.last_access, r.tier, r.header, r.source_kind,
       r.trust, r.session_id, lower(hex(r.content_sha)) AS content_sha,
       r.parent_episode_id
FROM bulk_episodes_raw r
JOIN bulk_blobs b ON b.content_sha = r.content_sha;

CREATE VIRTUAL TABLE bulk_episodes_fts USING fts5(
    header, content, tags,
    content='bulk_episodes', content_rowid='id',
    tokenize='unicode61 remove_diacritics 2'
);
"""

NEW_BULK_INDEXES = """
CREATE INDEX idx_bulk_ep_ts      ON bulk_episodes_raw(ts);
CREATE INDEX idx_bulk_ep_session ON bulk_episodes_raw(session_id, id);
CREATE INDEX idx_bulk_ep_sha     ON bulk_episodes_raw(session_id, content_sha);
CREATE INDEX idx_bulk_ep_parent  ON bulk_episodes_raw(parent_episode_id);
"""

SELECT_COLS = (
    "id, ts, agent, kind, content, tags, importance, access_count, "
    "last_access, tier, header, source_kind, trust, session_id, "
    "content_sha, parent_episode_id"
)


def _schema_kind(con: sqlite3.Connection) -> str:
    rows = con.execute(
        "SELECT name, type FROM sqlite_master "
        "WHERE name IN ('bulk_episodes_raw', 'bulk_episodes')"
    ).fetchall()
    found = {r[0]: r[1] for r in rows}
    if found.get("bulk_episodes_raw") == "table" and found.get("bulk_episodes") == "view":
        return "blobs"
    if found.get("bulk_episodes") == "table":
        return "legacy"
    return "unknown"


def _row_multiset_digest(con: sqlite3.Connection) -> dict:
    """Calcola conteggio, max_id e digest SHA-256 ordinato di (id, sha256(content))
    e di tutte le colonne per la verifica lossless pre-replace."""
    entries: list[tuple[int, bytes, bytes]] = []
    raw_bytes = 0
    uniq_shas: set[bytes] = set()
    uniq_bytes = 0
    max_id = 0
    for row in con.execute(f"SELECT {SELECT_COLS} FROM bulk_episodes ORDER BY id ASC"):
        rid = int(row[0])
        txt = row[4]
        raw_b = txt.encode("utf-8")
        sha_b = hashlib.sha256(raw_b).digest()
        raw_bytes += len(raw_b)
        if sha_b not in uniq_shas:
            uniq_shas.add(sha_b)
            uniq_bytes += len(raw_b)
        if rid > max_id:
            max_id = rid
        meta_obj = [
            rid, row[1], row[2], row[3], row[5], row[6], row[7], row[8],
            row[9], row[10], row[11], row[12], row[13], sha_b.hex(), row[15],
        ]
        meta_h = hashlib.sha256(
            json.dumps(meta_obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        ).digest()
        entries.append((rid, sha_b, meta_h))

    id_content_hasher = hashlib.sha256()
    full_row_hasher = hashlib.sha256()
    for rid, sha_b, meta_h in entries:
        id_content_hasher.update(rid.to_bytes(8, "big", signed=False))
        id_content_hasher.update(sha_b)
        full_row_hasher.update(rid.to_bytes(8, "big", signed=False))
        full_row_hasher.update(meta_h)

    return {
        "row_count": len(entries),
        "max_id": max_id,
        "unique_blobs": len(uniq_shas),
        "raw_bytes": raw_bytes,
        "unique_bytes": uniq_bytes,
        "id_content_multiset_sha256": id_content_hasher.hexdigest(),
        "full_row_digest_sha256": full_row_hasher.hexdigest(),
    }


def _verify_fts_and_integrity(con: sqlite3.Connection,
                              run_fts_integrity: bool = True) -> dict:
    ic = con.execute("PRAGMA integrity_check").fetchone()[0]
    if ic != "ok":
        raise RuntimeError(f"integrity_check failed: {ic}")
    fk = con.execute("PRAGMA foreign_key_check").fetchall()
    if fk:
        raise RuntimeError(f"foreign_key_check failed: {len(fk)} rows")
    fts_ic = "skipped_readonly"
    if run_fts_integrity:
        con.execute("INSERT INTO bulk_episodes_fts(bulk_episodes_fts) VALUES('integrity-check')")
        fts_ic = "ok"
    docsize_n = int(con.execute("SELECT COUNT(*) FROM bulk_episodes_fts_docsize").fetchone()[0])
    # Smoke test bm25 su un termine realmente presente
    sample_row = con.execute(
        "SELECT id, content FROM bulk_episodes ORDER BY id ASC LIMIT 50"
    ).fetchall()
    bm25_hits = 0
    probe_term = ""
    for _, content in sample_row:
        for tok in (content or "").split():
            clean = "".join(ch for ch in tok if ch.isalnum())
            if len(clean) >= 5:
                probe_term = clean
                break
        if probe_term:
            break
    if probe_term:
        hits = con.execute(
            "SELECT e.id, bm25(bulk_episodes_fts, 2.0, 1.0, 0.6) AS bm "
            "FROM bulk_episodes_fts f JOIN bulk_episodes e ON e.id = f.rowid "
            "WHERE bulk_episodes_fts MATCH ? ORDER BY bm LIMIT 5",
            (f'"{probe_term}"',),
        ).fetchall()
        bm25_hits = len(hits)
        if bm25_hits == 0:
            raise RuntimeError(f"FTS5 bm25 probe returned 0 hits for term={probe_term!r}")
    return {
        "integrity_check": ic,
        "foreign_key_errors": len(fk),
        "fts_integrity_check": fts_ic,
        "fts_docsize_count": docsize_n,
        "bm25_probe_term": probe_term,
        "bm25_probe_hits": bm25_hits,
    }


def _fsync_file(path: Path) -> None:
    fd = os.open(str(path), os.O_RDONLY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _fsync_dir(dir_path: Path) -> None:
    fd = os.open(str(dir_path), os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _check_checkpoint_ok(cp, label: str) -> None:
    if cp is None:
        return
    busy, log_frames, ckpt_frames = int(cp[0]), int(cp[1]), int(cp[2])
    if busy != 0 or log_frames != ckpt_frames:
        raise RuntimeError(
            f"{label} WAL checkpoint incompleto o busy "
            f"(busy={busy}, log={log_frames}, ckpt={ckpt_frames}); "
            "chiudi i writer attivi prima di procedere."
        )


def _file_size_with_wal(path: Path) -> int:
    total = path.stat().st_size if path.exists() else 0
    for suffix in ("-wal",):
        wp = Path(f"{path}{suffix}")
        if wp.exists():
            total += wp.stat().st_size
    return total


def _check_no_open_handles(paths: list[Path], lsof_bin: str = LSOF_BIN) -> None:
    existing = [str(p) for p in paths if p.exists()]
    if not existing:
        return
    try:
        proc = subprocess.run(
            [lsof_bin, "-n", "-P", "--", *existing],
            capture_output=True,
            text=True,
            timeout=15,
        )
    except FileNotFoundError as exc:
        raise OpenHandleError(
            f"lsof mancante ({lsof_bin}): sostituzione rifiutata (fail-closed): {exc}"
        ) from exc
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise OpenHandleError(
            f"lsof fallito ({lsof_bin}): sostituzione rifiutata (fail-closed): {exc}"
        ) from exc

    if proc.returncode == 1 and not proc.stdout.strip():
        return
    if proc.returncode == 0:
        lines = [ln.strip() for ln in proc.stdout.splitlines() if ln.strip()]
        detail = "\n".join(lines) if lines else "(nessun dettaglio)"
        raise OpenHandleError(
            "File bulk_archive attualmente aperti; sostituzione rifiutata:\n" + detail
        )
    err = (proc.stderr or proc.stdout or "").strip()
    raise OpenHandleError(
        f"lsof errore imprevisto (rc={proc.returncode}): sostituzione rifiutata (fail-closed). {err}"
    )


def migrate_bulk_archive(db_dir: Path, dry_run: bool = False,
                         batch_size: int = 1000) -> dict:
    bulk_path = db_dir / "bulk_archive.db"
    if not bulk_path.exists():
        return {"status": "missing", "path": str(bulk_path)}

    size_before = _file_size_with_wal(bulk_path)
    ro_uri = bulk_path.resolve().as_uri() + "?mode=ro"
    ro_con = sqlite3.connect(ro_uri, uri=True, timeout=30)
    already_kind = ""
    try:
        kind = _schema_kind(ro_con)
        if kind == "blobs":
            already_kind = "blobs"
            rows = int(ro_con.execute("SELECT COUNT(*) FROM bulk_episodes_raw").fetchone()[0])
            blobs = int(ro_con.execute("SELECT COUNT(*) FROM bulk_blobs").fetchone()[0])
            if dry_run:
                check = _verify_fts_and_integrity(ro_con, run_fts_integrity=False)
                return {
                    "status": "already_migrated",
                    "path": str(bulk_path),
                    "size_bytes": size_before,
                    "row_count": rows,
                    "unique_blobs": blobs,
                    "checks": check,
                }
        elif kind != "legacy":
            raise RuntimeError(f"Unexpected bulk_archive schema kind: {kind!r} in {bulk_path}")
        else:
            src_stats = _row_multiset_digest(ro_con)
    finally:
        ro_con.close()

    if already_kind == "blobs":
        wal_p = Path(f"{bulk_path}-wal")
        shm_p = Path(f"{bulk_path}-shm")
        try:
            _check_no_open_handles([bulk_path, wal_p, shm_p])
            open_busy = False
        except OpenHandleError:
            open_busy = True
        if open_busy:
            ro_chk = sqlite3.connect(ro_uri, uri=True, timeout=30)
            try:
                check = _verify_fts_and_integrity(ro_chk, run_fts_integrity=False)
            finally:
                ro_chk.close()
        else:
            rw_con = sqlite3.connect(str(bulk_path), timeout=30)
            try:
                check = _verify_fts_and_integrity(rw_con, run_fts_integrity=True)
            finally:
                rw_con.close()
        return {
            "status": "already_migrated",
            "path": str(bulk_path),
            "size_bytes": size_before,
            "row_count": rows,
            "unique_blobs": blobs,
            "checks": check,
        }

    if dry_run:
        dedup_pct = (
            round(100.0 * (1.0 - src_stats["unique_blobs"] / src_stats["row_count"]), 2)
            if src_stats["row_count"] else 0.0
        )
        return {
            "status": "dry_run",
            "path": str(bulk_path),
            "size_bytes_before": size_before,
            "dedup_row_pct": dedup_pct,
            "source": src_stats,
        }

    wal_path = Path(f"{bulk_path}-wal")
    shm_path = Path(f"{bulk_path}-shm")
    _check_no_open_handles([bulk_path, wal_path, shm_path])
    orig_mode = stat.S_IMODE(bulk_path.stat().st_mode)

    staging = bulk_path.with_name(f"{bulk_path.name}.migrating.{os.getpid()}")
    backup_path = bulk_path.with_name(f"{bulk_path.name}.pre-swap.bak")
    for p in (staging, Path(f"{staging}-wal"), Path(f"{staging}-shm")):
        p.unlink(missing_ok=True)

    # Checkpoint sorgente prima di leggere e prima del replace atomico.
    src_con = sqlite3.connect(str(bulk_path), timeout=30, isolation_level=None)
    dst_con = sqlite3.connect(str(staging), timeout=30, isolation_level=None)
    post_con = None
    backup_created = False
    swapped = False
    swap_verified = False
    try:
        cp = src_con.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
        _check_checkpoint_ok(cp, "Source bulk_archive.db (pre-scan)")
        src_verify = _row_multiset_digest(src_con)
        if src_verify["full_row_digest_sha256"] != src_stats["full_row_digest_sha256"]:
            raise RuntimeError("Source bulk_archive.db changed during pre-migration scan.")

        dst_con.executescript(NEW_BULK_DDL)
        ins_blob_sql = "INSERT OR IGNORE INTO bulk_blobs (content_sha, content) VALUES (?,?)"
        ins_raw_sql = (
            "INSERT INTO bulk_episodes_raw "
            "(id, ts, agent, kind, tags, importance, access_count, "
            "last_access, tier, header, source_kind, trust, session_id, "
            "content_sha, parent_episode_id) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)"
        )

        bsz = max(100, int(batch_size))
        cur = src_con.execute(f"SELECT {SELECT_COLS} FROM bulk_episodes ORDER BY id ASC")
        while True:
            batch = cur.fetchmany(bsz)
            if not batch:
                break
            dst_con.execute("BEGIN IMMEDIATE")
            try:
                blob_rows = []
                ep_rows = []
                for row in batch:
                    txt = row[4]
                    sha_b = core.content_sha_bytes(txt)
                    blob_rows.append((sha_b, txt))
                    ep_rows.append((
                        row[0], row[1], row[2], row[3], row[5], row[6],
                        row[7], row[8], row[9], row[10], row[11], row[12],
                        row[13], sha_b, row[15],
                    ))
                dst_con.executemany(ins_blob_sql, blob_rows)
                dst_con.executemany(ins_raw_sql, ep_rows)
                dst_con.execute("COMMIT")
            except Exception:
                try:
                    dst_con.execute("ROLLBACK")
                except Exception:
                    pass
                raise

        dst_con.executescript(NEW_BULK_INDEXES)
        dst_con.execute("INSERT INTO bulk_episodes_fts(bulk_episodes_fts) VALUES('rebuild')")
        dst_con.execute("INSERT INTO bulk_episodes_fts(bulk_episodes_fts) VALUES('optimize')")

        dst_stats = _row_multiset_digest(dst_con)
        if dst_stats["row_count"] != src_stats["row_count"]:
            raise RuntimeError(
                f"Row count mismatch: src={src_stats['row_count']} dst={dst_stats['row_count']}"
            )
        if dst_stats["id_content_multiset_sha256"] != src_stats["id_content_multiset_sha256"]:
            raise RuntimeError("SHA-256 multiset mismatch on (id, content).")
        if dst_stats["full_row_digest_sha256"] != src_stats["full_row_digest_sha256"]:
            raise RuntimeError("Full row metadata/content digest mismatch.")

        checks = _verify_fts_and_integrity(dst_con)
        dst_con.execute("PRAGMA optimize")
        # Mantieni staging in DELETE mode (gia impostato): 1 solo file per os.replace atomico.
        dst_con.close()
        dst_con = None
        os.chmod(str(staging), orig_mode)
        _fsync_file(staging)

        # Ultimo controllo anti-race sul sorgente subito prima dello swap (rileva anche UPDATE in-place).
        src_verify_2 = _row_multiset_digest(src_con)
        if (
            src_verify_2["row_count"] != src_stats["row_count"]
            or src_verify_2["max_id"] != src_stats["max_id"]
            or src_verify_2["full_row_digest_sha256"] != src_stats["full_row_digest_sha256"]
        ):
            raise RuntimeError(
                "Source bulk_archive.db modified during staging (digest mismatch); aborting replace."
            )
        cp2 = src_con.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
        _check_checkpoint_ok(cp2, "Source bulk_archive.db (pre-replace)")
        src_con.close()
        src_con = None

        # Chiude la finestra TOCTOU verificando 0 handle aperti dopo la chiusura di src_con.
        _check_no_open_handles([bulk_path, wal_path, shm_path])
        if wal_path.exists() and wal_path.stat().st_size > 0:
            raise RuntimeError(
                f"Source WAL ancora non vuoto dopo wal_checkpoint(TRUNCATE): {wal_path}"
            )

        backup_path.unlink(missing_ok=True)
        try:
            os.link(str(bulk_path), str(backup_path))
        except OSError:
            shutil.copy2(str(bulk_path), str(backup_path))
            os.chmod(str(backup_path), orig_mode)
        _fsync_file(backup_path)
        backup_created = True
        _fsync_dir(bulk_path.parent)

        os.replace(str(staging), str(bulk_path))
        swapped = True
        # Sicuro rimuovere entrambi i sidecar residui: lsof ha confermato 0 handle aperti.
        wal_path.unlink(missing_ok=True)
        shm_path.unlink(missing_ok=True)
        _fsync_dir(bulk_path.parent)

        # Verifica finale sul file canonico con rollback automatico in caso di errore.
        try:
            post_con = sqlite3.connect(str(bulk_path), timeout=30, isolation_level=None)
            post_checks = _verify_fts_and_integrity(post_con, run_fts_integrity=True)
            post_cnt = int(post_con.execute("SELECT COUNT(*) FROM bulk_episodes_raw").fetchone()[0])
            post_view_cnt = int(post_con.execute("SELECT COUNT(*) FROM bulk_episodes").fetchone()[0])
            post_blobs = int(post_con.execute("SELECT COUNT(*) FROM bulk_blobs").fetchone()[0])
            post_max = int(post_con.execute("SELECT COALESCE(MAX(id), 0) FROM bulk_episodes_raw").fetchone()[0])
            if (
                post_cnt != src_stats["row_count"]
                or post_view_cnt != src_stats["row_count"]
                or post_max != src_stats["max_id"]
                or post_blobs != dst_stats["unique_blobs"]
            ):
                raise RuntimeError(
                    f"Post-replace count mismatch: raw={post_cnt} view={post_view_cnt} "
                    f"max_id={post_max} blobs={post_blobs} expected_rows={src_stats['row_count']} "
                    f"expected_max={src_stats['max_id']} expected_blobs={dst_stats['unique_blobs']}"
                )
            jm_row = post_con.execute("PRAGMA journal_mode=WAL;").fetchone()
            jm = str(jm_row[0]).lower() if jm_row else ""
            if jm != "wal":
                raise RuntimeError(f"Expected journal_mode=wal after swap, got {jm!r}")
            post_checks["journal_mode"] = jm
            post_checks["post_row_count"] = post_cnt
            post_checks["post_blobs"] = post_blobs
            post_con.close()
            post_con = None
            swap_verified = True
        except Exception:
            if post_con is not None:
                try:
                    post_con.close()
                except Exception:
                    pass
                post_con = None
            if swapped and backup_created and backup_path.exists():
                os.replace(str(backup_path), str(bulk_path))
                wal_path.unlink(missing_ok=True)
                shm_path.unlink(missing_ok=True)
                _fsync_dir(bulk_path.parent)
                backup_created = False
                print("ROLLBACK: ripristinato bulk_archive.db da .pre-swap.bak", file=sys.stderr)
            raise

        if backup_created:
            _fsync_dir(bulk_path.parent)
            backup_path.unlink(missing_ok=True)
            _fsync_dir(bulk_path.parent)
            backup_created = False

        size_after = _file_size_with_wal(bulk_path)
        saved = size_before - size_after
        saved_pct = round(100.0 * saved / size_before, 2) if size_before else 0.0
        return {
            "status": "migrated",
            "path": str(bulk_path),
            "size_bytes_before": size_before,
            "size_bytes_after": size_after,
            "saved_bytes": saved,
            "saved_pct": saved_pct,
            "source": src_stats,
            "destination": dst_stats,
            "staging_checks": checks,
            "post_replace_checks": post_checks,
        }
    finally:
        if post_con is not None:
            try:
                post_con.close()
            except Exception:
                pass
        if dst_con is not None:
            try:
                dst_con.close()
            except Exception:
                pass
        if src_con is not None:
            try:
                src_con.close()
            except Exception:
                pass
        if not swapped and backup_created:
            backup_path.unlink(missing_ok=True)
        for p in (staging, Path(f"{staging}-wal"), Path(f"{staging}-shm")):
            if p.exists():
                p.unlink(missing_ok=True)


def optimize_memory_vacuum(db_dir: Path, dry_run: bool = False) -> dict:
    mem_path = db_dir / "memory.db"
    if not mem_path.exists():
        return {"status": "missing", "path": str(mem_path)}
    size_before = _file_size_with_wal(mem_path)
    if dry_run:
        con = sqlite3.connect(mem_path.resolve().as_uri() + "?mode=ro", uri=True, timeout=30)
        try:
            av = int(con.execute("PRAGMA auto_vacuum").fetchone()[0])
            pc = int(con.execute("PRAGMA page_count").fetchone()[0])
            fc = int(con.execute("PRAGMA freelist_count").fetchone()[0])
        finally:
            con.close()
        return {
            "status": "dry_run",
            "path": str(mem_path),
            "auto_vacuum": av,
            "page_count": pc,
            "freelist_count": fc,
            "size_bytes_before": size_before,
        }

    con = sqlite3.connect(str(mem_path), timeout=30, isolation_level=None)
    try:
        con.execute("PRAGMA busy_timeout=15000")
        av = int(con.execute("PRAGMA auto_vacuum").fetchone()[0])
        if av == 2:
            ic = con.execute("PRAGMA integrity_check").fetchone()[0]
            return {
                "status": "already_incremental",
                "path": str(mem_path),
                "auto_vacuum": av,
                "size_bytes": size_before,
                "integrity_check": ic,
            }
        cp_pre = con.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
        _check_checkpoint_ok(cp_pre, "memory.db (pre-vacuum)")
        con.execute("PRAGMA auto_vacuum=INCREMENTAL")
        con.execute("VACUUM")
        cp_post = con.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
        _check_checkpoint_ok(cp_post, "memory.db (post-vacuum)")
        av_after = int(con.execute("PRAGMA auto_vacuum").fetchone()[0])
        ic = con.execute("PRAGMA integrity_check").fetchone()[0]
        fk = con.execute("PRAGMA foreign_key_check").fetchall()
        if av_after != 2:
            raise RuntimeError(f"Expected auto_vacuum=2, got {av_after}")
        if ic != "ok":
            raise RuntimeError(f"memory.db integrity_check failed: {ic}")
        if fk:
            raise RuntimeError(f"memory.db foreign_key_check failed: {len(fk)} rows")
        size_after = _file_size_with_wal(mem_path)
        return {
            "status": "optimized",
            "path": str(mem_path),
            "auto_vacuum_before": av,
            "auto_vacuum_after": av_after,
            "size_bytes_before": size_before,
            "size_bytes_after": size_after,
            "integrity_check": ic,
            "foreign_key_errors": len(fk),
        }
    finally:
        con.close()


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Migra bulk_archive.db a dedup globale bulk_blobs + VIEW bulk_episodes."
    )
    parser.add_argument(
        "--db-dir",
        default=str(Path.home() / ".vivamem"),
        help="Directory contenente bulk_archive.db (e memory.db). Default: ~/.vivamem",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Analizza senza modificare alcun file su disco.",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=1000,
        help="Numero righe per transazione di staging (default: 1000).",
    )
    parser.add_argument(
        "--optimize-memory-vacuum",
        action="store_true",
        help="Imposta PRAGMA auto_vacuum=INCREMENTAL + VACUUM una tantum su memory.db.",
    )
    args = parser.parse_args()
    db_dir = Path(args.db_dir).expanduser().resolve()
    try:
        result: dict = {
            "db_dir": str(db_dir),
            "bulk_archive": migrate_bulk_archive(
                db_dir, dry_run=args.dry_run, batch_size=args.batch_size
            ),
        }
    except OpenHandleError as exc:
        print(str(exc), file=sys.stderr)
        return 2
    if args.optimize_memory_vacuum:
        result["memory_vacuum"] = optimize_memory_vacuum(db_dir, dry_run=args.dry_run)
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
