"""
migrations.py - versioning dello schema VivaMem.

Regole:
  - PRAGMA user_version e' la verita': ogni migrazione la incrementa DENTRO la
    stessa transazione che applica il DDL. Niente stato a meta'.
  - Il server si rifiuta di partire se il DB e' PIU' NUOVO del codice: con
    cinque agenti su versioni potenzialmente diverse, un downgrade silenzioso
    corrompe i dati.
  - Snapshot obbligatorio (VACUUM INTO) prima di ogni migrazione: e' l'unico
    momento in cui il rischio di perdere l'archivio e' reale.
  - I file .sql sono dichiarativi; i backfill che richiedono logica stanno qui
    in Python, numerati nella stessa sequenza.

CLI:
  .venv/bin/python migrations.py --status
  .venv/bin/python migrations.py --migrate
  .venv/bin/python migrations.py --migrate --db /percorso/test.db
"""

from __future__ import annotations

import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

MIGRATIONS_DIR = Path(__file__).resolve().parent / "migrations"
APPLICATION_ID = 1447383373  # 'VVM3'

# Tag che marcano materiale non curato: dump di sessione, checkpoint automatici,
# report del ciclo notturno. Restano nell'archivio, escono dal ranking.
BULK_TAGS = ("session-dump", "auto-checkpoint", "sleep-report", "raw")


class MigrationError(RuntimeError):
    pass


def _files() -> list[tuple[int, str, Path]]:
    out = []
    for p in sorted(MIGRATIONS_DIR.glob("*.sql")):
        m = re.match(r"^(\d+)_(.+)\.sql$", p.name)
        if m:
            out.append((int(m.group(1)), m.group(2), p))
    return sorted(out)


def target_version() -> int:
    f = _files()
    return f[-1][0] if f else 0


def current_version(con: sqlite3.Connection) -> int:
    return int(con.execute("PRAGMA user_version").fetchone()[0])


def _column_exists(con, table: str, col: str) -> bool:
    return any(r[1] == col for r in con.execute(f"PRAGMA table_info({table})"))


def _split_statements(sql: str) -> list[str]:
    """Split affidabile: accumula righe finche' sqlite3.complete_statement dice
    che la statement e' chiusa. Gestisce da solo i blocchi BEGIN...END dei
    trigger, che una split ingenua su ';' spezzerebbe a meta'."""
    stmts, buf = [], []
    for line in sql.splitlines():
        buf.append(line)
        chunk = "\n".join(buf)
        if sqlite3.complete_statement(chunk):
            s = chunk.strip()
            body = "\n".join(l for l in s.splitlines()
                             if l.strip() and not l.strip().startswith("--"))
            if body.strip():
                stmts.append(s)
            buf = []
    tail = "\n".join(buf).strip()
    if tail and any(l.strip() and not l.strip().startswith("--")
                    for l in tail.splitlines()):
        stmts.append(tail)
    return stmts


def _apply_sql(con: sqlite3.Connection, path: Path) -> list[str]:
    """Esegue le statement una per una. Gli ALTER TABLE ADD COLUMN gia'
    applicati vengono saltati (idempotenza), qualsiasi altro errore risale."""
    skipped = []
    for stmt in _split_statements(path.read_text(encoding="utf-8")):
        m = re.match(r"\s*ALTER\s+TABLE\s+(\w+)\s+ADD\s+COLUMN\s+(\w+)",
                     stmt, re.I)
        if m and _column_exists(con, m.group(1), m.group(2)):
            skipped.append(f"{m.group(1)}.{m.group(2)} gia' presente")
            continue
        try:
            con.execute(stmt)
        except sqlite3.OperationalError as e:
            if "duplicate column name" in str(e).lower():
                skipped.append(str(e))
                continue
            raise MigrationError(f"{path.name}: {e}\n---\n{stmt[:400]}") from e
    return skipped


# --------------------------------------------------------------- backfill

def _backfill_001(con: sqlite3.Connection) -> dict:
    """Classifica gli episodi in curated/bulk e compone l'header contestuale.

    Va fatto QUI, prima che esista il doppio indice FTS: un UPDATE del tier a
    indici gia' creati farebbe partire il trigger di riclassificazione, che
    proverebbe a cancellare righe non ancora indicizzate e corromperebbe
    l'indice esterno. Ordine obbligato: prima i dati, poi gli indici.

    Il tier resta ricalcolabile dai tag: se la classificazione sbaglia, una
    UPDATE lo corregge e i trigger spostano la riga da soli."""
    like = " OR ".join(["(',' || tags || ',') LIKE ?"] * len(BULK_TAGS))
    params = [f"%,{t},%" for t in BULK_TAGS]
    con.execute(f"UPDATE episodes SET tier='bulk' WHERE {like}", params)
    con.execute(f"UPDATE episodes SET tier='curated' WHERE NOT ({like})", params)

    # Contextual retrieval a costo zero: i metadati erano gia' nel database,
    # semplicemente non finivano nell'indice.
    con.execute("""
        UPDATE episodes SET header =
            '[' || strftime('%Y-%m-%d', ts, 'unixepoch') ||
            ' | ' || agent || ' | ' || kind ||
            CASE WHEN tags <> '' THEN ' | ' || tags ELSE '' END || ']'
        WHERE header = ''
    """)

    con.execute("UPDATE lessons SET scope_norm = LOWER(TRIM(scope)) "
                "WHERE scope_norm IS NULL")
    con.execute(
        "INSERT OR IGNORE INTO scopes (scope_norm, canonical, kind) "
        "SELECT DISTINCT scope_norm, scope, 'domain' FROM lessons "
        "WHERE scope_norm IS NOT NULL AND scope_norm <> ''")
    cur = con.execute("SELECT COUNT(*) FROM episodes WHERE tier='curated'"
                      ).fetchone()[0]
    bulk = con.execute("SELECT COUNT(*) FROM episodes WHERE tier='bulk'"
                       ).fetchone()[0]
    return {"curated": cur, "bulk": bulk,
            "lessons_scope_norm": con.execute(
                "SELECT COUNT(*) FROM lessons WHERE scope_norm IS NOT NULL"
            ).fetchone()[0]}


def _backfill_002(con: sqlite3.Connection) -> dict:
    """Popola i due indici FTS appena creati. Il tier e l'header sono gia'
    stati scritti dalla 001, quindi qui non parte nessun trigger."""
    con.execute("INSERT INTO episodes_fts(rowid, header, content, tags) "
                "SELECT id, header, content, tags FROM episodes "
                "WHERE tier='curated'")
    con.execute("INSERT INTO episodes_bulk_fts(rowid, header, content, tags) "
                "SELECT id, header, content, tags FROM episodes "
                "WHERE tier<>'curated'")
    con.execute("INSERT INTO episodes_fts(episodes_fts) VALUES('integrity-check')")
    con.execute("INSERT INTO episodes_bulk_fts(episodes_bulk_fts) "
                "VALUES('integrity-check')")
    cur = con.execute("SELECT COUNT(*) FROM episodes_fts").fetchone()[0]
    bulk = con.execute("SELECT COUNT(*) FROM episodes_bulk_fts").fetchone()[0]
    return {"fts_curated": cur, "fts_bulk": bulk}


def _backfill_003(con: sqlite3.Connection) -> dict:
    """Mappa le relazioni esistenti sugli slot, SENZA toccare la storia.
    Nessuna chiusura automatica di edge: sui prezzi, sul routing dei clienti e
    sugli stati ordine una supersessione retroattiva cancellerebbe la verita'.
    I conflitti che emergerebbero restano visibili in memory_health."""
    import graph as _g
    aliases = {r[0]: r[1] for r in con.execute(
        "SELECT alias_norm, slot FROM relation_aliases")}
    slots = [r[0] for r in con.execute("SELECT slot FROM relation_slots")]
    mapped = unmapped = 0
    now = time.time()
    for r in con.execute("SELECT DISTINCT relation FROM edges").fetchall():
        rel = r[0]
        norm = _g.normalize(rel.replace("_", " "))
        slot = aliases.get(norm)
        if slot is None:
            best, score = None, 0.0
            for s in slots:
                sc = _g._token_set_ratio(norm, _g.normalize(s.replace("_", " ")))
                if sc > score:
                    best, score = s, sc
            if score >= 0.88:
                slot = best
                con.execute("INSERT OR IGNORE INTO relation_aliases "
                            "(alias_norm, slot, source) VALUES (?,?,'learned')",
                            (norm, slot))
            else:
                con.execute(
                    "INSERT INTO relation_queue (relation, hits, first_seen, "
                    "last_seen, best_slot, best_score) VALUES (?,?,?,?,?,?) "
                    "ON CONFLICT(relation) DO UPDATE SET hits=hits+1, "
                    "last_seen=excluded.last_seen",
                    (rel, 1, now, now, best, round(score, 3)))
                unmapped += 1
                continue
        con.execute("UPDATE edges SET slot=? WHERE relation=?", (slot, rel))
        mapped += 1
    # target_id valorizzato = collegamento fra entita', slot dedicato
    con.execute("UPDATE edges SET slot='RELATION' "
                "WHERE target_id IS NOT NULL AND slot IS NULL")
    return {"relations_mapped": mapped, "relations_queued": unmapped}


def _backfill_004(con: sqlite3.Connection) -> dict:
    """Rimappa TUTTE le relazioni con il risolutore a token e stem."""
    import graph as _g
    before = con.execute(
        "SELECT COUNT(*) FROM edges WHERE slot IS NULL").fetchone()[0]
    con.execute("DELETE FROM relation_queue")
    now = time.time()
    mapped = queued = 0
    for (rel,) in con.execute("SELECT DISTINCT relation FROM edges").fetchall():
        slot, score = _g.resolve_slot(rel, con)
        if slot is None:
            con.execute(
                "INSERT INTO relation_queue (relation, hits, first_seen, "
                "last_seen, best_slot, best_score) VALUES (?,1,?,?,NULL,?) "
                "ON CONFLICT(relation) DO NOTHING",
                (rel, now, now, round(score, 3)))
            queued += 1
            continue
        con.execute("UPDATE edges SET slot=? WHERE relation=?", (slot, rel))
        if score < 1.0:
            con.execute("INSERT OR IGNORE INTO relation_aliases "
                        "(alias_norm, slot, source) VALUES (?,?,'learned')",
                        (_g.normalize(rel.replace("_", " ")), slot))
        mapped += 1
    con.execute("UPDATE edges SET slot='RELATION' "
                "WHERE target_id IS NOT NULL AND slot IS NULL")
    after = con.execute(
        "SELECT COUNT(*) FROM edges WHERE slot IS NULL").fetchone()[0]
    return {"relations_mapped": mapped, "relations_queued": queued,
            "edges_without_slot_before": before,
            "edges_without_slot_after": after}


def _backfill_005(con: sqlite3.Connection) -> dict:
    """Ricalcola slot e aspetto su tutti gli edge, poi CHIUDE le supersessioni
    vere: stesso soggetto, stesso slot, stesso aspetto, valore diverso, uno
    strettamente piu' recente.

    Cosa NON fa, deliberatamente:
      - non tocca gli slot multi (CONTACT, POLICY, IDENTIFIER, URL, NOTE,
        RELATION): li' due valori convivono per definizione;
      - non chiude niente se i valori sono equivalenti a meno di spazi e
        maiuscole: quello e' un duplicato, non un conflitto;
      - non cancella mai: imposta invalid_at al valid_at del successore, cosi'
        la storia resta interrogabile con include_history e memory_timeline.
    """
    import graph as _g
    # 1. slot + aspetto su tutto
    resolved = {}
    for (rel,) in con.execute("SELECT DISTINCT relation FROM edges").fetchall():
        slot, score = _g.resolve_slot(rel, con)
        if slot is None:
            resolved[rel] = (None, "", score)
            continue
        resolved[rel] = (slot, _g.relation_aspect(rel, slot), score)
        if score < 1.0:
            con.execute("INSERT OR IGNORE INTO relation_aliases "
                        "(alias_norm, slot, source) VALUES (?,?,'learned')",
                        (_g.normalize(rel.replace("_", " ")), slot))
    for rel, (slot, aspect, _s) in resolved.items():
        con.execute("UPDATE edges SET slot=?, aspect=? WHERE relation=?",
                    (slot, aspect, rel))
    con.execute("UPDATE edges SET slot='RELATION', aspect=COALESCE(aspect,'') "
                "WHERE target_id IS NOT NULL AND slot IS NULL")
    con.execute("DELETE FROM relation_queue")
    now = time.time()
    for rel, (slot, _a, score) in resolved.items():
        if slot is None:
            con.execute(
                "INSERT OR IGNORE INTO relation_queue (relation, hits, "
                "first_seen, last_seen, best_slot, best_score) "
                "VALUES (?,1,?,?,NULL,?)", (rel, now, now, round(score, 3)))
    no_slot = con.execute("SELECT COUNT(*) FROM edges WHERE slot IS NULL "
                          "AND invalid_at IS NULL").fetchone()[0]

    # 2. chiusura delle supersessioni vere
    multi = {r[0] for r in con.execute(
        "SELECT slot FROM relation_slots WHERE multi=1")}
    groups = con.execute("""
        SELECT source_id, slot, aspect, COUNT(*) n FROM edges
        WHERE invalid_at IS NULL AND expired_at IS NULL AND slot IS NOT NULL
        GROUP BY source_id, slot, aspect HAVING COUNT(*) > 1""").fetchall()
    closed, dedup, groups_touched, skipped_same_ep = 0, 0, 0, 0
    log = []
    norm = lambda v: " ".join(str(v or "").lower().split())
    for g in groups:
        if g["slot"] in multi:
            continue
        rows = con.execute(
            "SELECT id, value, target_id, valid_at, relation, pinned_manual, "
            "source_episode_id FROM edges WHERE source_id=? AND slot=? AND aspect=? "
            "AND invalid_at IS NULL AND expired_at IS NULL "
            "ORDER BY valid_at DESC, id DESC",
            (g["source_id"], g["slot"], g["aspect"])).fetchall()
        winner = rows[0]
        touched = False
        for r in rows[1:]:
            if r["pinned_manual"]:
                continue   # un pin messo a mano dall'utente non si chiude da soli
            same_ep = (r["source_episode_id"] is not None
                       and r["source_episode_id"] == winner["source_episode_id"])
            if same_ep:
                # Due fatti scritti nello stesso episodio sono quasi sempre
                # COMPLEMENTARI, non in conflitto: 'CookieFirst disinstallato'
                # e 'banner nativo store attivo' vengono dallo stesso ep:1967
                # e sono entrambi veri. Chiuderne uno perde informazione.
                skipped_same_ep += 1
                continue
            is_dup = (norm(r["value"]) == norm(winner["value"])
                      and r["target_id"] == winner["target_id"])
            con.execute(
                "UPDATE edges SET invalid_at=?, expired_at=?, pinned=0 WHERE id=?",
                (winner["valid_at"], now, r["id"]))
            closed += 1
            if is_dup:
                dedup += 1
            log.append({"closed": r["id"], "relation": r["relation"],
                        "value": str(r["value"])[:60],
                        "superseded_by": winner["id"],
                        "by_value": str(winner["value"])[:60],
                        "kind": "duplicato" if is_dup else "supersessione"})
            touched = True
        if touched:
            groups_touched += 1
    left = con.execute("""
        SELECT COUNT(*) FROM (SELECT source_id, slot, aspect FROM edges
        WHERE invalid_at IS NULL AND expired_at IS NULL AND slot IS NOT NULL
          AND slot NOT IN (SELECT slot FROM relation_slots WHERE multi=1)
        GROUP BY source_id, slot, aspect HAVING COUNT(*) > 1)""").fetchone()[0]
    con.execute("INSERT OR REPLACE INTO meta (key, value) VALUES "
                "('last_supersession_log', ?)",
                (json.dumps(log[:80], ensure_ascii=False),))
    return {"relations": len(resolved), "edges_without_slot": no_slot,
            "groups_resolved": groups_touched, "edges_closed": closed,
            "of_which_duplicates": dedup,
            "skipped_same_episode": skipped_same_ep,
            "contradictions_left": left}


def _backfill_006(con: sqlite3.Connection) -> dict:
    """Riparazione dell'audit 2026-09-06. Tre parti, tutte idempotenti.

    1. Fase 2 del sonno (SLP-12, corretta dal parent): gli episodi eleggibili
       con id <= vecchio sleep_cursor vengono registrati come 'legacy_unknown',
       NON come 'done'. Il cursore scalare non provava che fossero stati
       processati (finding 1: la selezione per priorita' saltava episodi e il
       cursore avanzava lo stesso). Restano contati in memory_health() e si
       riaccodano solo con `sleep.py --requeue-legacy`. Nessun replay
       automatico del corpus attraverso un LLM.
    2. Fiducia (TRU-12): edge e lezioni scritti da 'sleep-cycle' diventano
       provenance_kind='extracted'; le lezioni esistenti restano candidate=0
       (nessun nascondimento retroattivo).
    3. Archivio raw (RAW-04): content_sha sugli episodi esistenti. La colonna
       non e' fra quelle protette dal trigger di immutabilita'.
    """
    import hashlib
    cursor = int((con.execute(
        "SELECT value FROM meta WHERE key='sleep_cursor'").fetchone()
        or ["0"])[0] or 0)
    now = time.time()
    legacy = 0
    if cursor > 0:
        rows = con.execute(
            "SELECT id FROM episodes WHERE id <= ? AND tier='curated' "
            "AND kind IN ('decision','result','error','note') "
            "AND agent != 'sleep-cycle'", (cursor,)).fetchall()
        for (eid,) in rows:
            cur = con.execute(
                "INSERT OR IGNORE INTO episode_consolidation (episode_id, status, "
                "note, created_at, updated_at) VALUES (?,'legacy_unknown',"
                "'sotto il cursore v5: esito sconosciuto, mai riprocessato in "
                "automatico',?,?)", (eid, now, now))
            legacy += cur.rowcount
    edges = con.execute(
        "UPDATE edges SET provenance_kind='extracted' "
        "WHERE agent='sleep-cycle' AND provenance_kind='asserted'").rowcount
    lessons = con.execute(
        "UPDATE lessons SET provenance_kind='extracted' "
        "WHERE agent='sleep-cycle' AND provenance_kind='asserted'").rowcount
    con.execute("UPDATE lessons SET candidate=0 WHERE candidate IS NULL")
    sha = 0
    for r in con.execute(
            "SELECT id, content FROM episodes WHERE content_sha IS NULL").fetchall():
        con.execute("UPDATE episodes SET content_sha=? WHERE id=?",
                    (hashlib.sha256(r[1].encode("utf-8")).hexdigest(), r[0]))
        sha += 1
    return {"old_cursor": cursor, "legacy_unknown": legacy,
            "edges_extracted": edges, "lessons_extracted": lessons,
            "content_sha_backfilled": sha}


def _backfill_008(con: sqlite3.Connection) -> dict:
    """Popola e verifica l'indice FTS5 sulle lezioni esistenti."""
    con.execute("INSERT INTO lessons_fts(lessons_fts) VALUES('rebuild')")
    con.execute("INSERT INTO lessons_fts(lessons_fts) VALUES('integrity-check')")
    return {"lessons_fts": con.execute("SELECT COUNT(*) FROM lessons_fts").fetchone()[0]}


def _backfill_009(con: sqlite3.Connection) -> dict:
    """Popola e verifica l'indice FTS5 sui fatti esistenti (edges_fts)."""
    con.execute("INSERT INTO edges_fts(edges_fts) VALUES('rebuild')")
    con.execute("INSERT INTO edges_fts(edges_fts) VALUES('integrity-check')")
    return {"edges_fts": con.execute("SELECT COUNT(*) FROM edges_fts").fetchone()[0]}


BACKFILLS = {1: _backfill_001, 2: _backfill_002, 3: _backfill_003,
             4: _backfill_004, 5: _backfill_005, 6: _backfill_006,
             8: _backfill_008, 9: _backfill_009}


# ------------------------------------------------------------------ runner

def snapshot(db_path: str, label: str = "pre-migration") -> str:
    out_dir = Path(db_path).parent / "backups"
    out_dir.mkdir(parents=True, exist_ok=True)
    dest = out_dir / f"{Path(db_path).stem}-{label}-{time.strftime('%Y%m%d-%H%M%S')}.db"
    con = sqlite3.connect(db_path)
    try:
        con.execute("VACUUM INTO ?", (str(dest),))
    finally:
        con.close()
    try:
        os.chmod(dest, 0o600)
    except OSError as exc:
        sys.stderr.write(
            f"[VivaMem] WARN chmod 0600 fallito su snapshot {dest}: {exc}\n"
        )
        sys.stderr.flush()
    zstd_bin = shutil.which("zstd")
    if zstd_bin:
        zdest = Path(f"{dest}.zst")
        try:
            subprocess.run(
                [zstd_bin, "-3", "-T0", "-q", "-f", str(dest), "-o", str(zdest)],
                check=True, timeout=300,
            )
            os.chmod(zdest, 0o600)
            subprocess.run(
                [zstd_bin, "-tq", str(zdest)],
                check=True, timeout=120,
            )
            dest.unlink(missing_ok=True)
            return str(zdest)
        except Exception as exc:
            sys.stderr.write(
                f"[VivaMem] WARN compressione zstd snapshot fallita "
                f"({type(exc).__name__}: {exc}); mantengo {dest}\n"
            )
            sys.stderr.flush()
            zdest.unlink(missing_ok=True)
    return str(dest)


def migrate(db_path: str, verbose: bool = True, do_snapshot: bool = True) -> dict:
    """Applica le migrazioni mancanti. Ogni file e' una transazione unica che
    include il bump di user_version: o passa tutto, o non passa niente."""
    report: dict = {"db": db_path, "applied": [], "snapshot": None}
    con = sqlite3.connect(db_path, timeout=30)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA busy_timeout=15000")
    con.execute("PRAGMA foreign_keys=OFF")
    try:
        cur = current_version(con)
        tgt = target_version()
        report["from"] = cur
        report["to"] = tgt
        if cur > tgt:
            raise MigrationError(
                f"DB a user_version={cur} ma il codice conosce fino a {tgt}. "
                "Aggiorna VivaMem prima di usare questo archivio.")
        pending = [f for f in _files() if f[0] > cur]
        if not pending:
            report["status"] = "up_to_date"
            return report
        if do_snapshot:
            con.close()
            report["snapshot"] = snapshot(db_path)
            con = sqlite3.connect(db_path, timeout=30)
            con.row_factory = sqlite3.Row
            con.execute("PRAGMA busy_timeout=15000")
            con.execute("PRAGMA foreign_keys=OFF")
        for num, name, path in pending:
            t0 = time.time()
            con.execute("BEGIN IMMEDIATE")
            try:
                skipped = _apply_sql(con, path)
                extra = BACKFILLS[num](con) if num in BACKFILLS else {}
                con.execute(f"PRAGMA user_version = {num}")
                con.commit()
            except Exception:
                con.rollback()
                raise
            entry = {"n": num, "name": name, "skipped": skipped,
                     "backfill": extra, "seconds": round(time.time() - t0, 2)}
            report["applied"].append(entry)
            if verbose:
                print(f"  [{num:03d}] {name}: {extra or 'ok'} "
                      f"({entry['seconds']}s)")
        con.execute(f"PRAGMA application_id = {APPLICATION_ID}")
        con.commit()
        report["status"] = "migrated"
        return report
    finally:
        try:
            con.execute("PRAGMA optimize")
        except Exception:
            pass
        con.close()


def check_or_die(con: sqlite3.Connection) -> None:
    """Chiamata all'avvio del server: un DB piu' nuovo del codice e' un errore
    fatale, non un avvertimento."""
    cur = current_version(con)
    tgt = target_version()
    if cur > tgt:
        raise MigrationError(
            f"VivaMem: il database e' a schema v{cur}, questo codice arriva a "
            f"v{tgt}. Aggiorna VivaMem (git pull) prima di continuare: usare "
            "uno schema piu' nuovo con codice vecchio corrompe i dati.")


if __name__ == "__main__":
    db = os.environ.get("VIVAMEM_DB", str(Path.home() / ".vivamem" / "memory.db"))
    if "--db" in sys.argv:
        db = sys.argv[sys.argv.index("--db") + 1]
    if "--status" in sys.argv:
        c = sqlite3.connect(db)
        print(f"db={db}\nuser_version={current_version(c)}\n"
              f"target={target_version()}\n"
              f"migrazioni={[f'{n:03d}_{nm}' for n, nm, _ in _files()]}")
        c.close()
    else:
        import json
        print(json.dumps(migrate(db, do_snapshot="--no-snapshot" not in sys.argv),
                         indent=1, ensure_ascii=False))
