-- VivaMem 3.2 - migrazione 006: riparazione dell'audit 2026-09-06
--
-- Additiva per costruzione: nuove tabelle, colonne nullable o con default.
-- Nessuna colonna viene rinominata, riscritta o eliminata; il rollback e' lo
-- snapshot pre-migrazione scritto da migrations.py. Il codice v5 ignora le
-- colonne nuove ma si rifiuta di partire su user_version=6 (protezione
-- voluta, vedi migrations.check_or_die).
--
-- Vocabolari chiusi (INV-0.3), documentati qui e verificati nei test:
--   episode_consolidation.status : pending|claimed|done|failed|quarantined|legacy_unknown
--   sleep_jobs.status            : claimed|done|failed|aborted
--   edges.provenance_kind        : asserted|extracted|migrated
--   lessons.provenance_kind      : asserted|extracted|migrated
--   fact_proposals.status        : pending|accepted|rejected
--   runner_log.purpose           : probe|phase2
--
-- 'legacy_unknown' (correzione del parent, SLP-12): gli episodi sotto il
-- vecchio cursore scalare NON vengono marcati 'done', perche' il cursore non
-- provava che fossero stati processati (finding 1 dell'audit). Restano
-- visibili in memory_health() e si riaccodano SOLO con un comando esplicito
-- (sleep.py --requeue-legacy). Nessun replay automatico del corpus privato.

-- ------------------------------------------------------ fase 2 del sonno
CREATE TABLE IF NOT EXISTS episode_consolidation (
    episode_id INTEGER PRIMARY KEY,
    status     TEXT NOT NULL DEFAULT 'pending',
    batch_key  TEXT,
    attempts   INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    note       TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_consolidation_status
    ON episode_consolidation(status, episode_id);

CREATE TABLE IF NOT EXISTS sleep_jobs (
    id               INTEGER PRIMARY KEY,
    batch_key        TEXT NOT NULL UNIQUE,   -- sha256(prompt_version | sorted ids)
    status           TEXT NOT NULL,
    episode_ids      TEXT NOT NULL,          -- csv
    prompt_version   TEXT NOT NULL DEFAULT '',
    runner           TEXT,
    model            TEXT,
    prompt_chars     INTEGER NOT NULL DEFAULT 0,
    response_chars   INTEGER NOT NULL DEFAULT 0,
    clipped_episodes INTEGER NOT NULL DEFAULT 0,
    edges_applied    INTEGER NOT NULL DEFAULT 0,
    lessons_applied  INTEGER NOT NULL DEFAULT 0,
    proposals_queued INTEGER NOT NULL DEFAULT 0,
    raw_response     TEXT,                   -- capped at 64k chars
    error            TEXT,
    created_at       REAL NOT NULL,
    finished_at      REAL
);

-- --------------------------------------------------------- fiducia (TRU)
ALTER TABLE edges   ADD COLUMN provenance_kind TEXT NOT NULL DEFAULT 'asserted';
ALTER TABLE edges   ADD COLUMN needs_review INTEGER NOT NULL DEFAULT 0;
ALTER TABLE edges   ADD COLUMN support_count INTEGER NOT NULL DEFAULT 1;
ALTER TABLE lessons ADD COLUMN source_episode_id INTEGER;
ALTER TABLE lessons ADD COLUMN provenance_kind TEXT NOT NULL DEFAULT 'asserted';
ALTER TABLE lessons ADD COLUMN candidate INTEGER NOT NULL DEFAULT 0;

CREATE TABLE IF NOT EXISTS episode_verifications (
    id                      INTEGER PRIMARY KEY,
    episode_id              INTEGER NOT NULL,
    verified_by             TEXT NOT NULL,
    note                    TEXT NOT NULL,
    verification_episode_id INTEGER NOT NULL,
    created_at              REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_verifications_ep ON episode_verifications(episode_id);

CREATE TABLE IF NOT EXISTS fact_proposals (
    id                INTEGER PRIMARY KEY,
    batch_key         TEXT,
    source            TEXT NOT NULL,
    relation          TEXT NOT NULL,
    value             TEXT,
    target            TEXT,
    confidence        REAL NOT NULL,
    source_episode_id INTEGER NOT NULL,
    conflicts_edge_id INTEGER,
    status            TEXT NOT NULL DEFAULT 'pending',
    decided_by        TEXT,
    decided_at        REAL,
    reason            TEXT,
    created_at        REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_proposals_status ON fact_proposals(status, id);

-- ------------------------------------------------ sostegno per fonte (DDP)
CREATE TABLE IF NOT EXISTS edge_support (
    edge_id    INTEGER NOT NULL,
    episode_id INTEGER NOT NULL,
    agent      TEXT NOT NULL,
    created_at REAL NOT NULL,
    UNIQUE(edge_id, episode_id)
);

-- ------------------------------------------------- archivio raw (RAW)
ALTER TABLE episodes ADD COLUMN content_sha TEXT;          -- sha256 hex del contenuto salvato
ALTER TABLE episodes ADD COLUMN parent_episode_id INTEGER; -- catena di continuazione
CREATE INDEX IF NOT EXISTS idx_episodes_sha ON episodes(session_id, content_sha);
CREATE INDEX IF NOT EXISTS idx_episodes_parent ON episodes(parent_episode_id);

-- Registro delle sorgenti di trascrizione: UNA riga per (sessione, file).
-- archive_path e' l'originale COMPLETO e NON redatto, con permessi 0600;
-- i chunk in `episodes` sono il derivato redatto e ricercabile.
CREATE TABLE IF NOT EXISTS raw_sources (
    id              INTEGER PRIMARY KEY,
    session_id      TEXT NOT NULL,
    agent           TEXT NOT NULL,
    transcript_path TEXT NOT NULL,
    archive_path    TEXT NOT NULL,
    ingested_offset INTEGER NOT NULL DEFAULT 0,  -- byte del transcript consumati
    archive_sha256  TEXT,
    archive_bytes   INTEGER NOT NULL DEFAULT 0,
    chunks          INTEGER NOT NULL DEFAULT 0,
    redactions      INTEGER NOT NULL DEFAULT 0,
    last_event      TEXT,
    created_at      REAL NOT NULL,
    updated_at      REAL NOT NULL,
    UNIQUE(session_id, transcript_path)
);

-- ------------------------------------------------ ciclo di vita task (TSK)
ALTER TABLE agent_state ADD COLUMN expires_at REAL;
ALTER TABLE agent_state ADD COLUMN task_id TEXT;

-- --------------------------------------------------- telemetria runner (PKG)
CREATE TABLE IF NOT EXISTS runner_log (
    id           INTEGER PRIMARY KEY,
    ts           REAL NOT NULL,           -- istante dell'invocazione
    created_at   REAL NOT NULL,           -- INV-0.3 (uguale a ts)
    runner       TEXT NOT NULL,
    model        TEXT,
    purpose      TEXT NOT NULL,
    rc           INTEGER,
    duration_s   REAL,
    prompt_chars INTEGER,
    output_chars INTEGER,
    error        TEXT
);
