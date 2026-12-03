-- VivaMem 3.2 - migrazione 007: registro dei segmenti dell'archivio raw
-- (audit 2026-09-06, round 3, RAW-06 / INV-4.2).
--
-- Additiva: una tabella nuova e colonne con default su raw_sources. Nessuna
-- riga esistente viene toccata. Serve al protocollo di ripresa esattamente-
-- una-volta di hooks/session_dump.py: ogni delta appeso all'archivio
-- originale e' un segmento incorniciato (header con seq, intervallo di byte
-- del transcript, sha256 e lunghezza del corpo) e ha qui la sua riga, scritta
-- nella STESSA transazione che avanza ingested_offset. Il file viene appeso
-- e sincronizzato PRIMA di quella transazione: un crash fra i due lascia una
-- coda non registrata che la prossima esecuzione adotta (stesso sha, stesso
-- intervallo) o, se incompleta, mette da parte in un file .partial-* senza
-- cancellare nulla di registrato.
--
-- Vocabolario chiuso (INV-0.3), verificato nei test:
--   raw_sources.archive_state : ok|missing|truncated|corrupt

CREATE TABLE IF NOT EXISTS raw_segments (
    id              INTEGER PRIMARY KEY,
    session_id      TEXT NOT NULL,
    transcript_path TEXT NOT NULL,
    archive_path    TEXT NOT NULL,
    seq             INTEGER NOT NULL,           -- progressivo per archivio
    offset_from     INTEGER NOT NULL,           -- byte del transcript coperti
    offset_to       INTEGER NOT NULL,
    archive_start   INTEGER NOT NULL,           -- byte dell'archivio coperti
    archive_end     INTEGER NOT NULL,
    header          TEXT NOT NULL,              -- riga di cornice, senza segreti
    body_sha256     TEXT NOT NULL,
    body_bytes      INTEGER NOT NULL,
    event           TEXT,
    created_at      REAL NOT NULL,
    UNIQUE(archive_path, seq)
);
CREATE INDEX IF NOT EXISTS idx_raw_segments_source
    ON raw_segments(session_id, transcript_path, seq);

ALTER TABLE raw_sources ADD COLUMN archive_state TEXT NOT NULL DEFAULT 'ok';
ALTER TABLE raw_sources ADD COLUMN archive_error TEXT;
ALTER TABLE raw_sources ADD COLUMN archive_checked_at REAL;
ALTER TABLE raw_sources ADD COLUMN segments INTEGER NOT NULL DEFAULT 0;
