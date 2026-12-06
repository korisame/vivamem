-- VivaMem 4.0 - migrazione 009: dossier vivi, distillazione bulk,
-- evoluzione lezioni, open_loops proattivi e ricerca FTS5 sui fatti.

CREATE TABLE IF NOT EXISTS entity_briefs (
    entity_id     INTEGER PRIMARY KEY REFERENCES entities(id) ON DELETE CASCADE,
    brief_md      TEXT NOT NULL,
    summary_hash  TEXT NOT NULL,
    fact_count    INTEGER NOT NULL DEFAULT 0,
    rel_count     INTEGER NOT NULL DEFAULT 0,
    edge_ids      TEXT NOT NULL DEFAULT '',
    generated_by  TEXT NOT NULL DEFAULT 'deterministic',
    updated_at    REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_entity_briefs_updated
    ON entity_briefs(updated_at DESC);

CREATE TABLE IF NOT EXISTS bulk_distill_log (
    chunk_id             INTEGER PRIMARY KEY,
    session_id           TEXT,
    status               TEXT NOT NULL,  -- skipped_noise|distilled|empty|error
    score                REAL NOT NULL DEFAULT 0.0,
    signals              TEXT NOT NULL DEFAULT '',
    extracted_episode_id INTEGER,
    processed_at         REAL NOT NULL,
    note                 TEXT
);

CREATE INDEX IF NOT EXISTS idx_bulk_distill_status
    ON bulk_distill_log(status, processed_at DESC);

CREATE TABLE IF NOT EXISTS lesson_merges (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    scope_norm    TEXT NOT NULL DEFAULT 'global',
    survivor_id   INTEGER NOT NULL,
    merged_ids    TEXT NOT NULL,         -- JSON list of redundant lesson ids
    merged_lesson TEXT NOT NULL,
    similarity    REAL NOT NULL,
    status        TEXT NOT NULL DEFAULT 'pending', -- pending|accepted|rejected
    reason        TEXT,
    decided_by    TEXT,
    decided_at    REAL,
    created_at    REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_lesson_merges_status
    ON lesson_merges(status, similarity DESC);

CREATE TABLE IF NOT EXISTS open_loops (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    dedup_key         TEXT UNIQUE NOT NULL,
    title             TEXT NOT NULL,
    kind              TEXT NOT NULL DEFAULT 'followup', -- deadline|followup|quote|contradiction|verify
    entity_name       TEXT,
    due_at            REAL,
    source_episode_id INTEGER,
    source_edge_id    INTEGER,
    status            TEXT NOT NULL DEFAULT 'open',     -- open|done|dismissed|auto_closed
    confidence        REAL NOT NULL DEFAULT 0.7,
    created_at        REAL NOT NULL,
    updated_at        REAL NOT NULL,
    closed_at         REAL,
    close_reason      TEXT
);

CREATE INDEX IF NOT EXISTS idx_open_loops_status
    ON open_loops(status, due_at);

CREATE VIRTUAL TABLE IF NOT EXISTS edges_fts USING fts5(
    fact, relation, aspect,
    content='edges', content_rowid='id',
    tokenize='unicode61 remove_diacritics 2'
);

CREATE TRIGGER IF NOT EXISTS edges_ai AFTER INSERT ON edges BEGIN
    INSERT INTO edges_fts(rowid, fact, relation, aspect)
        VALUES (new.id, new.fact, new.relation, new.aspect);
END;

CREATE TRIGGER IF NOT EXISTS edges_ad AFTER DELETE ON edges BEGIN
    INSERT INTO edges_fts(edges_fts, rowid, fact, relation, aspect)
        VALUES ('delete', old.id, old.fact, old.relation, old.aspect);
END;

CREATE TRIGGER IF NOT EXISTS edges_au AFTER UPDATE OF fact, relation, aspect ON edges BEGIN
    INSERT INTO edges_fts(edges_fts, rowid, fact, relation, aspect)
        VALUES ('delete', old.id, old.fact, old.relation, old.aspect);
    INSERT INTO edges_fts(rowid, fact, relation, aspect)
        VALUES (new.id, new.fact, new.relation, new.aspect);
END;
