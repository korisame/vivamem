-- VivaMem 3.0 - migrazione 001: fondamenta
-- Versioning dello schema, tier curated/bulk, colonne di ranking, provenienza,
-- slot delle relazioni, indici, trigger di append-only.
-- Idempotente per costruzione: ogni oggetto usa IF NOT EXISTS e ogni ALTER e'
-- eseguito solo se la colonna manca (il runner in migrations.py lo garantisce).

PRAGMA application_id = 1447383373;   -- 'VVM3'

-- ------------------------------------------------------------------ episodi
-- tier: 'curated' = memoria vera, 'bulk' = dump e rumore (indice FTS separato)
ALTER TABLE episodes ADD COLUMN tier TEXT NOT NULL DEFAULT 'curated';
-- header contestuale composto dai metadati in scrittura (contextual retrieval)
ALTER TABLE episodes ADD COLUMN header TEXT NOT NULL DEFAULT '';
-- provenienza: da dove viene il contenuto e quanto ci si puo' fidare
ALTER TABLE episodes ADD COLUMN source_kind TEXT;
ALTER TABLE episodes ADD COLUMN trust INTEGER;
-- sessione di origine: serve al contiguity buffer del retrieval
ALTER TABLE episodes ADD COLUMN session_id TEXT;

-- -------------------------------------------------------------------- edges
ALTER TABLE edges ADD COLUMN slot TEXT;              -- vocabolario chiuso
ALTER TABLE edges ADD COLUMN state_rank REAL NOT NULL DEFAULT 0;
ALTER TABLE edges ADD COLUMN pinned_manual INTEGER NOT NULL DEFAULT 0;
ALTER TABLE edges ADD COLUMN cited_count INTEGER NOT NULL DEFAULT 0;
ALTER TABLE edges ADD COLUMN recall_count INTEGER NOT NULL DEFAULT 0;
ALTER TABLE edges ADD COLUMN last_recall_at REAL;
ALTER TABLE edges ADD COLUMN valid_until REAL;       -- TTL semantico
ALTER TABLE edges ADD COLUMN source_kind TEXT;
ALTER TABLE edges ADD COLUMN trust INTEGER;

-- ------------------------------------------------------------------ lezioni
ALTER TABLE lessons ADD COLUMN shown_count INTEGER NOT NULL DEFAULT 0;
ALTER TABLE lessons ADD COLUMN used_count INTEGER NOT NULL DEFAULT 0;
ALTER TABLE lessons ADD COLUMN revision_count INTEGER NOT NULL DEFAULT 0;
ALTER TABLE lessons ADD COLUMN scope_norm TEXT;
ALTER TABLE lessons ADD COLUMN source_kind TEXT;
ALTER TABLE lessons ADD COLUMN trust INTEGER;
ALTER TABLE lessons ADD COLUMN retired_at REAL;
ALTER TABLE lessons ADD COLUMN retired_reason TEXT;

-- --------------------------------------------------- vocabolario relazioni
CREATE TABLE IF NOT EXISTS relation_slots (
    slot        TEXT PRIMARY KEY,
    label       TEXT NOT NULL DEFAULT '',
    multi       INTEGER NOT NULL DEFAULT 0,   -- 1 = accumula, non supersede
    volatile    INTEGER NOT NULL DEFAULT 0,   -- 1 = soggetto a decadimento
    half_life_d REAL,                          -- giorni, solo se volatile
    description TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS relation_aliases (
    alias_norm TEXT PRIMARY KEY,
    slot       TEXT NOT NULL,
    source     TEXT NOT NULL DEFAULT 'seed'   -- seed|learned|manual
);

-- relazioni non mappate: visibili, smaltibili, mai fuse in automatico
CREATE TABLE IF NOT EXISTS relation_queue (
    relation   TEXT PRIMARY KEY,
    hits       INTEGER NOT NULL DEFAULT 1,
    first_seen REAL NOT NULL,
    last_seen  REAL NOT NULL,
    best_slot  TEXT,
    best_score REAL,
    status     TEXT NOT NULL DEFAULT 'pending'  -- pending|mapped|ignored
);

-- ----------------------------------------------------------- scope lezioni
CREATE TABLE IF NOT EXISTS scopes (
    scope_norm TEXT PRIMARY KEY,
    canonical  TEXT NOT NULL,
    kind       TEXT NOT NULL DEFAULT 'domain'  -- global|agent|domain
);

-- ------------------------------------------------- telemetria del retrieval
-- Una riga per chiamata di recall: senza questa non si misura niente.
CREATE TABLE IF NOT EXISTS recall_log (
    id         INTEGER PRIMARY KEY,
    ts         REAL NOT NULL,
    agent      TEXT NOT NULL DEFAULT 'unknown',
    query      TEXT NOT NULL,
    k          INTEGER NOT NULL,
    n_results  INTEGER NOT NULL,
    ids        TEXT NOT NULL DEFAULT '',       -- csv degli episode id serviti
    latency_ms REAL NOT NULL DEFAULT 0,
    branches   TEXT NOT NULL DEFAULT ''        -- json: dimensione per ramo
);
CREATE INDEX IF NOT EXISTS idx_recall_log_ts ON recall_log(ts);

-- ------------------------------------------------------------------ indici
CREATE INDEX IF NOT EXISTS idx_episodes_kind_id  ON episodes(kind, id DESC);
CREATE INDEX IF NOT EXISTS idx_episodes_ts       ON episodes(ts);
CREATE INDEX IF NOT EXISTS idx_episodes_tier_ts  ON episodes(tier, ts);
CREATE INDEX IF NOT EXISTS idx_episodes_session  ON episodes(session_id, id);
CREATE INDEX IF NOT EXISTS idx_edges_slot        ON edges(source_id, slot, invalid_at);
CREATE INDEX IF NOT EXISTS idx_edges_rank        ON edges(state_rank DESC);
CREATE INDEX IF NOT EXISTS idx_edges_ep          ON edges(source_episode_id);
CREATE INDEX IF NOT EXISTS idx_entities_type     ON entities(type, merged_into);
CREATE INDEX IF NOT EXISTS idx_lessons_active    ON lessons(active, used_count DESC);
