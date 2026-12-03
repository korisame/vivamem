-- VivaMem 3.0 - migrazione 002: due indici FTS (curated / bulk) + header
--
-- Perche': 2.336 episodi su 3.872 sono code di transcript e pesano 25,8 MB su
-- 27,4. Nello stesso indice del materiale curato falsano avgdl e IDF di BM25,
-- e penalizzano sistematicamente gli episodi corti ad alto valore.
-- Il filtro passa da "NOT LIKE a valle del punteggio" a strutturale.
--
-- Il backfill del tier e la popolazione degli indici li fa migrations.py in
-- Python (serve logica sui tag), qui c'e' solo lo schema.

DROP TRIGGER IF EXISTS episodes_ai;
DROP TABLE IF EXISTS episodes_fts;
DROP TABLE IF EXISTS episodes_bulk_fts;

-- remove_diacritics 2: "perche" trova "perché", "citta" trova "città".
CREATE VIRTUAL TABLE episodes_fts USING fts5(
    header, content, tags,
    content='episodes', content_rowid='id',
    tokenize='unicode61 remove_diacritics 2'
);

CREATE VIRTUAL TABLE episodes_bulk_fts USING fts5(
    header, content, tags,
    content='episodes', content_rowid='id',
    tokenize='unicode61 remove_diacritics 2'
);

-- Instradamento in scrittura: l'episodio finisce in UN solo indice.
CREATE TRIGGER episodes_ai AFTER INSERT ON episodes BEGIN
    INSERT INTO episodes_fts(rowid, header, content, tags)
        SELECT new.id, new.header, new.content, new.tags
        WHERE new.tier = 'curated';
    INSERT INTO episodes_bulk_fts(rowid, header, content, tags)
        SELECT new.id, new.header, new.content, new.tags
        WHERE new.tier <> 'curated';
END;

-- Riclassificazione: sposta la riga da un indice all'altro senza perderla.
CREATE TRIGGER episodes_au_tier AFTER UPDATE OF tier ON episodes
WHEN old.tier <> new.tier BEGIN
    INSERT INTO episodes_fts(episodes_fts, rowid, header, content, tags)
        SELECT 'delete', old.id, old.header, old.content, old.tags
        WHERE old.tier = 'curated';
    INSERT INTO episodes_bulk_fts(episodes_bulk_fts, rowid, header, content, tags)
        SELECT 'delete', old.id, old.header, old.content, old.tags
        WHERE old.tier <> 'curated';
    INSERT INTO episodes_fts(rowid, header, content, tags)
        SELECT new.id, new.header, new.content, new.tags
        WHERE new.tier = 'curated';
    INSERT INTO episodes_bulk_fts(rowid, header, content, tags)
        SELECT new.id, new.header, new.content, new.tags
        WHERE new.tier <> 'curated';
END;

-- Cancellazione: tiene allineato l'indice esterno (normalmente bloccata dal
-- trigger di append-only qui sotto, ma se si sblocca deve restare coerente).
CREATE TRIGGER episodes_ad AFTER DELETE ON episodes BEGIN
    INSERT INTO episodes_fts(episodes_fts, rowid, header, content, tags)
        SELECT 'delete', old.id, old.header, old.content, old.tags
        WHERE old.tier = 'curated';
    INSERT INTO episodes_bulk_fts(episodes_bulk_fts, rowid, header, content, tags)
        SELECT 'delete', old.id, old.header, old.content, old.tags
        WHERE old.tier <> 'curated';
END;

-- ------------------------------------------------- append-only come vincolo
-- Finora era una convenzione scritta nel docstring. Ora lo impone il database.
-- Le colonne mutabili restano tali: tier, access_count, last_access, trust,
-- source_kind, session_id, header (composto in scrittura).
CREATE TRIGGER episodes_immutable
BEFORE UPDATE OF content, tags, kind, ts, agent, importance ON episodes
BEGIN
    SELECT RAISE(ABORT, 'episodes append-only: content/tags/kind/ts/agent/importance immutabili. Per correggere usa memory_correct_episode(id, correzione).');
END;

-- Cancellazione bloccata, con via d'uscita deliberata e tracciabile:
--   INSERT OR REPLACE INTO meta VALUES('unlock_delete','1');  -- poi rimettere '0'
CREATE TRIGGER episodes_no_delete BEFORE DELETE ON episodes
WHEN COALESCE((SELECT value FROM meta WHERE key='unlock_delete'), '0') <> '1'
BEGIN
    SELECT RAISE(ABORT, 'episodes append-only: DELETE vietato. Sbloccare con meta.unlock_delete=1 solo per rimuovere dati di test.');
END;
