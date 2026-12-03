-- VivaMem 3.3 - migrazione 008: indice FTS5 sulle lezioni (lessons_fts)
-- per recupero dinamico legato alla query/task (memory_recall e compiler s4c).

CREATE VIRTUAL TABLE IF NOT EXISTS lessons_fts USING fts5(
    lesson, scope,
    content='lessons', content_rowid='id',
    tokenize='unicode61 remove_diacritics 2'
);

CREATE TRIGGER IF NOT EXISTS lessons_ai AFTER INSERT ON lessons BEGIN
    INSERT INTO lessons_fts(rowid, lesson, scope)
        VALUES (new.id, new.lesson, new.scope);
END;

CREATE TRIGGER IF NOT EXISTS lessons_ad AFTER DELETE ON lessons BEGIN
    INSERT INTO lessons_fts(lessons_fts, rowid, lesson, scope)
        VALUES ('delete', old.id, old.lesson, old.scope);
END;

CREATE TRIGGER IF NOT EXISTS lessons_au AFTER UPDATE OF lesson, scope ON lessons BEGIN
    INSERT INTO lessons_fts(lessons_fts, rowid, lesson, scope)
        VALUES ('delete', old.id, old.lesson, old.scope);
    INSERT INTO lessons_fts(rowid, lesson, scope)
        VALUES (new.id, new.lesson, new.scope);
END;
