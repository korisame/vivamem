# VivaMem 2.0 — Runbook

Data lives in `~/.vivamem/` (SQLite WAL + STATE files). The repo
(`~/vivamem`) is stateless code: reinstallable any time with install.sh.

## Backup

```bash
sqlite3 ~/.vivamem/memory.db "PRAGMA wal_checkpoint(TRUNCATE);"
cp ~/.vivamem/memory.db ~/vivamem/backups/memory.db.$(date +%Y%m%d_%H%M%S)
```

Checkpoint first or the copy misses everything still in the -wal file.
STATE files need no backup: they are regenerated from the DB.

## Restore

```bash
cp ~/vivamem/backups/memory.db.<ts> ~/.vivamem/memory.db
rm -f ~/.vivamem/memory.db-wal ~/.vivamem/memory.db-shm
~/vivamem/.venv/bin/python -c "import sys; sys.path.insert(0,'/Users/<you>/vivamem'); from core import VivaMem; VivaMem().consolidate()"
```

The consolidate() regenerates STATE.md and the per-agent files.

## Health check

```bash
~/vivamem/.venv/bin/python -c "import sys; sys.path.insert(0,'<repo>'); from core import VivaMem; print(VivaMem().stats())"
tail -5 ~/vivamem/consolidate.log      # nightly sleep cycle
tail -5 ~/vivamem/hooks.log            # session hooks
tail -5 ~/.vivamem/router.log          # LLM router telemetry (JSONL)
```

All test suites (throwaway DBs, never touch production):

```bash
cd ~/vivamem && for t in test_vivamem test_compiler test_graph test_state \
  test_sleep test_router test_namespace; do .venv/bin/python $t.py | tail -1; done
```

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| Session starts without STATE | hook failed silently | `tail hooks.log`; run the hook by hand: `VIVAMEM_AGENT=claude-code python3 hooks/session_start.py` |
| `database is locked` | a writer holds BEGIN IMMEDIATE | WAL retries in 5s; persistent = look for a hung process holding the DB, terminate it gracefully (never kill -9) |
| -wal file grows unbounded | no checkpoint running | nightly phase 1 truncates it; manual: `PRAGMA wal_checkpoint(TRUNCATE)` |
| sleep report `skipped_no_runner` | claude/codex CLI missing or logged out | `claude --version`, re-login; batch is cursor-carried, nothing lost |
| sleep report `aborted_malformed_json` | cheap model answered garbage | retries next night automatically with the same batch |
| Stable hash changes every compile | something volatile in stable sections | diff two `compile_context` outputs; check no timestamps entered facts/lessons text |
| Wrong entity merge | fuzzy auto-merge >= 0.92 | `graph.judge_merge` cannot undo; set `merged_into=NULL` on the merged entity, delete the alias row, re-point edges back. Then add an `entity_keys` strong key to prevent recurrence |
| Codex asks to re-approve hooks | hooks.json hash changed | expected after edits, approve once |

## Rollback per component

Code: `git -C ~/vivamem log --oneline` and checkout the commit before the
component. Data: components 1, 3, 4, 5 made no destructive schema changes;
component 2 migrated `facts` into the graph but kept the legacy table
read-only as backup (plus `backups/memory.db.pre-graph.*`). Auto-compact
or hook config rollbacks: see `~/.claude/settings.json` history in
backups/settings.json.*.

## Operational invariants (do not break)

1. Episodes are append-only. No code path deletes or rewrites them.
2. Graph edges close (invalid_at/expired_at), they never get UPDATEd
   values or DELETEd rows.
3. Anything LLM-written carries agent='sleep-cycle' and provenance.
4. No paid APIs: runners are subscription CLIs only.
5. Production DB is never used in tests.
