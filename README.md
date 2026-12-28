# VivaMem 3 - memoria condivisa per agenti

Shared, self-improving memory for AI agents (Claude Code, Codex CLI,
Claude Desktop/Cowork, OpenClaw, n8n) on a single SQLite file. Replaces
context-window compaction with an append-only archive plus a deterministic,
token-budgeted context compiler.

**Core principle: context is a COMPILED ARTIFACT, not preserved history.**
Every model call receives a deterministically built context under a fixed
token budget measured on the rendered text. Raw history lives on disk and is
never summarized destructively.

## Riparazione dell'audit (2026-09-06, schema v6)

Una revisione di sicurezza e contratti di retrieval ha trovato quattro difetti
riprodotti e una serie di promesse non mantenute dal codice. Cosa cambia per chi
usa VivaMem:

- **Fase 2 del sonno**: stato per episodio (`pending|claimed|done|failed|
  quarantined|legacy_unknown`) al posto del cursore scalare che saltava
  episodi; lotto reclamato con chiave idempotente, runner fuori transazione,
  pubblicazione atomica, quarantena dopo tre fallimenti. Gli episodi sotto il
  vecchio cursore restano `legacy_unknown` finche' l'operatore non lancia
  `sleep.py --requeue-legacy`: nessun replay automatico.
- **Recall**: i filtri (`agent`, `kind`, `since_days`, `session_id`, `tier`)
  valgono su ogni ramo e su ogni riga restituita, vicini di contesto
  compresi (`context_any_kind=true` e' l'unico opt-in). Nuovi parametri
  `order='recent'`, `mode='index'`; nuovi campi `est_tokens`, `session_id`,
  `source_kind`, `trust`.
- **Fiducia**: un fatto o una lezione eredita la fiducia dell'episodio
  citato; le fonti esterne generano fatti solo dopo
  `memory_verify_episode`. Le proposte del ciclo notturno che contraddicono
  un fatto asserito finiscono in `fact_proposals` (`memory_resolve_proposal`),
  le lezioni estratte nascono candidate (`memory_promote_lesson`).
- **Archivio raw**: `memory_remember` oltre 20.000 caratteri divide il testo
  in episodi collegati (default `split`; `truncate` solo esplicito). Le
  trascrizioni catturate dagli hook vanno in un archivio originale completo e
  non redatto a permessi 0600 (retention indefinita) piu' chunk redatti e
  ricercabili nel DB (`memory_search_transcripts(query, session_id)`). La
  redazione regex e' best effort, non una garanzia.
- **Tempo**: i fatti con TTL scaduto spariscono subito da ogni lettura;
  `graph_query(as_of_known=...)` interroga cosa credevamo a una data.
- **Compiler**: budget misurato sul testo reso con il contatore dichiarato
  (`token_counter`: tiktoken oppure byte UTF-8, mai chars/4); sezione
  `s4b task facts`; `sources` e `omitted`; rifiuto esplicito di un budget
  che non basta.
- **Task**: `memory_task_checkpoint` (task aperto, con `reason`) e
  `memory_task_complete` (chiusura atomica delle sole chiavi del task).
- **Nuovi tool**: `memory_verify_episode`, `memory_resolve_proposal`,
  `memory_promote_lesson`, `memory_task_checkpoint`, `memory_task_complete`,
  `memory_episode_timeline`, `memory_get_episodes`.
- **Osservabilita'**: `memory_health()` espone quarantena, legacy sconosciuti,
  proposte, fatti da rivedere, trascrizioni, errori degli hook, telemetria dei
  runner, prontezza del ramo semantico, freschezza dello STATE, parita' FTS5
  (`fts_parity`), layout e freelist dello storage (`storage`) e stato/eta'
  dell'ultimo backup (`backup`, con allarme oltre 48 ore).
- **Hardening 2026-12-28**: `bulk_archive.db` deduplica globalmente i contenuti
  uguali tramite `bulk_blobs` + `bulk_episodes_raw` + `VIEW bulk_episodes`
  (retrocompatibile con tabelle legacy), con ricaricamento automatico di
  `_bulk_con()` su cambio inode dopo `os.replace()`. `memory_search_transcripts`
  riporta `storage_kind`, `resolved_path` e `tar_member` per archivi `.log`,
  `.log.zst` e `archive-YYYY-MM.tar.zst`. `com.vivamem.consolidate` gira in
  locale senza blocco rete e con lock anti-overlap.

## Novita' della v3 (2026-07-31)

Il redesign non ha toccato lo storage, che era sano: ha sostituito i segnali
che decidono cosa arriva al modello.

| Componente | Cosa fa |
|---|---|
| `migrations.py` + `migrations/` | versioning dello schema con `user_version`, snapshot obbligatorio, migrazioni transazionali. Il server si rifiuta di partire su un DB piu' nuovo del codice |
| `rank.py` | un solo ranker per tutto il sistema: RRF pesata, stem italiano per le ricerche a prefisso, pesi adattivi sull'IDF della query |
| `embed.py` | quarto ramo semantico opzionale su sqlite-vec + embedding statici locali, a chunk in tabelle additive (`episode_chunk_*`, la coppia v3 dei client vivi non si tocca). Spento per default in ogni processo: il modello (~1 GiB per processo) si carica solo con `VIVAMEM_EMBED_ENCODE=1` o `embed.py --index`; health e readiness non lo caricano mai |
| `eval/` | harness di regressione per categoria con codici di uscita; corpus sintetico in-repo per la misura di contratto. Il golden set privato non e' nel repo |
| `backup_cron.sh` | snapshot notturno FTS5-free con `VACUUM INTO`, delta `zstd --patch-from --long=29`, retention `KEEP_DAYS=30`, verifica settimanale automatica e rotazione `manifest.jsonl`/log LaunchAgent |
| `restore_backup.sh` | ripristino verificato `--type memory|bulk --dest ...` con ricostruzione indici e trigger FTS5 (`--rebuild-fts`) |
| `scripts/migrate_bulk_blobs.py` | migrazione one-shot di `bulk_archive.db` allo schema deduplicato (`bulk_blobs` + `VIEW bulk_episodes`), pre-check `lsof`, parita' SHA-256, rollback automatico e WAL |

Cambiamenti di contratto rispetto alla 2.0:

- gli episodi sono append-only per **trigger**, non per convenzione;
- i dump di sessione hanno un indice FTS separato (`tier='bulk'`);
- `memory_recall` restituisce `coverage` per risultato e `confidence` per risposta;
- `memory_assert_fact` rifiuta valori sopra 160 caratteri e fonti esterne non verificate;
- ogni consumatore MCP deve dichiarare `VIVAMEM_NAMESPACE`;
- il server HTTP ascolta su `127.0.0.1`, non su `0.0.0.0`.

## Components

| # | Component | What it does |
|---|---|---|
| 1 | Context Compiler (`compiler.py`) | Pure function over the DB: stable block (protocol, lessons, facts, working state; byte-deterministic, prompt-cache friendly, independent of the task) + volatile tail (task, task facts, RRF recall, turns, recitation), hard token budget measured on the rendered text, item-boundary truncation, restorable pointers, `sources`/`omitted` accounting |
| 2 | Temporal Knowledge Graph (`graph.py`) | Typed entities + bi-temporal edges on pure SQLite. Deterministic 5-tier entity resolution, gray-zone merge queue, recursive-CTE neighborhoods, valid-time and known-at queries through one `active_edge_sql` predicate, trust inherited from the cited episode, per-source support counts |
| 3 | 4-Type Memory (`core.py`) | Episodic (append-only, FTS5, lossless split over 20k chars), semantic (the graph), procedural (lessons, with candidates), working state (per-agent key-value with task ids and expiry) |
| 4 | Sleep Cycle (`sleep.py`) | Nightly two-phase consolidation: deterministic maintenance + cheap-model extraction with a per-episode job state machine, idempotent batch keys, atomic publication, quarantine, proposal queue for conflicts with asserted facts |
| 6 | MCP Server (`server.py`) | One FastMCP server, stdio or streamable HTTP, 29 tools. Per-consumer namespaces via VIVAMEM_NAMESPACE (attribution, not access control) |

Zero external infrastructure: Python 3.11+ (verified on 3.14.7, see
`.python-version`), SQLite WAL, FastMCP, optional tiktoken. No paid APIs
anywhere: LLM-assisted steps run on subscription CLIs and degrade gracefully
when absent.

## Install

```bash
git clone https://github.com/korisame/vivamem.git ~/vivamem && cd ~/vivamem && ./install.sh
```

`install.sh` installs from `requirements.lock` (pip freeze of the verified
venv; `pyproject.toml` declares the minimal constraints and the optional
`semantic` extra). The semantic model is NOT downloaded by the installer: see
RUNBOOK.md, "Ramo semantico", for the cache procedure and the readiness check.

Then register the MCP server in your clients: see INTEGRATION.md
(Claude Code, Codex CLI, Claude Desktop/Cowork, OpenClaw, n8n/HTTP),
including session hooks that inject per-agent state at session start and
capture transcripts before compaction. Operations: RUNBOOK.md.

For a shared, authenticated local Codex HTTP service with a named macOS
process, see [LOCAL_HTTP.md](LOCAL_HTTP.md). It reuses the native MCP app
and independent HTTP sessions instead of starting one stdio backend per chat.

## Capture contract (what "lossless" means here)

- `memory_remember`: never truncates by default. Over 20000 characters the
  text is split into linked episodes; concatenating them reproduces the
  stored text. Stored text is the REDACTED derivative: recognisable secrets
  are removed by regex before writing (best effort).
- Transcripts: on hosts that pass a transcript path (Claude Code), the
  PreCompact/SessionEnd hook appends the full new delta of the JSONL to a
  private archive file (`~/.vivamem/transcripts/`, complete, unredacted,
  permissions 0600, never deleted automatically) and stores redacted
  4000-char chunks as `bulk` episodes with the session id. Each delta is a
  framed segment appended and fsynced before the DB transaction that
  records it; a crash at any point is recovered by the next hook run with
  no duplicate and no hole, and `memory_health().transcripts.archives`
  reports any archive that is missing, truncated or longer than its ledger
  (`hooks/session_dump.py --verify` / `--repair`). Closed transcripts move
  losslessly across three tiers: active `.log`, warm `.log.zst` (header with
  `decompressed_size`), and cold monthly `archive-YYYY-MM.tar.zst` (`--long=29`
  plus `archive-YYYY-MM.manifest.json`); `verify_archives()` and
  `memory_search_transcripts()` resolve all three transparently. Codex and Hermes
  do not pass a transcript path: for them only
  explicit writes are captured.

## Tests

```bash
cd ~/vivamem
./run_tests.sh          # ogni suite, exit code aggregato (VIVAMEM_CI=1 in CI)
```

Suites: `test_v3`, `test_v4`, `test_vivamem`, `test_compiler`, `test_graph`,
`test_state`, `test_sleep`, `test_namespace`, `test_audit_20260906`,
`test_runner_contract`, `test_skills_contract`,
`test_adversarial_review_20260906` (the independent reviewer's suite,
adopted in round 3: every assertion is a hard failure, no expected-fail
path), `test_hardening_20261228` (bulk dedup, inode reload, requeue,
compression tiers, backup/restore delta, health alerts). All suites use
throwaway DBs, mock LLM runners and fake CLIs;
production data is never touched.
`.github/workflows/tests.yml` runs them on ubuntu and macos without the
semantic extras.

## Measurements

The numbers previously listed here (compile latency, recall latency, golden
set hit rate) were taken on 2026-07-31 on a private golden set that is no
longer in the repository. They are historical and not reproducible here; no
retrieval-quality claim is made for the 2026-09-06 repair. The in-repo eval
(`eval/synthetic_corpus.py` + `eval/golden_synthetic.jsonl`) measures the
correctness of contracts (filters, budgets, temporal semantics, TTL,
redaction, transcripts, abstention), not retrieval quality on real data.
