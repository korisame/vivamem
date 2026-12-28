# VivaMem 3 - runbook operativo

I dati stanno in `~/.vivamem/` (SQLite WAL + file STATE + trascrizioni).
Il repo `~/vivamem` e' codice senza stato: reinstallabile in qualunque momento.

## Comandi che servono davvero

```bash
cd ~/vivamem

.venv/bin/python migrations.py --status      # a che schema sta l'archivio (target 7)
.venv/bin/python migrations.py --migrate     # applica le migrazioni mancanti (snapshot prima)
.venv/bin/python eval/run.py                 # golden set PRIVATO (exit 4 se assente)
.venv/bin/python embed.py --status           # ramo semantico: stato, cache, copertura (mai il modello)
.venv/bin/python embed.py --readiness        # prontezza del ramo semantico, exit 0/1 (mai il modello)
.venv/bin/python embed.py --index            # indicizza: QUESTO processo carica il modello (~1 GiB), poi muore
.venv/bin/python sleep.py --phase1           # consolidamento deterministico
.venv/bin/python sleep.py --dry-run          # cosa proporrebbe la fase 2, senza applicare
.venv/bin/python sleep.py --requeue-legacy   # riaccoda gli episodi 'legacy_unknown' (vedi sotto)
.venv/bin/python sleep.py --requeue-before N # idem, solo id <= N
.venv/bin/python runner.py                   # configurazione effettiva dei runner (describe, mai un crash)
.venv/bin/python hooks/session_dump.py --verify           # archivi raw contro il registro (.log/.zst/solid, sha256)
.venv/bin/python hooks/session_dump.py --repair <archivio> # rigenera un archivio mancante/troncato dal transcript
.venv/bin/python hooks/session_dump.py --compress-cold    # compressione lossless a 3 fasce (.log / .log.zst / .tar.zst)
.venv/bin/python scripts/migrate_bulk_blobs.py --dry-run  # anteprima migrazione dedup bulk_archive.db
./backup_cron.sh                                          # snapshot delta FTS5-free + verifica settimanale
./restore_backup.sh --type memory --dest /tmp/m.db        # restore verificato con rebuild FTS5
```

Igiene dell'archivio in una riga:

```bash
.venv/bin/python -c "import sys;sys.path.insert(0,'.');from core import VivaMem;import json;print(json.dumps(VivaMem().health(),indent=1,ensure_ascii=False))"
```

Tutte le suite di test (DB usa e getta, mai la produzione):

```bash
./run_tests.sh      # test_v3 test_v4 test_vivamem test_compiler test_graph test_state test_sleep
                    # test_namespace test_audit_20260906 test_runner_contract test_skills_contract
                    # test_adversarial_review_20260906 test_hardening_20261228
```

Misura di contratto sul corpus sintetico (non e' qualita' del retrieval reale):

```bash
.venv/bin/python eval/synthetic_corpus.py --db /tmp/syn.db
.venv/bin/python eval/run.py --golden eval/golden_synthetic.jsonl --db /tmp/syn.db --save /tmp/syn.json
.venv/bin/python eval/run.py --golden eval/golden_synthetic.jsonl --db /tmp/syn.db --compare /tmp/syn.json
# exit: 0 ok | 2 regressione | 3 sotto --fail-under CAT=RATE | 4 golden assente | 5 filtri violati
```

## Regole non negoziabili

1. **Il database non sta mai su iCloud, Dropbox o filesystem di rete.** Il WAL
   non funziona su NFS e i sincronizzatori corrompono i file di coordinamento
   (`.shm`, `.wal`). Solo disco locale.
2. **Prima di ogni migrazione, snapshot.** `migrations.py` lo fa da solo.
3. **Un backup mai testato in restore non e' un backup.** Vedi sotto.
4. **Gli episodi non si cancellano.** Da v3 lo impedisce il database, non la
   buona volonta'. Per rimuovere dati di test si sblocca e si richiude subito:
   ```sql
   INSERT OR REPLACE INTO meta VALUES('unlock_delete','1');
   DELETE FROM episodes WHERE id IN (...);
   INSERT OR REPLACE INTO meta VALUES('unlock_delete','0');
   ```
5. **Ogni consumatore MCP deve dichiarare chi e'** (`VIVAMEM_NAMESPACE`).
   Senza, la scrittura viene rifiutata: in un archivio condiviso da cinque
   agenti una scrittura non attribuita non e' recuperabile.

## Backup e prova di ripristino

`backup_cron.sh` esegue `VACUUM INTO` su staging, rimuove le tabelle FTS5 solo
sullo staging salvando il DDL esatto in `.meta.json`, crea baseline e delta
`zstd --patch-from --long=29` per `memory.db` e `bulk_archive.db`, applica
retention `KEEP_DAYS=30`, ruota `manifest.jsonl` e i log LaunchAgent, lancia
`session_dump.py --compress-cold` (fail-noisy su errore) ed esegue una verifica
restore settimanale automatica (`weekly_verify` con stamp
`.restore-verify-stamp`).

```bash
./backup_cron.sh
./restore_backup.sh --type memory --dest /tmp/restore-memory.db --rebuild-fts
./restore_backup.sh --type bulk --dest /tmp/restore-bulk.db --rebuild-fts
sqlite3 /tmp/restore-memory.db "PRAGMA integrity_check; PRAGMA user_version;"
rm -f /tmp/restore-memory.db /tmp/restore-bulk.db
```

Gli snapshot `*pre-migration*`, `*pre-v3*` e `*pre-arch*` non vengono mai
cancellati dalla retention.

## Bulk deduplicato e archivi trascrizione a 3 fasce

- **`bulk_archive.db`**: schema deduplicato globalmente con `bulk_blobs` +
  `bulk_episodes_raw` + `VIEW bulk_episodes` (retrocompatibile con tabelle
  legacy). `_bulk_con()` controlla l'inode e ricarica automaticamente la
  connessione dopo un `os.replace()`. Per migrare un archivio legacy:
  `scripts/migrate_bulk_blobs.py` verifica assenza di handle aperti via `lsof`
  (exit 2 se occupato), controlla parita' SHA-256, usa rollback automatico su
  errore e ripristina `journal_mode=wal`.
- **Trascrizioni a 3 fasce**: `.log` attivo, `.log.zst` warm (7-30g, con
  `decompressed_size` nell'header), `archive-YYYY-MM.tar.zst` mensile oltre 30g
  (`zstd -19 --long=29` + `archive-YYYY-MM.manifest.json`). `verify_archives()`
  e `memory_search_transcripts()` risolvono le tre fasce in trasparenza.
- **Segnali `health()`**: `fts_parity` (allarme su drift > 0), `storage`
  (`bulk_layout`, `freelist_count`, `transcripts_storage`) e `backup` (allarme
  oltre 48h o su errori recenti in `backup.log`).

## Cosa guardare quando qualcosa sembra sbagliato

| Sintomo | Dove guardare |
|---|---|
| l'agente non trova una cosa che c'e' | `eval/run.py`; poi `memory_recall` e leggi `coverage` per risultato e `branches` (quale ramo l'ha trovato); `recall_log.branches` ha anche i conteggi prima e dopo i filtri (`filtered_total`) |
| l'agente afferma cose mai dette | la risposta di recall porta `confidence`; con `bassa` c'e' anche un warning esplicito. E' copertura lessicale, non una probabilita' |
| STATE mostra roba vecchia | `memory_health()` -> `state.dirty` (il file su disco e' indietro rispetto al DB) e `facts_expired_active` (TTL da chiudere; gia' nascosti in lettura), poi `sleep.py --phase1` |
| due fatti in contraddizione | `memory_health()` -> `contradictions`; si chiude con `memory_retract_fact` |
| un fatto non supera mai il precedente | non ha slot: `memory_health()` -> `top_unmapped_relations` |
| due entita' diverse fuse insieme | `memory_revoke_alias`, poi `graph.unmerge(id)`: da v3 la fusione e' reversibile perche' non riscrive piu' gli edge |
| il ciclo notturno non avanza | `memory_health()` -> `consolidation_lag` (episodi `pending`), `consolidation_quarantined`, `last_sleep_job`, `runner.last_error`; `runner.py` stampa la configurazione effettiva |
| episodi "legacy_unknown" in health | sono gli episodi sotto il vecchio cursore v5: esito sconosciuto, MAI riprocessati da soli. Decidi tu: `sleep.py --requeue-legacy` (o `--requeue-before N`) li rimette in coda per la prossima notte |
| proposte dell'LLM in coda | `memory_health()` -> `proposals`: la fase 2 non sovrascrive un fatto asserito da una persona; si decide con `memory_resolve_proposal(proposal_id, decision)` |
| un fatto cita una fonte poi corretta | `memory_health()` -> `facts_needing_review`: riasserire o ritrattare |
| un fatto da fonte esterna serve davvero | `memory_verify_episode(episode_id, note)`, poi riasserire: entra a trust 1 |
| l'hook non ha catturato la sessione | `memory_health()` -> `hooks.last_error` e `transcripts`; `tail hooks.log`; `raw_sources` in DB ha offset, sha e byte per (sessione, file) |
| `transcripts.archives` in health ha `missing`/`truncated` > 0 (alert "archivi di trascrizione divergono") | un archivio raw e' piu' corto del registro o non c'e' piu': l'hook NON avanza per quella sessione (il transcript resta intatto, niente si perde) e segna `archive_state`. `hooks/session_dump.py --verify` per il dettaglio (anche `corrupt`: sha256 del prefisso diverso), poi `--repair <archivio>`: rigenera dal transcript byte per byte solo se ogni segmento registrato torna con lo stesso sha256; se rifiuta, e' una decisione tua (il file non viene mai sovrascritto o cancellato dal codice) |
| `transcripts.archives.uncommitted_tail` > 0 | un hook e' morto dopo l'append e prima del commit: al prossimo hook la coda viene adottata (stessi byte, nessun duplicato); se era un append a meta', finisce in `<archivio>.partial-*.raw` e resta li' |
| health: "runner.toml non valido, valori a default" | un valore di tipo o intervallo sbagliato (`timeout_s = "5m"`, `-1`, `true`, `[300]`): il campo va a default e il ciclo continua. `python runner.py` stampa `config_errors` con campo, valore, ragione e fallback |
| un fatto e' stato rifiutato con `source_kind_unrecognized` | l'etichetta non e' nel vocabolario (`chat|user|file|command|repo|web|email|dm|pdf|transcript`, spazi e maiuscole ignorati): vale `unknown` = trust 2. Correggi l'etichetta, non e' un bug |
| ricerca lenta | `recall_log`: una riga per chiamata con latenza, id serviti e dimensione di ogni ramo |
| una relazione nuova non prende lo slot giusto | i server MCP gia' in esecuzione tengono in memoria il vocabolario vecchio: dopo un cambio a `SLOT_TOKENS` vanno riavviati. Gli edge scritti nel frattempo si ricalcolano con `UPDATE edges SET slot=?, aspect=?` via `graph.resolve_slot` |
| due entita' diverse fuse per sbaglio | `graph.unmerge(id)`: da v3 la fusione e' un puntatore, non una riscrittura degli edge, quindi si annulla |
| sessione senza STATE | `tail hooks.log`; a mano: `VIVAMEM_AGENT=claude-code python3 hooks/session_start.py` |
| `database is locked` | il lock applicativo serializza le scritture e riprova con backoff; se persiste, cerca un processo appeso sul DB e terminalo con grazia (mai kill -9) |

## Ciclo notturno

`launchd` alle 03:30 (`com.vivamem.consolidate`, esecuzione locale senza
blocco di rete e con lock directory anti-overlap in
`~/.vivamem/state/consolidate.lock`), backup alle 03:20 da crontab.

**Fase 1** (sempre, deterministica, nessun LLM, nessuna rete): ricalcola
`state_rank`, il pin derivato e le citazioni, chiude i fatti con TTL scaduto,
indicizza i nuovi episodi per il ramo semantico (solo se il processo ha
`VIVAMEM_EMBED_ENCODE=1` o `--index-semantic`: vedi "Ramo semantico"),
rigenera gli STATE, `ANALYZE` e `PRAGMA optimize`.

**Fase 2** (LLM su CLI ad abbonamento, opzionale): estrae fatti e lezioni dai
soli episodi curati di tipo `decision`, `result`, `error`, `note` con stato
`pending`. Il lotto viene reclamato in una transazione (chiave
sha256(prompt_version | id)), il runner gira fuori da ogni transazione, e
applicazione + stato `done` + contatori del job + cursore (low-water mark)
vengono pubblicati in una sola transazione. Se nessuna CLI risponde esce con
`skipped_no_runner`; se il runner fallisce o il JSON e' malformato gli
episodi tornano `pending` con `attempts+1`, e al terzo fallimento finiscono
in `quarantined` (visibili in `memory_health()`). Le proposte che
contraddicono un fatto asserito da una persona vanno in `fact_proposals`,
le lezioni estratte nascono candidate: nessuna scrittura dell'LLM sovrascrive
una scrittura umana senza una decisione registrata.

I modelli dei runner si configurano in `~/.vivamem/runner.toml`
(`VIVAMEM_RUNNER_CONFIG`); i default nel codice sono marcati UNVERIFIED e
`runner.py` (describe) mostra da dove viene ogni valore. Ogni probe e ogni
chiamata finiscono in `runner_log`. `timeout_s` e `probe_timeout_s` sono
interi in secondi (1..86400) SENZA virgolette; un valore di tipo o
intervallo sbagliato non ferma niente: va a default, compare in
`config_errors` di `runner.py` e come alert in `memory_health()`.

Dopo la migrazione a v6 gli episodi eleggibili sotto il vecchio cursore sono
`legacy_unknown`: il cursore scalare non provava che fossero stati processati.
Non vengono riaccodati da soli; `sleep.py --requeue-legacy` e' la scelta
esplicita dell'operatore e fa passare quel corpus per il modello.

*Clausola di spegnimento*: se dopo un mese il golden set non mostra guadagno
attribuibile alla fase 2, si cancella. La fase 1 non dipende da lei.

## Fusione delle entita'

La coda (`memory_health` -> `pending_merges`) raccoglie le coppie che si
somigliano ma che il sistema NON fonde da solo. Si giudicano con
`memory_resolve_merge(queue_id, decision)`:

- `accept` le fonde e chiude subito i doppioni che la fusione crea (due entita'
  separate potevano avere ognuna il proprio stato corrente senza essere in
  conflitto; una volta fuse lo diventano);
- `reject` la lascia in sospeso per un'altra volta;
- `distinct` chiude il caso per sempre: sono cose diverse e non vanno
  riproposte.

Sopravvive l'entita' piu' ricca (chiavi forti, poi numero di fatti); a parita',
il nome piu' corto, che di solito e' quello canonico. Il nome scartato resta
come alias, quindi si continua a trovare l'entita' cercandola in entrambi i
modi. La fusione e' annullabile con `graph.unmerge(id)`.

Regola pratica per giudicare: un duplicato si vede e si corregge, una fusione
sbagliata mente per sempre. Nel dubbio, `distinct`.

## Ramo semantico

Acceso solo se `sqlite-vec` e `model2vec` sono installati, il modello e' in
cache E l'indice e' popolato. La misura storica (golden set privato del
2026-07-31: 0,833 senza, 0,875 con, astensione da 0,60 a 0,80) non e'
riproducibile qui e non e' stata rifatta nella riparazione del 2026-09-06.

Modello `potion-multilingual-128M`, statico, 256 dimensioni dopo troncamento
Matryoshka, caricato in modalita' offline (`HF_HUB_OFFLINE=1`) dalla cache
huggingface: un recall non dipende mai dalla rete e VivaMem non scarica mai
il modello da solo. Dalla v6 l'indice e' a CHUNK (fino a 10 pezzi da 2000
caratteri per episodio, con l'header contestuale).

**Stato in produzione (2026-09-06)**: le dipendenze sono nella venv, ma la
cache di default (`~/.cache/huggingface`) NON contiene il modello. Le prove
della riparazione hanno usato una cache isolata via `HF_HOME` e non
dimostrano che il ramo sia acceso in produzione. `memory_health().semantic`
lo dice con `model_cached` e `ready`.

### Costo di memoria per processo (limite reale, non teorico)

Il modello e' statico ma non e' piccolo. Misura del parent, 2026-09-06, su
questo Mac da 16 GiB, UN processo che carica `potion-multilingual-128M`:

| Misura | Valore |
|---|---|
| RSS stabile dopo GC | ~943 MiB |
| RSS di picco durante il caricamento/encode | 1447-1671 MiB |
| Processo senza opt-in (health, readiness, recall) | ~110 MiB (misurato nel test S15) |

Sono baseline di runtime su quella macchina, non garanzie: nel test S15
il picco dell'encode e' arrivato a ~2 GiB. Con 13 worker MCP vivi, se
ognuno caricasse il modello per un recall si supererebbe la RAM fisica.
Percio':

- **il default e' spento in OGNI processo.** `memory_health()`,
  `embed.py --status`, `embed.py --readiness` e un `memory_recall`
  normale NON caricano il modello, non importano `model2vec`/`numpy` e non
  toccano la rete. Il ramo si salta e il `recall_log` lo dichiara
  (`branches.semantic_off` con il motivo).
- **l'opt-in e' per processo**: `VIVAMEM_EMBED_ENCODE=1` nell'ambiente di
  QUEL processo, oppure una CLI esplicita (`embed.py --index`,
  `embed.py --reindex`, `sleep.py --index-semantic`), che attiva solo se
  stessa e muore a fine comando. Nessun processo attiva gli altri; nessuna
  cache globale viene pre-popolata.
- **al massimo un processo attivo alla volta** su questa macchina (il
  cron notturno, oppure un solo server MCP scelto). Mai negli hook, mai in
  tutti i worker insieme. `memory_consolidate()` da un server senza opt-in
  riporta `embeddings.status = "disabled"`, non carica niente.

`memory_health().semantic` ed `embed.py --readiness` distinguono:
`installed` (dipendenze), `model_cached` (snapshot sul disco),
`enabled`/`encode_enabled` (opt-in di questo processo), `indexed` e `fresh`
(indice a chunk popolato e senza arretrati oltre 2 giorni), `model_loaded`
(il modello e' davvero residente), `ready` (potrebbe servire, se attivato),
`active` (lo serve davvero in questo processo), `safe_activation` (politica
e baseline di memoria).

### Procedura sicura

Una volta, online, fuori dai processi VivaMem; nessun passo qui viene
eseguito dalla riparazione:

```bash
# 1. dipendenze (idempotente)
.venv/bin/pip install "sqlite-vec==0.1.9" model2vec numpy
# 2. prontezza PRIMA: installed true, model_cached false, enabled false
.venv/bin/python embed.py --readiness
# 3. scarica il modello nella cache di default (unico passo online).
#    Verificare licenza e provenienza del modello prima di eseguirlo.
HF_HUB_OFFLINE=0 .venv/bin/python -c "from model2vec import StaticModel; StaticModel.from_pretrained('minishlab/potion-multilingual-128M')"
# 4. prontezza DOPO: model_cached true, indexed false, next_step = indicizzare
.venv/bin/python embed.py --readiness
# 5. indicizza da UN processo esplicito (carica il modello: ~1 GiB, 1,5-2 GiB di picco,
#    per lotti, ripetibile, muore alla fine). Controllare la memoria libera prima.
.venv/bin/python embed.py --index
.venv/bin/python embed.py --status         # coverage_pct, pending_episodes, indexed, fresh
# 6. (opzionale) far indicizzare il ciclo notturno: aggiungere
#    VIVAMEM_EMBED_ENCODE=1 all'ambiente del plist com.vivamem.consolidate,
#    oppure usare `sleep.py --nightly --index-semantic`. Un solo processo.
# 7. (opzionale, dopo aver verificato indexed=true) servire il ramo in UN server MCP:
#    VIVAMEM_EMBED_ENCODE=1 nella `env` di QUELLA sola registrazione (INTEGRATION.md).
#    Non nei worker degli altri host, non negli hook.
```

Se `HF_HOME` e' impostato nell'ambiente del server MCP e del cron, deve
puntare alla stessa cache. `embed.py --reindex` ricalcola tutto (necessario
dopo un cambio di modello o di dimensione, mai fatto in automatico).

### Tabelle: additive, i client v3 vivi non si toccano

Il codice v3 ancora in esecuzione nei server MCP avviati prima
dell'upgrade usa `episode_vec` (vec0, un vettore per episodio) ed
`episode_vec_meta`. L'indice a chunk vive in DUE TABELLE NUOVE,
`episode_chunk_vec` ed `episode_chunk_meta`, create con `IF NOT EXISTS` alla
prima `enable()`. Nessuna migrazione le nomina, niente viene eliminato,
alterato, svuotato o compattato: `SELECT episode_id FROM episode_vec` resta
valido con le righe originali, i client vecchi continuano a leggere e
scrivere il loro indice fino al riavvio, e `--reindex` svuota solo le
tabelle nuove. `memory_health().semantic.legacy_schema` dice se la coppia
vecchia c'e' ancora e quante righe ha; con l'indice nuovo popolato compare
un allarme informativo. Rimuoverla e' un passo manuale, SOLO quando
l'ultimo client v3 e' stato riavviato:

```bash
# solo dopo il riavvio di tutti i client v3, e con un backup verificato
.venv/bin/python -c "import sys;sys.path.insert(0,'.');from core import VivaMem;m=VivaMem();m.con.execute('DROP TABLE IF EXISTS episode_vec');m.con.execute('DROP TABLE IF EXISTS episode_vec_meta');m.con.commit()"
```

Per spegnere il ramo in un processo: togliere `VIVAMEM_EMBED_ENCODE` dal
suo ambiente e riavviarlo. Per spegnerlo ovunque: `DELETE FROM
episode_chunk_meta`, oppure disinstallare le dipendenze;
`memory_health().semantic.reason` ed `encode_policy` diranno perche'.

## Invarianti (non si rompono)

1. Gli episodi sono append-only. Ora e' un trigger, non una convenzione.
2. Gli edge si chiudono (`invalid_at`/`expired_at`), non si riscrivono e non si
   cancellano.
3. Tutto cio' che scrive un LLM porta `agent='sleep-cycle'`,
   `provenance_kind='extracted'`, confidence capped a 0,6 e un
   `source_episode_id` del lotto (anche le lezioni). Non chiude mai un fatto
   asserito da una persona senza una decisione registrata
   (`memory_resolve_proposal`).
4. Nessuna API a pagamento: solo CLI ad abbonamento.
5. Il DB di produzione non si usa mai nei test.
6. Il contenuto proveniente dall'esterno (`trust=2`, anche se ereditato
   dall'episodio citato) non puo' generare fatti ne' lezioni finche' qualcuno
   non lo verifica con `memory_verify_episode`; dopo, entra a trust 1.
7. L'archivio originale delle trascrizioni (`~/.vivamem/transcripts/`) e'
   completo, non redatto, a permessi 0600 e non viene mai cancellato da un
   job. I derivati ricercabili (chunk nel DB) sono redatti best effort.
   Ogni delta e' un segmento incorniciato, appeso e sincronizzato (fsync)
   PRIMA della transazione DB che lo registra: un crash in qualunque punto
   si ripara da solo al prossimo hook (adozione della coda o messa da
   parte in `.partial-*.raw`), mai con duplicati ne' buchi. Il prefisso
   registrato non viene mai troncato, riscritto o cancellato dal codice.
   Limiti: fsync vale quanto lo onora il disco; SQLite e' in WAL
   `synchronous=NORMAL` (una perdita di corrente puo' perdere l'ultima
   transazione DB, che il file conserva e il prossimo hook adotta); il lock
   `flock` vale su filesystem locale.
8. Un fatto con TTL scaduto non si legge piu', da nessun percorso, anche
   prima che il ciclo notturno lo chiuda.

## Numeri di riferimento (2026-07-31, dopo il redesign)

- 3.876 episodi: 1.491 curati (1,5 MB indicizzati) + 2.385 dump (25,9 MB, indice separato)
- 446 fatti attivi, 80 pinnati (erano 265 su 446: il pin non discriminava piu')
- golden set 0,875 su 30 domande; latenza p50 31 ms, p95 90 ms
- STATE globale 11,4 KB, 40 fatti per rilevanza con quota di 2 per entita'
- consolidamento deterministico 0,0 s (era 18,8 s)
