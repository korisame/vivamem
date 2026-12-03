#!/bin/zsh
# VivaMem - snapshot notturno dell'archivio.
#
# VACUUM INTO e non l'Online Backup API: con piu' agenti che scrivono, l'API
# riparte da capo a ogni scrittura esterna e su un archivio vivo puo' non
# completare mai. VACUUM INTO produce un file coerente in una sola passata e
# lo compatta.
#
# Un backup mai testato in restore non e' un backup: RUNBOOK.md descrive la
# prova di ripristino, da fare una volta e poi a ogni cambio di schema.
#
# Installazione (una volta):
#   crontab -l | { cat; echo "20 3 * * * $HOME/vivamem/backup_cron.sh"; } | crontab -

set -e
export PATH="/opt/homebrew/bin:/usr/local/bin:$PATH"
DB="${VIVAMEM_DB:-$HOME/.vivamem/memory.db}"
DEST="$HOME/.vivamem/backups"
KEEP_DAYS=30
LOG="$HOME/.vivamem/backup.log"

mkdir -p "$DEST"
if [ -f "$LOG" ] && [ "$(($(wc -c < "$LOG")))" -gt 1048576 ]; then
  mv -f "$LOG" "$LOG.1"
fi
ts="$(date '+%Y%m%d-%H%M%S')"
out="$DEST/memory-$ts.db"

if sqlite3 "$DB" "VACUUM INTO '$out'" 2>>"$LOG"; then
  # Verifica immediata: un file che non supera integrity_check non e' un backup.
  if [ "$(sqlite3 "$out" 'PRAGMA integrity_check;')" = "ok" ]; then
    if command -v zstd >/dev/null 2>&1; then
      if zstd -3 -T0 -q --rm "$out" 2>>"$LOG"; then
        out="$out.zst"
      else
        echo "[$ts] ERRORE: compressione zstd fallita su $out" >> "$LOG"
        exit 1
      fi
    fi
    size=$(du -h "$out" | cut -f1)
    echo "[$ts] OK $out ($size)" >> "$LOG"
  else
    echo "[$ts] ERRORE: integrity_check fallito su $out" >> "$LOG"
    exit 1
  fi
else
  echo "[$ts] ERRORE: VACUUM INTO fallito" >> "$LOG"
  exit 1
fi

# Retention delle COPIE DI BACKUP del database: si tengono gli ultimi
# KEEP_DAYS giorni, ma MAI gli snapshot pre-migrazione, che sono l'unico modo
# di tornare indietro da uno schema sbagliato. Questa retention riguarda solo
# le copie: il database vivo non viene toccato.
find "$DEST" \( -name 'memory-2*.db' -o -name 'memory-2*.db.zst' -o -name 'bulk_archive-2*.db' -o -name 'bulk_archive-2*.db.zst' \) \
     -type f -mtime +$KEEP_DAYS ! -name '*pre-migration*' ! -name '*pre-v3*' ! -name '*pre-arch*' -delete 2>/dev/null || true

BULK_DB="${VIVAMEM_BULK_DB:-$(dirname "$DB")/bulk_archive.db}"
if [ -f "$BULK_DB" ]; then
  bout="$DEST/bulk_archive-$ts.db"
  if sqlite3 "$BULK_DB" "VACUUM INTO '$bout'" 2>>"$LOG"; then
    if [ "$(sqlite3 "$bout" 'PRAGMA integrity_check;')" = "ok" ]; then
      if command -v zstd >/dev/null 2>&1; then
        zstd -3 -T0 -q --rm "$bout" 2>>"$LOG" && bout="$bout.zst"
      fi
      bsize=$(du -h "$bout" | cut -f1)
      echo "[$ts] OK $bout ($bsize)" >> "$LOG"
    else
      echo "[$ts] ERRORE: integrity_check fallito su $bout" >> "$LOG"
      exit 1
    fi
  else
    echo "[$ts] ERRORE: VACUUM INTO fallito su $BULK_DB" >> "$LOG"
    exit 1
  fi
fi

# Archivio ORIGINALE delle trascrizioni (~/.vivamem/transcripts/*.log):
# retention INDEFINITA, nessuna cancellazione automatica (audit 2026-09-06,
# RAW-11 corretta dal parent). E' la copia integrale e non redatta da cui
# derivano i chunk ricercabili nel DB; cancellarla renderebbe falso il
# termine "lossless". Fino alla v3.1 questo script eliminava i file piu'
# vecchi di 90 giorni: quella riga e' stata rimossa di proposito. Se lo
# spazio diventa un problema, la decisione e' manuale e va registrata come
# episodio kind=decision prima di spostare o archiviare i file altrove.
