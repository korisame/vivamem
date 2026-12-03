"""
graph.py - VivaMem 2.0 Temporal Knowledge Graph (component 2).

Typed entities + bi-temporal edges on pure SQLite. No Neo4j, no embeddings,
no LLM calls: entity resolution is deterministic (strong keys, learned
aliases, normalized names, difflib fuzzy with a flag-don't-merge gray zone).

Temporal semantics (Zep-style "new info wins"):
  - valid_at / invalid_at : valid time (when true in the world)
  - created_at / expired_at : transaction time (when we learned / retracted)
  - never UPDATE in place, never DELETE: contradictions close the old edge.

Decisions D4/D5/D6 (DESIGN_2.md): old `facts` table migrated into the graph,
fuzzy thresholds 0.92 auto / 0.80..0.92 queued, full bi-temporal.
"""

from __future__ import annotations

import difflib
import json
import re
import sqlite3
import threading
import time
import unicodedata
from contextlib import contextmanager
from typing import Any, Optional

GRAPH_SCHEMA = """
CREATE TABLE IF NOT EXISTS entities (
    id          INTEGER PRIMARY KEY,
    name        TEXT NOT NULL,
    name_norm   TEXT NOT NULL,
    type        TEXT NOT NULL DEFAULT 'other',
    summary     TEXT NOT NULL DEFAULT '',
    attributes  TEXT NOT NULL DEFAULT '{}',
    created_at  REAL NOT NULL,
    source_episode_id INTEGER,
    merged_into INTEGER
);
CREATE INDEX IF NOT EXISTS idx_entities_norm ON entities(name_norm);

CREATE TABLE IF NOT EXISTS entity_keys (
    entity_id  INTEGER NOT NULL,
    key_type   TEXT NOT NULL,
    key_value  TEXT NOT NULL,
    UNIQUE(key_type, key_value)
);

CREATE TABLE IF NOT EXISTS aliases (
    alias_norm TEXT NOT NULL,
    entity_id  INTEGER NOT NULL,
    source_episode_id INTEGER,
    UNIQUE(alias_norm, entity_id)
);

CREATE TABLE IF NOT EXISTS edges (
    id          INTEGER PRIMARY KEY,
    source_id   INTEGER NOT NULL,
    relation    TEXT NOT NULL,
    target_id   INTEGER,
    value       TEXT,
    fact        TEXT NOT NULL,
    confidence  REAL NOT NULL DEFAULT 0.8,
    valid_at    REAL,
    invalid_at  REAL,
    created_at  REAL NOT NULL,
    expired_at  REAL,
    agent       TEXT NOT NULL DEFAULT 'unknown',
    source_episode_id INTEGER,
    pinned      INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_edges_source ON edges(source_id, invalid_at);
CREATE INDEX IF NOT EXISTS idx_edges_target ON edges(target_id, invalid_at);
CREATE INDEX IF NOT EXISTS idx_edges_rel    ON edges(relation);

CREATE TABLE IF NOT EXISTS merge_queue (
    id     INTEGER PRIMARY KEY,
    a      INTEGER NOT NULL,
    b      INTEGER NOT NULL,
    score  REAL NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    UNIQUE(a, b)
);
"""

# Soglie di fusione delle entita' (v3).
# Prima: AUTO_MERGE 0.92 con boost containment a 0.95, quindi qualunque nome
# contenuto in un altro veniva fuso automaticamente. Risultato verificato in
# archivio: 'beta goods' fuso dentro 'Acme and Beta Goods' (due brand),
# 'acme east' dentro 'Alex (manager Acme East)' (una sede
# dentro una persona). Un duplicato si vede e si corregge, una fusione
# sbagliata mente per sempre: meglio la coda.
AUTO_MERGE = 0.94   # solo nomi quasi identici si fondono da soli
QUEUE_MIN = 0.82    # allineata a MERGE_SCORE_MIN del ciclo notturno
SUBSET_CAP = 0.87   # containment: sotto AUTO_MERGE, va in coda
NUMERIC_CAP = 0.72  # numeri diversi: sotto QUEUE_MIN, non entra nemmeno in coda
LOOKUP_MIN = 0.80   # soglia per la sola LETTURA: non fonde niente

_TYPE_HINTS = [
    ("client", ("cliente", "client", "customer", "buyer")),
    ("product", ("listing", "prodotto", "product", "anello", "bracciale",
                 "collana", "parure", "iphone", "barca", "sku")),
    ("order", ("ordine", "order", "quote", "quotazione")),
    ("travel", ("volo", "flight", "hotel", "treno", "viaggio", "trip")),
    ("agent", ("agente", "agent", "bot")),
    ("project", ("progetto", "project")),
]


def normalize(name: str) -> str:
    """NFKD, lowercase, strip accents/punctuation/emoji/@, collapse spaces."""
    s = unicodedata.normalize("NFKD", name)
    s = "".join(c for c in s if not unicodedata.combining(c))
    s = s.lower().replace("@", " ")
    s = re.sub(r"[^\w\s]", " ", s)
    return " ".join(s.split())


def infer_type(name: str) -> str:
    low = name.lower()
    for t, words in _TYPE_HINTS:
        if any(w in low for w in words):
            return t
    return "other"


def _key_norm(v: str) -> str:
    """Strong keys compare on alphanumerics only: '+1 555 867' == '15558 67'."""
    return re.sub(r"\W+", "", str(v).lower())


def _bounded_ratio(x: str, y: str, cutoff: float) -> float:
    """Exact SequenceMatcher ratio, returning 0.0 early when proven < cutoff."""
    if cutoff > 0.0:
        lx, ly = len(x), len(y)
        if 2 * (lx if lx < ly else ly) < cutoff * (lx + ly):
            return 0.0
        sm = difflib.SequenceMatcher(None, x, y)
        if sm.quick_ratio() < cutoff:
            return 0.0
        return sm.ratio()
    return difflib.SequenceMatcher(None, x, y).ratio()


def _token_set_ratio(a: str, b: str, min_score: float = 0.0) -> float:
    """Similarity for entity names. Rules on top of difflib:
    - token-subset penalty (v3): 'beta goods' inside 'Acme and Beta Goods'
      used to score 0.95, ABOVE auto-merge, so two distinct brands got fused
      and the mistake was frozen forever as a learned alias. Now containment
      caps at SUBSET_CAP (below auto-merge) and is discounted by how much of
      the bigger name is NOT shared (Jaccard), so 'beta goods' vs 'Acme
      and Beta Goods' lands in the review queue instead of merging silently.
    - numeric guard: differing digit tokens ('AC-1042' vs 'AC-1043') cap the
      score BELOW the queue threshold: numbers are identifiers, and two SKUs
      must never even be proposed for merge."""
    ta, tb = set(a.split()), set(b.split())
    if not ta or not tb:
        return 0.0
    small, big = (ta, tb) if len(ta) <= len(tb) else (tb, ta)
    is_subset = len(small) >= 2 and small <= big
    cutoff = (min_score - 1e-9) if (min_score > 0.0 and not is_subset) else 0.0
    sa, sb = " ".join(sorted(ta)), " ".join(sorted(tb))
    r_ab = _bounded_ratio(a, b, cutoff)
    r_sasb = _bounded_ratio(sa, sb, cutoff)
    score = r_ab if r_ab >= r_sasb else r_sasb
    if cutoff > 0.0 and score == 0.0:
        return 0.0
    if is_subset:
        # Il contenimento va SEMPRE in coda e MAI in fusione automatica: si
        # mappa nella fascia [QUEUE_MIN, SUBSET_CAP], che sta sopra la soglia
        # di coda e sotto quella di auto-merge. Con la formula precedente
        # 'beta goods' dentro 'Acme and Beta Goods' scendeva sotto la
        # soglia di coda e spariva del tutto: peggio ancora, perche' il caso
        # non veniva nemmeno proposto all'utente.
        jaccard = len(ta & tb) / len(ta | tb)
        score = max(score, QUEUE_MIN + (SUBSET_CAP - QUEUE_MIN) * jaccard)
    na = {t for t in ta if any(c.isdigit() for c in t)}
    nb = {t for t in tb if any(c.isdigit() for c in t)}
    if na != nb:
        score = min(score, NUMERIC_CAP)
    return score


# 1-to-1 relations: a new value supersedes the active one (new info wins)
EXCLUSIVE_RELATIONS_DEFAULT = True  # every (source, relation) is 1-to-1 unless...
MULTI_RELATIONS = {"ORDERED", "INTERESTED_IN", "CONTACTED", "RELATED_TO",
                   "VISITED", "MENTIONS"}

# Limite duro sul valore di un edge. Prima: media 124 caratteri, massimo 1053,
# e STATE troncava a 140 tagliando proprio la parte operativa. Il testo lungo
# appartiene all'episodio, che l'edge referenzia gia' con source_episode_id.
VALUE_MAX_CHARS = 160

# Slot che accumulano invece di superarsi (letti da relation_slots a runtime,
# questo e' solo il fallback se la tabella non c'e' ancora).
_MULTI_SLOT_FALLBACK = {"CONTACT", "POLICY", "IDENTIFIER", "URL", "NOTE",
                        "RELATION"}

# Token che da soli identificano uno slot. Il matching per token batte la
# similarita' sull'intera stringa: 'STATO_HOME_ASSISTANT' contiene 'stato',
# 'BATCH_DOWNLOAD_STATUS' contiene 'status'. La difflib su tutta la stringa
# dava 0.3 e mandava entrambe in coda.
SLOT_TOKENS: dict[str, str] = {
    "stato": "STATE", "status": "STATE", "state": "STATE",
    "attivo": "STATE", "attiva": "STATE", "active": "STATE",
    "corrente": "STATE", "current": "STATE", "situazione": "STATE",
    "fase": "STATE", "phase": "STATE", "esito": "STATE",
    "approvato": "STATE", "approvata": "STATE", "approved": "STATE",
    "installazione": "STATE", "deployment": "STATE", "consegna": "STATE",
    "delivery": "STATE", "installed": "STATE", "installata": "STATE",
    "installation": "STATE", "running": "STATE", "esecuzione": "STATE",
    "implementazione": "STATE", "sviluppo": "STATE", "development": "STATE",
    "versione": "VERSION", "version": "VERSION", "release": "VERSION",
    "build": "VERSION", "commit": "VERSION", "revisione": "VERSION",
    "owner": "OWNER", "responsabile": "OWNER", "proprietario": "OWNER",
    "titolare": "OWNER", "gestore": "OWNER",
    "contatto": "CONTACT", "contact": "CONTACT", "telefono": "CONTACT",
    "phone": "CONTACT", "email": "CONTACT", "mail": "CONTACT",
    "whatsapp": "CONTACT", "instagram": "CONTACT", "telegram": "CONTACT",
    "handle": "CONTACT", "account": "CONTACT",
    "prezzo": "PRICE", "price": "PRICE", "costo": "PRICE", "cost": "PRICE",
    "tariffa": "PRICE", "importo": "PRICE", "eur": "PRICE", "fee": "PRICE",
    "markup": "PRICE", "sconto": "PRICE", "discount": "PRICE",
    "luogo": "LOCATION", "location": "LOCATION", "sede": "LOCATION",
    "indirizzo": "LOCATION", "address": "LOCATION", "paese": "LOCATION",
    "country": "LOCATION", "citta": "LOCATION", "stanza": "LOCATION",
    "routing": "ROUTING", "instradamento": "ROUTING", "assegnato": "ROUTING",
    "assigned": "ROUTING", "escalation": "ROUTING", "delega": "ROUTING",
    "policy": "POLICY", "regola": "POLICY", "regole": "POLICY",
    "vincolo": "POLICY", "divieto": "POLICY", "requisito": "POLICY",
    "permission": "POLICY", "permesso": "POLICY", "autorizzazione": "POLICY",
    "scadenza": "DEADLINE", "deadline": "DEADLINE", "entro": "DEADLINE",
    "termine": "DEADLINE", "expiry": "DEADLINE",
    "sku": "IDENTIFIER", "identificativo": "IDENTIFIER", "codice": "IDENTIFIER",
    "id": "IDENTIFIER", "piva": "IDENTIFIER", "iban": "IDENTIFIER",
    "url": "URL", "link": "URL", "dominio": "URL", "domain": "URL",
    "endpoint": "URL", "path": "URL", "repo": "URL", "repository": "URL",
    "ruolo": "ROLE", "role": "ROLE",
    "inventario": "QUANTITY", "quantita": "QUANTITY", "stock": "QUANTITY",
    "peso": "QUANTITY", "weight": "QUANTITY", "conteggio": "QUANTITY",
    "credenziali": "CREDENTIAL_REF", "credential": "CREDENTIAL_REF",
    "token": "CREDENTIAL_REF", "keychain": "CREDENTIAL_REF",
    # --- ampliamento v3.1, ricavato dalle 158 relazioni rimaste senza slot ---
    "configurazione": "STATE", "config": "STATE", "runtime": "STATE",
    "disponibilita": "STATE", "disponibile": "STATE", "available": "STATE",
    "pubblicazione": "STATE", "pubblicato": "STATE", "published": "STATE",
    "completato": "STATE", "completed": "STATE", "completion": "STATE",
    "pending": "STATE", "resolved": "STATE", "risolto": "STATE",
    "fixed": "STATE", "removed": "STATE", "rimosso": "STATE",
    "enabled": "STATE", "disabled": "STATE", "fattibilita": "STATE",
    "venduto": "STATE", "sold": "STATE", "delisting": "STATE",
    "milestone": "STATE", "readiness": "STATE", "provisioning": "STATE",
    "procedura": "POLICY", "protocollo": "POLICY", "protocol": "POLICY",
    "metodo": "POLICY", "method": "POLICY", "workflow": "POLICY",
    "regola": "POLICY", "rule": "POLICY", "linea": "POLICY",
    "preferenza": "POLICY", "preference": "POLICY", "stile": "POLICY",
    "style": "POLICY", "lingua": "POLICY", "language": "POLICY",
    "guidance": "POLICY", "perimetro": "POLICY", "criterio": "POLICY",
    "calcolo": "POLICY", "ordinamento": "POLICY", "struttura": "POLICY",
    "gate": "POLICY", "decision": "POLICY", "decisione": "POLICY",
    "conversion": "POLICY", "trattamento": "POLICY", "default": "POLICY",
    "behavior": "POLICY", "comportamento": "POLICY", "ambito": "POLICY",
    "tema": "IDENTIFIER", "theme": "IDENTIFIER", "variant": "IDENTIFIER",
    "rea": "IDENTIFIER", "pec": "IDENTIFIER", "iva": "IDENTIFIER",
    "misura": "IDENTIFIER", "size": "IDENTIFIER", "taglia": "IDENTIFIER",
    "pid": "IDENTIFIER", "hash": "IDENTIFIER", "checksum": "IDENTIFIER",
    "sito": "URL", "website": "URL", "percorso": "URL", "file": "URL",
    "riferimenti": "URL", "pagina": "URL", "page": "URL",
    "residence": "LOCATION", "residenza": "LOCATION", "geografico": "LOCATION",
    "relazione": "RELATION", "parentela": "RELATION", "works": "RELATION",
    "colleague": "RELATION", "collega": "RELATION",
    "valore": "QUANTITY", "value": "QUANTITY", "count": "QUANTITY",
    "conteggio": "QUANTITY", "coverage": "QUANTITY", "copertura": "QUANTITY",
    "rating": "QUANTITY", "totale": "QUANTITY", "total": "QUANTITY",
    "calo": "QUANTITY", "percentuale": "QUANTITY", "benchmark": "QUANTITY",
    "dispositivi": "QUANTITY", "numero": "QUANTITY",
    "provider": "VERSION", "modello": "VERSION", "model": "VERSION",
    "backend": "VERSION", "runner": "VERSION", "baseline": "VERSION",
    # --- ultimo giro, dalle 55 relazioni rimaste ---
    "sistema": "STATE", "piattaforma": "STATE", "platform": "STATE",
    "architettura": "STATE", "architecture": "STATE", "monitor": "STATE",
    "watchdog": "STATE", "script": "STATE", "template": "STATE",
    "automazione": "STATE", "automation": "STATE", "fabric": "STATE",
    "issue": "STATE", "problema": "STATE", "rischi": "STATE", "risk": "STATE",
    "risultato": "STATE", "result": "STATE", "taratura": "STATE",
    "compiled": "STATE", "restructured": "STATE", "surface": "STATE",
    "nome": "IDENTIFIER", "name": "IDENTIFIER", "candidato": "IDENTIFIER",
    "shortlist": "IDENTIFIER", "brand": "IDENTIFIER", "copia": "IDENTIFIER",
    "namespace": "IDENTIFIER", "materiale": "IDENTIFIER", "material": "IDENTIFIER",
    "area": "URL", "canale": "ROUTING", "canali": "ROUTING",
    "channel": "ROUTING", "scope": "POLICY", "quota": "POLICY",
    "azioni": "POLICY", "actions": "POLICY", "uso": "POLICY", "use": "POLICY",
    "mode": "POLICY", "modalita": "POLICY", "boot": "POLICY",
    "data": "DEADLINE", "date": "DEADLINE",
    "possiede": "RELATION", "owns": "RELATION", "appartiene": "RELATION",
    "diagnosi": "NOTE", "diagnosis": "NOTE", "origine": "NOTE",
    "causa": "NOTE", "cause": "NOTE", "funzione": "NOTE", "risposta": "NOTE",
    "elenco": "NOTE", "lista": "NOTE", "list": "NOTE", "task": "NOTE",
    "means": "NOTE", "visibilita": "NOTE", "direzione": "NOTE",
}

# Parole che NON qualificano un aspetto: sono riempitivo o ripetono lo slot.
# Servono a distinguere "lo stato della cosa" da "lo stato di un pezzo preciso
# della cosa": senza, otto sottosistemi diversi di Home Assistant sembravano
# otto valori in conflitto sullo stesso fatto.
_ASPECT_FILLER = {
    "e", "ed", "di", "del", "della", "dei", "delle", "da", "in", "con", "su",
    "per", "il", "lo", "la", "i", "gli", "le", "un", "una", "al", "alla",
    "and", "of", "the", "to", "for", "on", "at", "a",
    "corrente", "corrente", "attuale", "current", "attivo", "attiva",
    "active", "live", "reale", "real", "verificato", "verificata",
    "verified", "confermato", "confermata", "finale", "final",
}


# Qualificatori equivalenti fra italiano e inglese. Senza, 'PRODUCTION_STATUS'
# e 'STATO_READINESS_PRODUZIONE' risultavano due aspetti diversi e i due stati
# di produzione della stessa app convivevano senza mai superarsi.
_ASPECT_SYNONYMS = {
    "produzion": "prod", "production": "prod", "prod": "prod",
    "produ": "prod", "produzioni": "prod",
    "installazion": "install", "installation": "install",
    "install": "install", "installed": "install", "installata": "install",
    "consegn": "delivery", "delivery": "delivery",
    "provisioning": "provision", "provision": "provision",
    "traduzion": "i18n", "translation": "i18n", "localizzazion": "i18n",
    "localization": "i18n", "locali": "i18n", "locale": "i18n",
    "temi": "theme", "tema": "theme", "theme": "theme", "themes": "theme",
    "band": "band", "bande": "band", "bands": "band",
    "access": "access", "accesso": "access", "accessi": "access",
    "readiness": "prod", "pubblicazion": "publish", "publication": "publish",
    "pubblicat": "publish", "published": "publish",
    "dataset": "dataset", "datasets": "dataset",
    "bridg": "bridge", "bridge": "bridge",
    "stanz": "rooms", "rooms": "rooms", "room": "rooms",
}


def relation_aspect(relation: str, slot: Optional[str]) -> str:
    """Il QUALIFICATORE di una relazione: cosa distingue questo fatto dagli
    altri fatti dello stesso slot sullo stesso soggetto.

    Perche' serve. L'esclusivita' su (soggetto, slot) da sola trattava come
    contraddizioni cose che non lo erano: 'Home Automation Hub' aveva
    otto edge in slot STATE che parlavano di otto sottosistemi diversi
    (bridge Zigbee, bridge Matter, bridge Alexa, dataset Thread, stanze). Chiuderne
    sette avrebbe cancellato informazione vera.

    Aspetto vuoto = la relazione dice solo 'lo stato della cosa', e allora due
    valori diversi SONO in conflitto e il piu' recente vince.
    """
    if not slot:
        return ""
    toks = normalize(relation.replace("_", " ")).split()
    import rank as _r
    out = []
    for t in toks:
        if t in _ASPECT_FILLER or len(t) <= 2:
            continue
        if SLOT_TOKENS.get(t) == slot:
            continue
        st = _r.stem(t)
        if any(_r.stem(k) == st for k, v in SLOT_TOKENS.items() if v == slot):
            continue
        out.append(_ASPECT_SYNONYMS.get(st, st))
    return " ".join(sorted(set(out)))

SLOT_MATCH_MIN = 0.88   # sotto questa soglia l'edge nasce con slot NULL

# Vocabolario chiuso della provenienza di un edge o di una lezione.
PROVENANCE_KINDS = ("asserted", "extracted", "migrated")


def active_edge_sql(now: float | None = None, as_of_valid: float | None = None,
                    as_of_known: float | None = None, alias: str = "e"
                    ) -> tuple[str, list]:
    """L'UNICO predicato di "fatto attivo" (audit 2026-09-06, TMP-01).

    Intervalli semiaperti [a, b), secondi UTC:
      valid time  : valid_at <= T < invalid_at, e valid_until > T (TTL)
      known time  : created_at <= K < expired_at

    as_of_valid=None e as_of_known=None: attivo ADESSO (T = now, e nessuna
    ritrattazione registrata: expired_at IS NULL).
    as_of_valid=T: cosa era vero nel mondo a T secondo cio' che sappiamo ORA,
    TTL compreso. Un edge superato oggi resta visibile a una data in cui era
    valido: la supersessione dice quando ha smesso di valere (invalid_at),
    non che non e' mai valso. Nessun vincolo sul transaction time.
    as_of_known=K: cosa CREDEVAMO a K (created_at <= K < expired_at); se
    as_of_valid manca, T = K (fotografia di quel momento). I due si combinano.

    Prima ogni lettura riscriveva il proprio predicato: get_facts, STATE,
    compiler e health ignoravano valid_until, e un fatto con TTL scaduto
    restava visibile fino al ciclo notturno.
    """
    now = now if now is not None else time.time()
    if as_of_known is not None and as_of_valid is None:
        as_of_valid = as_of_known
    t = as_of_valid if as_of_valid is not None else now
    a = alias
    sql = (f"({a}.valid_at IS NULL OR {a}.valid_at <= ?) "
           f"AND ({a}.invalid_at IS NULL OR {a}.invalid_at > ?) "
           f"AND ({a}.valid_until IS NULL OR {a}.valid_until > ?)")
    params: list = [t, t, t]
    if as_of_known is not None:
        sql += (f" AND ({a}.created_at IS NULL OR {a}.created_at <= ?) "
                f"AND ({a}.expired_at IS NULL OR {a}.expired_at > ?)")
        params += [as_of_known, as_of_known]
    elif as_of_valid is None:
        sql += f" AND {a}.expired_at IS NULL"
    return sql, params


def resolve_slot(relation: str, con=None) -> tuple[Optional[str], float]:
    """Mappa una relation a testo libero su uno slot chiuso.

    Tre livelli, dal piu' certo al piu' incerto:
      1. alias esatto (relation_aliases, imparato o deciso a mano)
      2. token noto dentro la relation (SLOT_TOKENS)
      3. similarita' col nome dello slot, solo sopra SLOT_MATCH_MIN

    Restituisce (slot|None, score). slot=None e' un esito legittimo e
    frequente: l'edge esiste, non partecipa alla supersessione, e la relation
    finisce in relation_queue dove resta visibile e smaltibile.
    """
    norm = normalize(relation.replace("_", " "))
    if not norm:
        return None, 0.0
    if con is not None:
        r = con.execute("SELECT slot FROM relation_aliases WHERE alias_norm=?",
                        (norm,)).fetchone()
        if r:
            return r[0], 1.0
    tokens = norm.split()
    # il token piu' specifico vince: si scorre dal fondo, dove di solito sta
    # il sostantivo che qualifica ('ARCHITETTURA_CORRENTE' -> corrente)
    for t in reversed(tokens):
        if t in SLOT_TOKENS:
            return SLOT_TOKENS[t], 0.95
    # secondo giro sugli stem: 'PRICED_AT' -> 'pric' -> 'price'. Senza questo,
    # una relazione coniugata o al plurale resta senza slot e il fatto non
    # superera' mai il precedente, che e' il difetto che gli slot devono curare.
    import rank as _r
    for t in reversed(tokens):
        st = _r.stem(t)
        if len(st) < 4:
            continue
        for k, v in SLOT_TOKENS.items():
            # UGUAGLIANZA degli stem, non prefisso: con il prefisso 'count'
            # matchava 'country' e i conteggi di un brand finivano in
            # LOCATION, generando cinque finte contraddizioni.
            if _r.stem(k) == st:
                return v, 0.9
    known = [r[0] for r in con.execute("SELECT slot FROM relation_slots")] \
        if con is not None else list(set(SLOT_TOKENS.values()))
    best, score = None, 0.0
    for s in known:
        sc = _token_set_ratio(norm, normalize(s.replace("_", " ")))
        if sc > score:
            best, score = s, sc
    if score >= SLOT_MATCH_MIN:
        return best, score
    # Ultima istanza: NOTE, che e' lo slot NON esclusivo.
    # Prima il caso "non riconosciuto" restava slot=NULL, che nella pratica si
    # comporta come NOTE (non supera mai niente) ma senza dirlo: 158 relazioni
    # in un limbo, e un allarme di igiene al 35 per cento che non si poteva
    # chiudere. NOTE dichiara la stessa cosa in modo leggibile, e la relazione
    # resta comunque in relation_queue per essere raffinata quando serve.
    return "NOTE", round(score, 3)


class Graph:
    """Operates on the SAME sqlite connection as VivaMem (shared WAL db)."""

    def __init__(self, con):
        self.con = con
        self.con.executescript(GRAPH_SCHEMA)
        self.con.commit()
        # Profondita' della transazione applicativa aperta da VivaMem.write():
        # VivaMem la cabla dopo la costruzione. Da solo, il grafo committa
        # come prima (profondita' zero).
        self._txn_depth = lambda: 0
        self._wlock = threading.RLock()
        self._write_cm = None
        self._local_txn_depth = 0
        self._ent_cache_key: tuple[int, int] | None = None
        self._ent_cache: dict | None = None

    # ------------------------------------------------------- transazioni

    def _in_txn(self) -> bool:
        try:
            return int(self._txn_depth()) > 0 or self._local_txn_depth > 0
        except Exception:
            return self._local_txn_depth > 0

    @contextmanager
    def _write_txn(self):
        if self._write_cm is not None:
            with self._write_cm():
                yield
            return
        self._wlock.acquire()
        if self._in_txn():
            self._local_txn_depth += 1
            try:
                yield
            finally:
                self._local_txn_depth -= 1
                self._wlock.release()
            return
        acquired = False
        try:
            for attempt in range(6):
                try:
                    if self.con.in_transaction:
                        self.con.commit()
                    self.con.execute("BEGIN IMMEDIATE")
                    acquired = True
                    break
                except sqlite3.OperationalError as e:
                    if "locked" not in str(e).lower() and "busy" not in str(e).lower():
                        raise
                    time.sleep(0.05 * (2 ** attempt))
            if not acquired:
                raise sqlite3.OperationalError(
                    "Graph: impossibile ottenere il write lock dopo 6 tentativi")
            self._local_txn_depth = 1
            try:
                yield
                self.con.commit()
            except Exception:
                try:
                    self.con.rollback()
                except Exception:
                    pass
                raise
            finally:
                self._local_txn_depth = 0
        finally:
            self._wlock.release()

    def _commit(self) -> None:
        """Commit SOLO fuori da una VivaMem.write() aperta (SLP-00, D12).

        Prima ogni metodo del grafo faceva self.con.commit() in linea: una
        remember() seguita da assert_edge() dentro un unico write() veniva
        pubblicata a meta' se il secondo passo falliva."""
        if not self._in_txn():
            self.con.commit()

    # ------------------------------------------------------------ resolve

    def _canonical(self, eid: int) -> int:
        with self._wlock:
            seen = set()
            while True:
                r = self.con.execute("SELECT merged_into FROM entities WHERE id=?",
                                     (eid,)).fetchone()
                if not r or r["merged_into"] is None or eid in seen:
                    return eid
                seen.add(eid)
                eid = r["merged_into"]

    def _family(self, eid: int) -> list[int]:
        """Id canonico + tutti quelli che vi confluiscono, transitivamente.

        Serve perche' da v3 judge_merge non riscrive piu' gli edge (il merge
        deve restare annullabile): gli edge continuano a puntare all'entita'
        originale, quindi ogni LETTURA deve espandere la famiglia. E' il prezzo
        della reversibilita', ed e' un prezzo giusto: una fusione sbagliata
        riscritta in place non si recupera piu'."""
        with self._wlock:
            root = self._canonical(eid)
            fam, frontier = {root}, [root]
            while frontier:
                ph = ",".join("?" * len(frontier))
                kids = [r[0] for r in self.con.execute(
                    f"SELECT id FROM entities WHERE merged_into IN ({ph})", frontier)]
                frontier = [k for k in kids if k not in fam]
                fam.update(frontier)
            return sorted(fam)

    def _entity_index(self) -> dict:
        """In-memory canonical entity, alias, token, prefix, and trigram index.
        Invalidated automatically on same-connection writes (total_changes) or
        cross-process commits (PRAGMA data_version)."""
        with self._wlock:
            dv = self.con.execute("PRAGMA data_version").fetchone()[0]
            key = (self.con.total_changes, int(dv))
            if self._ent_cache is not None and self._ent_cache_key == key:
                return self._ent_cache

            all_ents = self.con.execute(
                "SELECT id, name, name_norm, type, merged_into FROM entities ORDER BY id ASC"
            ).fetchall()
            merge_parent: dict[int, int] = {}
            for r in all_ents:
                if r["merged_into"] is not None:
                    merge_parent[r["id"]] = r["merged_into"]

            def canon(eid: int) -> int:
                seen: set[int] = set()
                cur = eid
                while cur in merge_parent and cur not in seen:
                    seen.add(cur)
                    cur = merge_parent[cur]
                return cur

            entities: dict[int, tuple[str, str, str, frozenset[str]]] = {}
            by_norm: dict[str, int] = {}
            by_token: dict[str, set[int]] = {}
            by_prefix4: dict[str, set[int]] = {}
            by_tri3: dict[str, set[int]] = {}
            short_ids: list[int] = []

            for r in all_ents:
                if r["merged_into"] is not None:
                    continue
                eid = r["id"]
                name = r["name"]
                nn = r["name_norm"]
                etype = r["type"]
                toks = nn.split()
                entities[eid] = (name, nn, etype, frozenset(toks))
                by_norm.setdefault(nn, eid)
                for tok in toks:
                    by_token.setdefault(tok, set()).add(eid)
                    p4 = tok[:4]
                    if p4:
                        by_prefix4.setdefault(p4, set()).add(eid)
                if len(nn) >= 3:
                    for i in range(len(nn) - 2):
                        by_tri3.setdefault(nn[i:i + 3], set()).add(eid)
                if len(nn) <= 7:
                    short_ids.append(eid)

            by_alias: dict[str, int] = {}
            for r in self.con.execute(
                "SELECT alias_norm, entity_id FROM aliases ORDER BY rowid ASC"
            ):
                by_alias.setdefault(r["alias_norm"], canon(r["entity_id"]))

            idx = {
                "entities": entities,
                "by_norm": by_norm,
                "by_alias": by_alias,
                "by_token": by_token,
                "by_prefix4": by_prefix4,
                "by_tri3": by_tri3,
                "short_ids": short_ids,
                "canon_map": {k: canon(k) for k in merge_parent},
            }
            self._ent_cache_key = key
            self._ent_cache = idx
            return idx

    def resolve_entity(self, name: str, type: str | None = None,
                       keys: dict[str, str] | None = None,
                       agent: str = "unknown",
                       source_episode_id: int | None = None,
                       create: bool = True) -> Optional[dict]:
        """Deterministic 5-tier resolution. Returns {id, status, name}.
        status: matched_key|matched_alias|matched_norm|merged_fuzzy|created|not_found
        Concurrency-safe: create path runs under BEGIN IMMEDIATE.
        With create=False (pure lookup, e.g. graph_query): searches across
        ALL types in RAM via _entity_index() and never writes."""
        norm = normalize(name)
        etype = type or infer_type(name)
        keys = {k: _key_norm(v) for k, v in (keys or {}).items()}

        if not create:
            with self._wlock:
                # tier 1: strong keys (only query SQLite if keys supplied)
                for kt, kv in keys.items():
                    r = self.con.execute(
                        "SELECT entity_id FROM entity_keys WHERE key_type=? AND key_value=?",
                        (kt, kv)).fetchone()
                    if r:
                        eid = self._canonical(r["entity_id"])
                        return self._hit(eid, "matched_key")
                if not norm:
                    return None
                idx = self._entity_index()
                entities = idx["entities"]
                # tier 2: learned alias
                aid = idx["by_alias"].get(norm)
                if aid is not None:
                    ent = entities.get(aid)
                    return ({"id": aid, "status": "matched_alias", "name": ent[0]}
                            if ent else self._hit(aid, "matched_alias"))
                # tier 3: exact normalized name (all types on read)
                eid = idx["by_norm"].get(norm)
                if eid is not None:
                    return {"id": eid, "status": "matched_norm", "name": entities[eid][0]}
                # tier 4/5: candidate prefilter in RAM (prefix + token + trigram fallback)
                toks = norm.split()
                first = toks[0][:4] if toks else ""
                cand_ids: set[int] = set()
                if first:
                    cand_ids.update(idx["by_prefix4"].get(first, ()))
                for tok in toks:
                    cand_ids.update(idx["by_token"].get(tok, ()))
                if not cand_ids:
                    if len(norm) >= 3:
                        tri_cands: set[int] = set()
                        by_tri3 = idx["by_tri3"]
                        for i in range(len(norm) - 2):
                            tri_cands.update(by_tri3.get(norm[i:i + 3], ()))
                        nlen = len(norm)
                        min_ratio = LOOKUP_MIN - 0.05
                        for cid in tri_cands:
                            cn = entities[cid][1]
                            clen = len(cn)
                            if 2 * min(nlen, clen) >= min_ratio * (nlen + clen):
                                cand_ids.add(cid)
                    if len(norm) <= 4:
                        cand_ids.update(idx["short_ids"])

                best, best_score = None, 0.0
                for cid in sorted(cand_ids):
                    ename, cn, ctype, _tset = entities[cid]
                    thresh = max(LOOKUP_MIN, best_score) - 0.02
                    s = _token_set_ratio(norm, cn, min_score=thresh)
                    if ctype == etype and s > 0.0:
                        s = min(1.0, s + 0.02)
                    if s > best_score:
                        best, best_score = cid, s
                if best and best_score >= AUTO_MERGE:
                    return {"id": best, "status": "merged_fuzzy", "name": entities[best][0]}
                qt = set(toks)
                cands = []
                for cid in sorted(cand_ids):
                    ename, cn, _ctype, ct = entities[cid]
                    if qt and (qt <= ct or ct <= qt):
                        cands.append((len(ct & qt) / max(1, len(ct | qt)), cid))
                if cands:
                    cands.sort(key=lambda x: (x[0], -x[1]), reverse=True)
                    cid = cands[0][1]
                    return {"id": cid, "status": "matched_contained", "name": entities[cid][0]}
                if best_score >= LOOKUP_MIN and best:
                    return {"id": best, "status": "matched_fuzzy_lookup", "name": entities[best][0]}
                return None

        with self._write_txn():
            # tier 1: strong keys
            for kt, kv in keys.items():
                r = self.con.execute(
                    "SELECT entity_id FROM entity_keys WHERE key_type=? AND key_value=?",
                    (kt, kv)).fetchone()
                if r:
                    eid = self._canonical(r["entity_id"])
                    self._learn(eid, norm, keys, source_episode_id)
                    return self._hit(eid, "matched_key")
            # tier 2: learned alias
            r = self.con.execute(
                "SELECT entity_id FROM aliases WHERE alias_norm=? LIMIT 1", (norm,)).fetchone()
            if r:
                eid = self._canonical(r["entity_id"])
                self._learn(eid, None, keys, source_episode_id)
                return self._hit(eid, "matched_alias")
            # tier 3: exact normalized name (canonical only; type-blocked on writes)
            r = self.con.execute(
                "SELECT id FROM entities WHERE name_norm=? AND type=? "
                "AND merged_into IS NULL LIMIT 1", (norm, etype)).fetchone()
            if r:
                self._learn(r["id"], None, keys, source_episode_id)
                return self._hit(r["id"], "matched_norm")
            # tier 4/5: fuzzy. Blocking per PREFISSO DI TOKEN, non per type: 221
            # entita' su 254 sono 'other', quindi il blocking per type impediva a
            # 'Acme ordine 4451' (order) di incontrare 'Acme' (other).
            # Il type torna come bonus nel punteggio, non come esclusione.
            first = norm.split()[0][:4] if norm.split() else ""
            rows = self.con.execute(
                "SELECT id, name_norm, type FROM entities WHERE merged_into IS NULL "
                "AND (name_norm LIKE ? OR name_norm LIKE ?)",
                (f"{first}%", f"% {first}%")).fetchall()
            if not rows:  # nessun candidato per prefisso: fallback sull'insieme
                rows = self.con.execute(
                    "SELECT id, name_norm, type FROM entities "
                    "WHERE merged_into IS NULL").fetchall()
            best, best_score = None, 0.0
            for cand in rows:
                s = _token_set_ratio(norm, cand["name_norm"])
                if cand["type"] == etype:
                    s = min(1.0, s + 0.02)   # stesso tipo: piccolo bonus
                if s > best_score:
                    best, best_score = cand["id"], s
            if best and best_score >= AUTO_MERGE:
                self._learn(best, norm, keys, source_episode_id, from_fuzzy=True)
                return self._hit(best, "merged_fuzzy")
            # create (serialized inside _write_txn).
            r = self.con.execute(
                "SELECT id FROM entities WHERE name_norm=? AND type=? "
                "AND merged_into IS NULL LIMIT 1", (norm, etype)).fetchone()
            if r:
                self._learn(r["id"], None, keys, source_episode_id)
                return self._hit(r["id"], "matched_norm")
            cur = self.con.execute(
                "INSERT INTO entities (name, name_norm, type, created_at, "
                "source_episode_id) VALUES (?,?,?,?,?)",
                (name.strip(), norm, etype, time.time(), source_episode_id))
            eid = cur.lastrowid
            for kt, kv in keys.items():
                self.con.execute(
                    "INSERT OR IGNORE INTO entity_keys (entity_id, key_type, "
                    "key_value) VALUES (?,?,?)", (eid, kt, kv))
            if best and best_score >= QUEUE_MIN:
                a, b = sorted((eid, best))
                self.con.execute(
                    "INSERT OR IGNORE INTO merge_queue (a, b, score) VALUES (?,?,?)",
                    (a, b, round(best_score, 3)))
            return self._hit(eid, "created")

    def _learn(self, eid: int, alias_norm: str | None,
               keys: dict[str, str], source_episode_id: int | None,
               from_fuzzy: bool = False):
        # v3: un alias si impara SOLO da chiave forte, match esatto o merge
        # approvato. Impararlo dal ramo fuzzy congelava l'errore per sempre:
        # e' cosi' che 'claude code' e' finito a puntare su un hook.
        if alias_norm and not from_fuzzy:
            self.con.execute(
                "INSERT OR IGNORE INTO aliases (alias_norm, entity_id, "
                "source_episode_id) VALUES (?,?,?)",
                (alias_norm, eid, source_episode_id))
        for kt, kv in (keys or {}).items():
            self.con.execute(
                "INSERT OR IGNORE INTO entity_keys (entity_id, key_type, "
                "key_value) VALUES (?,?,?)", (eid, kt, kv))
        self._commit()

    def _hit(self, eid: int, status: str) -> dict:
        r = self.con.execute("SELECT name FROM entities WHERE id=?", (eid,)).fetchone()
        return {"id": eid, "status": status, "name": r["name"] if r else None}

    # -------------------------------------------------------------- edges

    # ------------------------------------------------------------- gate

    def _multi_slots(self) -> set[str]:
        try:
            return {r[0] for r in self.con.execute(
                "SELECT slot FROM relation_slots WHERE multi=1")}
        except Exception:
            return set(_MULTI_SLOT_FALLBACK)

    @staticmethod
    def _same_value(a: Optional[str], b: Optional[str]) -> bool:
        """Confronto su forma normalizzata invece che uguaglianza esatta: una
        riformulazione minima ('in corso' vs 'In corso ') non deve generare una
        supersessione spuria che chiude un edge e ne apre un altro identico."""
        if a is None or b is None:
            return a is b or a == b
        return " ".join(str(a).lower().split()) == " ".join(str(b).lower().split())

    def _queue_relation(self, relation: str, best: Optional[str], score: float):
        now = time.time()
        self.con.execute(
            "INSERT INTO relation_queue (relation, hits, first_seen, last_seen, "
            "best_slot, best_score) VALUES (?,1,?,?,?,?) "
            "ON CONFLICT(relation) DO UPDATE SET hits=hits+1, last_seen=excluded.last_seen",
            (relation, now, now, best, round(score, 3)))

    def assert_edge(self, source: int | str, relation: str,
                    target: int | str | None = None, value: str | None = None,
                    fact: str | None = None, confidence: float = 0.8,
                    valid_at: float | None = None, agent: str = "unknown",
                    source_episode_id: int | None = None,
                    pinned: bool = False, keys: dict | None = None,
                    valid_until: float | None = None,
                    source_kind: str | None = None,
                    trust: int | None = None,
                    provenance_kind: str = "asserted",
                    allow_supersede_asserted: bool = False) -> dict:
        """Upsert bi-temporale con GATE in scrittura (v3).

        Il grafo era degradato soprattutto perche' i fatti nascevano male:
        valori che erano paragrafi, zero chiavi forti, relazioni a testo libero
        che rendevano la supersessione impossibile. Questo metodo ora valida
        invece di accettare:
          - il valore sta in VALUE_MAX_CHARS o la scrittura viene RIFIUTATA con
            un messaggio che dice esattamente cosa fare (il testo lungo resta
            nell'episodio, gia' referenziato da source_episode_id);
          - la relation viene mappata su uno slot chiuso, ed e' lo SLOT a
            decidere la supersessione, non la stringa;
          - trust=2 (contenuto esterno) non puo' generare fatti, punto;
          - trust=1 non puo' superare confidence 0.7;
          - un fatto ANTECEDENTE a quello attivo non lo scalza: entra gia'
            chiuso, cosi' la storia resta coerente.

        Audit 2026-09-06 (TRU-01, TRU-02, TRU-06, DDP-01, RAW-03):
          - la fiducia EFFETTIVA si eredita dall'episodio citato: prima il
            grafo si fidava solo degli argomenti passati, quindi un fatto
            estratto da una pagina web entrava con trust NULL;
          - un source_episode_id inesistente viene rifiutato;
          - una proposta 'extracted' che contraddice un edge 'asserted' NON lo
            chiude: torna 'queued_proposal' e finisce in fact_proposals;
          - value e fact passano da redact();
          - una conferma da un episodio nuovo incrementa support_count.
        """
        with self._wlock:
            now = time.time()
            valid_at = valid_at or now
            if provenance_kind not in PROVENANCE_KINDS:
                return {"error": f"provenance_kind deve essere uno di "
                                 f"{'|'.join(PROVENANCE_KINDS)}",
                        "status": "rejected"}

            # --- fiducia effettiva: mai piu' alta della fonte citata (C3) -------
            from core import (TRUST_BY_SOURCE as _TBS, redact as _redact,
                              resolve_source_kind as _rsk)
            declared = int(trust) if trust is not None else None
            # TRU-01 (round 3): l'etichetta di sorgente passata QUI (da sleep,
            # dai test, da chi usa il grafo direttamente) viene normalizzata e,
            # se ignota, vale 'unknown' a trust 2. La fiducia dichiarata non puo'
            # mai scendere sotto quella dell'etichetta: si prende la MENO fidata.
            sk = _rsk(source_kind)
            source_kind = sk["label"]
            label_trust = sk["trust"]
            if label_trust is not None:
                declared = label_trust if declared is None else max(declared, label_trust)
            eff_trust = declared if declared is not None else 0
            origin = "declared" if declared is not None else "default"
            if not sk["known"]:
                origin = "unrecognized_source_kind"
            if source_episode_id is not None:
                ep = self.con.execute(
                    "SELECT trust, source_kind FROM episodes WHERE id=?",
                    (int(source_episode_id),)).fetchone()
                if not ep:
                    return {"error": f"rifiutato: source_episode_id={source_episode_id} "
                                     f"non esiste. La provenienza deve puntare a un "
                                     f"episodio reale.",
                            "status": "rejected_bad_provenance"}
                if ep["trust"] is not None:
                    ep_trust = int(ep["trust"])
                elif ep["source_kind"]:
                    ep_trust = _TBS.get(ep["source_kind"], 2)
                else:
                    # riga legacy senza provenienza: scritta dagli agenti in chat
                    # prima della v3, non da una fonte esterna
                    ep_trust = 0
                if ep_trust > eff_trust:
                    eff_trust = ep_trust
                    origin = "inherited"
                if source_kind is None and ep["source_kind"]:
                    source_kind = ep["source_kind"]
                if eff_trust >= 2:
                    ver = self.con.execute(
                        "SELECT 1 FROM episode_verifications WHERE episode_id=? LIMIT 1",
                        (int(source_episode_id),)).fetchone()
                    if ver:
                        eff_trust = 1
                        origin = "verified"
            trust = eff_trust

            if int(trust) >= 2:
                return {"error": "rifiutato: contenuto a trust=2 (fonte esterna) non "
                                 "puo' generare fatti. Salvalo come episodio con "
                                 "memory_remember e, se serve, asserisci il fatto "
                                 "tu dopo averlo verificato (memory_verify_episode).",
                        "status": "rejected_untrusted", "trust": trust,
                        "effective_trust_origin": origin}
            if int(trust) == 1:
                confidence = min(confidence, 0.7)

            redactions = 0
            if value is not None:
                value, n_red = _redact(str(value))
                redactions += n_red
                value = " ".join(str(value).split())
                if len(value) > VALUE_MAX_CHARS:
                    return {"error": f"rifiutato: il valore e' {len(value)} caratteri, "
                                     f"il massimo e' {VALUE_MAX_CHARS}. Metti il testo "
                                     f"esteso in un episodio (memory_remember) e qui "
                                     f"solo il dato atomico, es. '11.3 g' o "
                                     f"'in attesa di attivazione Nivoda'.",
                            "status": "rejected_too_long",
                            "value_chars": len(value)}

            relation = re.sub(r"\W+", "_", relation.strip().upper()).strip("_")
            if not relation:
                return {"error": "rifiutato: relation vuota", "status": "rejected"}

            with self._write_txn():
                sid = source if isinstance(source, int) else self.resolve_entity(
                    source, keys=keys, agent=agent,
                    source_episode_id=source_episode_id)["id"]
                tid = None
                if target is not None:
                    tid = target if isinstance(target, int) else self.resolve_entity(
                        target, agent=agent, source_episode_id=source_episode_id)["id"]

                slot, score = resolve_slot(relation, self.con)
                aspect = relation_aspect(relation, slot)
                if tid is not None and slot in (None, "NOTE"):
                    # un edge fra due entita' e' un collegamento: lo slot esiste sempre,
                    # ed e' multi (due entita' possono essere legate in piu' modi).
                    # Dalla v3.1 resolve_slot non restituisce mai None (fallback NOTE),
                    # quindi il controllo su None da solo non scattava piu' e i
                    # collegamenti finivano in NOTE (SKL-06).
                    slot, score = "RELATION", 0.9
                    aspect = relation_aspect(relation, slot)
                if slot is None:
                    self._queue_relation(relation, None, score)
                elif score < 1.0:
                    # mappatura imparata: la si memorizza per non ricalcolarla
                    self.con.execute(
                        "INSERT OR IGNORE INTO relation_aliases (alias_norm, slot, source) "
                        "VALUES (?,?,'learned')",
                        (normalize(relation.replace("_", " ")), slot))

                sname = self.con.execute("SELECT name FROM entities WHERE id=?",
                                         (sid,)).fetchone()["name"]
                if not fact:
                    obj = value if value is not None else (
                        self.con.execute("SELECT name FROM entities WHERE id=?",
                                         (tid,)).fetchone()["name"] if tid else "?")
                    fact = f"{sname} {relation.lower().replace('_', ' ')}: {obj}"
                else:
                    fact, n_red = _redact(str(fact))
                    redactions += n_red

                common = {"slot": slot, "aspect": aspect, "trust": trust,
                          "source_kind": source_kind, "provenance_kind": provenance_kind,
                          "effective_trust_origin": origin, "redactions": redactions}

                manual_pin = bool(pinned)
                superseded = None
                status = "created"
                exclusive = slot is not None and slot not in self._multi_slots() \
                    and relation not in MULTI_RELATIONS
                if exclusive:
                    # L'esclusivita' e' su (soggetto, slot, ASPETTO). Senza l'aspetto,
                    # 'stato del bridge Alexa' e 'stato del dataset Thread' sullo stesso
                    # Home Assistant si scalzavano a vicenda: due sottosistemi diversi
                    # trattati come due valori dello stesso fatto.
                    # TMP-02: un edge del gruppo con TTL gia' scaduto si chiude QUI alla
                    # sua scadenza naturale (invalid_at=valid_until), prima di cercare
                    # il valore attivo: altrimenti verrebbe "superato" con l'ora del
                    # nuovo valore, o peggio "confermato" se il valore coincide.
                    self.con.execute(
                        "UPDATE edges SET invalid_at=valid_until, expired_at=? "
                        "WHERE source_id=? AND slot=? AND aspect=? AND valid_until IS NOT NULL "
                        "AND valid_until <= ? AND invalid_at IS NULL", (now, sid, slot, aspect, now))
                    prev = self.con.execute(
                        "SELECT id, value, target_id, valid_at, pinned, pinned_manual, "
                        "provenance_kind, source_episode_id "
                        "FROM edges WHERE source_id=? AND slot=? AND aspect=? "
                        "AND invalid_at IS NULL AND expired_at IS NULL "
                        "ORDER BY valid_at DESC", (sid, slot, aspect)
                    ).fetchall()
                    for p in prev:
                        if self._same_value(p["value"], value) and p["target_id"] == tid:
                            self.con.execute(
                                "UPDATE edges SET confidence=MAX(confidence,?), "
                                "pinned=MAX(pinned,?), pinned_manual=MAX(pinned_manual,?), "
                                "valid_until=COALESCE(?, valid_until) WHERE id=?",
                                (confidence, int(pinned), int(manual_pin), valid_until, p["id"]))
                            sup = self._add_support(p["id"], source_episode_id, agent, now)
                            self._commit()
                            return {"id": p["id"], "status": "confirmed",
                                    "superseded": None, **common, **sup}
                    if prev:
                        cur_edge = prev[0]
                        if valid_at < (cur_edge["valid_at"] or 0):
                            # informazione RETROATTIVA: non scalza il presente, entra
                            # gia' chiusa al momento in cui l'attuale ha preso il via.
                            cur2 = self.con.execute(
                                "INSERT INTO edges (source_id, relation, slot, aspect, "
                                "target_id, value, fact, confidence, valid_at, invalid_at, "
                                "created_at, agent, source_episode_id, pinned, valid_until, "
                                "source_kind, trust, provenance_kind) "
                                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                                (sid, relation, slot, aspect, tid, value, fact, confidence,
                                 valid_at, cur_edge["valid_at"], now, agent,
                                 source_episode_id, 0, valid_until, source_kind, trust,
                                 provenance_kind))
                            self._add_support(cur2.lastrowid, source_episode_id, agent, now,
                                              first=True)
                            self._commit()
                            return {"id": cur2.lastrowid, "status": "created_historical",
                                    "superseded": None, **common,
                                    "note": "fatto antecedente all'attuale: inserito "
                                            "gia' chiuso, l'attuale non e' stato toccato"}
                        if (provenance_kind == "extracted"
                                and cur_edge["provenance_kind"] == "asserted"
                                and not allow_supersede_asserted):
                            # Una proposta dell'LLM non chiude MAI un fatto asserito da
                            # una persona o da un agente (frame A3, INV-3.2): va in
                            # coda di revisione, il fatto attivo resta quello che era.
                            return {"status": "queued_proposal",
                                    "conflicts_edge_id": cur_edge["id"],
                                    "active_value": cur_edge["value"],
                                    "proposed_value": value, "source_id": sid,
                                    "target_id": tid, "relation": relation,
                                    "fact": fact, "confidence": confidence, **common}
                        manual_pin = bool(manual_pin or cur_edge["pinned_manual"])
                        pinned = bool(pinned or cur_edge["pinned"])
                        self.con.execute(
                            "UPDATE edges SET invalid_at=?, expired_at=?, pinned=0, "
                            "pinned_manual=0 WHERE id=?",
                            (valid_at, now, cur_edge["id"]))
                        superseded = cur_edge["value"]
                        status = "superseded"

                cur = self.con.execute(
                    "INSERT INTO edges (source_id, relation, slot, aspect, target_id, value, "
                    "fact, confidence, valid_at, created_at, agent, source_episode_id, pinned, "
                    "pinned_manual, valid_until, source_kind, trust, provenance_kind) "
                    "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (sid, relation, slot, aspect, tid, value, fact, confidence, valid_at, now,
                     agent, source_episode_id, int(pinned), int(manual_pin), valid_until,
                     source_kind, trust, provenance_kind))
                sup = self._add_support(cur.lastrowid, source_episode_id, agent, now,
                                        first=True)
                self._commit()
                out = {"id": cur.lastrowid, "status": status, "superseded": superseded,
                       **common, **sup}
                if slot is None:
                    out["warning"] = (f"relation '{relation}' non mappata su uno slot: "
                                      "il fatto e' salvato ma non superera' mai un "
                                      "valore precedente. Vedi memory_health().")
                return out

    def _add_support(self, edge_id: int, episode_id: int | None, agent: str,
                     now: float, first: bool = False) -> dict:
        """Sostegno per fonte (DDP-01): un edge confermato da un episodio
        DIVERSO guadagna una riga in edge_support e support_count+1. Lo stesso
        episodio ripetuto non conta due volte. Registra solo: il ranking non
        usa support_count in questa riparazione (DDP-04, DEFER)."""
        if episode_id is None:
            return {"support_count": self.con.execute(
                "SELECT support_count FROM edges WHERE id=?",
                (edge_id,)).fetchone()[0]}
        cur = self.con.execute(
            "INSERT OR IGNORE INTO edge_support (edge_id, episode_id, agent, "
            "created_at) VALUES (?,?,?,?)", (edge_id, int(episode_id), agent, now))
        if cur.rowcount and not first:
            self.con.execute(
                "UPDATE edges SET support_count=support_count+1 WHERE id=?",
                (edge_id,))
        n = self.con.execute("SELECT support_count FROM edges WHERE id=?",
                             (edge_id,)).fetchone()[0]
        return {"support_count": n}

    def support_episode_ids(self, edge_id: int) -> list[int]:
        with self._wlock:
            return [r[0] for r in self.con.execute(
                "SELECT episode_id FROM edge_support WHERE edge_id=? "
                "ORDER BY created_at ASC, episode_id ASC", (edge_id,))]

    # ------------------------------------------------------ ritrattazione

    def retract_edge(self, edge_id: int, reason: str) -> dict:
        """Chiude un edge SENZA inserire un successore. Serve quando un fatto
        era semplicemente sbagliato: prima l'unico modo di 'correggere' era
        asserire un altro valore, e siccome confidence e pinned si potevano
        solo alzare con MAX, un errore ad alta confidence era definitivo."""
        if not str(reason or "").strip():
            return {"error": "serve una motivazione: la ritrattazione resta a "
                             "archivio e deve essere spiegabile a distanza"}
        with self._write_txn():
            r = self.con.execute("SELECT * FROM edges WHERE id=?", (edge_id,)).fetchone()
            if not r:
                return {"error": f"edge {edge_id} inesistente"}
            if r["invalid_at"] or r["expired_at"]:
                return {"id": edge_id, "status": "already_closed"}
            now = time.time()
            self.con.execute(
                "UPDATE edges SET invalid_at=?, expired_at=?, pinned=0, "
                "pinned_manual=0 WHERE id=?", (now, now, edge_id))
            self._commit()
            return {"id": edge_id, "status": "retracted", "fact": r["fact"],
                    "reason": reason.strip()}

    @staticmethod
    def _time_filter(at_time: float | None,
                     known_at: float | None = None) -> tuple[str, list]:
        """at_time=None: currently true facts. at_time=X: VALID-TIME query,
        'what was true in the world at X' according to current knowledge
        (a price learned today but valid last week is visible at last week's
        date). known_at=K: TRANSACTION-TIME query, 'what did we KNOW at K'
        (TMP-03). Both go through active_edge_sql, so valid_until (TTL) is
        honoured on every path (TMP-05).

        Limiti (frame A14): per le righe migrate dalla tabella legacy `facts`
        created_at coincide con valid_from; per gli edge scaduti per TTL prima
        della v6 invalid_at e' l'ora di esecuzione del ciclo, non valid_until;
        invalid_at non e' versionato, quindi una fotografia known-at vede un
        predecessore gia' chiuso se il successore e' stato asserito con un
        valid_at retroattivo anteriore a K."""
        return active_edge_sql(as_of_valid=at_time, as_of_known=known_at,
                               alias="e")

    def get_entity(self, name_or_id: int | str, include_edges: bool = True,
                   at_time: float | None = None,
                   known_at: float | None = None) -> Optional[dict]:
        with self._wlock:
            if isinstance(name_or_id, int):
                eid = self._canonical(name_or_id)
            else:
                hit = self.resolve_entity(name_or_id, create=False)
                if not hit:
                    return None
                eid = hit["id"]
            r = self.con.execute("SELECT * FROM entities WHERE id=?", (eid,)).fetchone()
            if not r:
                return None
            out = dict(r)
            out["attributes"] = json.loads(out["attributes"] or "{}")
            if include_edges:
                tf, tp = self._time_filter(at_time, known_at)
                fam = self._family(eid)
                ph = ",".join("?" * len(fam))
                rows = self.con.execute(
                    f"SELECT e.*, s.name AS source_name, t.name AS target_name "
                    f"FROM edges e JOIN entities s ON s.id=e.source_id "
                    f"LEFT JOIN entities t ON t.id=e.target_id "
                    f"WHERE (e.source_id IN ({ph}) OR e.target_id IN ({ph})) AND {tf} "
                    f"ORDER BY e.id ASC", fam + fam + tp).fetchall()
                out["edges"] = [dict(x) for x in rows]
                if len(fam) > 1:
                    out["merged_entity_ids"] = fam
            return out

    def neighborhood(self, name_or_id: int | str, hops: int = 2,
                     at_time: float | None = None, limit: int = 200,
                     known_at: float | None = None) -> dict:
        """Bidirectional depth-capped BFS expanding merged entity families."""
        with self._wlock:
            start = self.get_entity(name_or_id, include_edges=False, at_time=at_time,
                                    known_at=known_at)
            if not start:
                return {"entities": [], "edges": []}
            tf, tp = self._time_filter(at_time, known_at)
            merge_parent = dict(self.con.execute(
                "SELECT id, merged_into FROM entities WHERE merged_into IS NOT NULL"
            ).fetchall())

            def canon(eid: int) -> int:
                seen: set[int] = set()
                cur = eid
                while cur in merge_parent and cur not in seen:
                    seen.add(cur)
                    cur = merge_parent[cur]
                return cur

            fam_map: dict[int, list[int]] = {}
            for child in merge_parent:
                root_id = canon(child)
                fam_map.setdefault(root_id, [root_id]).append(child)

            def fam(cid: int) -> list[int]:
                return fam_map.get(cid, [cid])

            root = start["id"]
            depths: dict[int, int] = {root: 0}
            frontier: list[int] = [root]
            for d in range(max(0, int(hops))):
                if not frontier:
                    break
                f_ids = sorted({fid for cid in frontier for fid in fam(cid)})
                ph = ",".join("?" * len(f_ids))
                adj = self.con.execute(
                    f"SELECT e.source_id, e.target_id FROM edges e "
                    f"WHERE (e.source_id IN ({ph}) OR e.target_id IN ({ph})) "
                    f"AND e.target_id IS NOT NULL AND {tf}",
                    f_ids + f_ids + tp).fetchall()
                next_frontier: list[int] = []
                f_set = set(f_ids)
                for row in adj:
                    s_id, t_id = row[0], row[1]
                    neighbors = []
                    if s_id in f_set:
                        neighbors.append(canon(t_id))
                    if t_id in f_set:
                        neighbors.append(canon(s_id))
                    for nc in neighbors:
                        if nc not in depths:
                            depths[nc] = d + 1
                            next_frontier.append(nc)
                frontier = next_frontier

            ordered_cids = [cid for cid, _ in sorted(
                depths.items(), key=lambda kv: (kv[1], kv[0]))][:limit]
            if not ordered_cids:
                return {"entities": [], "edges": []}
            eph = ",".join("?" * len(ordered_cids))
            ent_rows = {
                r["id"]: dict(r)
                for r in self.con.execute(
                    f"SELECT id, name, type, summary FROM entities "
                    f"WHERE id IN ({eph}) AND merged_into IS NULL", ordered_cids)
            }
            entities = []
            kept_cids = []
            for cid in ordered_cids:
                if cid in ent_rows:
                    row = ent_rows[cid]
                    row["depth"] = depths[cid]
                    entities.append(row)
                    kept_cids.append(cid)

            edges = []
            if kept_cids:
                all_fam = sorted({fid for cid in kept_cids for fid in fam(cid)})
                aph = ",".join("?" * len(all_fam))
                edges = [dict(r) for r in self.con.execute(
                    f"SELECT e.*, s.name AS source_name, t.name AS target_name "
                    f"FROM edges e JOIN entities s ON s.id=e.source_id "
                    f"LEFT JOIN entities t ON t.id=e.target_id "
                    f"WHERE e.source_id IN ({aph}) "
                    f"AND (e.target_id IN ({aph}) OR e.target_id IS NULL) AND {tf} "
                    f"ORDER BY e.id ASC", all_fam + all_fam + tp).fetchall()]
            return {"entities": entities, "edges": edges}

    # ------------------------------------------------------------- merges

    def pending_merges(self, limit: int = 20) -> list[dict]:
        with self._wlock:
            return [dict(r) for r in self.con.execute(
                "SELECT q.*, ea.name AS name_a, eb.name AS name_b FROM merge_queue q "
                "JOIN entities ea ON ea.id=q.a JOIN entities eb ON eb.id=q.b "
                "WHERE q.status='pending' ORDER BY q.score DESC LIMIT ?", (limit,))]

    def judge_merge(self, queue_id: int, decision: str = "accept") -> dict:
        """decision: accept | reject | distinct.

        v3, due correzioni sostanziali:
        1. gli edge NON vengono piu' riscritti in place. Prima judge_merge
           faceva UPDATE edges SET source_id=..., violando l'immutabilita' e
           rendendo il merge irreversibile. Ora merged_into si risolve in
           lettura con _canonical (che esiste gia'), quindi il merge si annulla
           azzerando una colonna.
        2. il sopravvissuto si sceglie per RICCHEZZA (numero di edge, presenza
           di chiavi forti), non per id piu' basso: prima vinceva chi era
           arrivato prima, che e' casuale.
        'distinct' chiude il caso per sempre: le due entita' sono diverse e non
        vanno riproposte."""
        decision = str(decision).strip().lower()
        if decision not in ("accept", "reject", "distinct"):
            return {"error": "decision deve essere accept|reject|distinct"}
        with self._write_txn():
            r = self.con.execute("SELECT * FROM merge_queue WHERE id=?",
                                 (queue_id,)).fetchone()
            if not r:
                return {"error": f"merge {queue_id} inesistente"}
            if decision != "accept":
                self.con.execute("UPDATE merge_queue SET status=? WHERE id=?",
                                 ("distinct" if decision == "distinct" else "rejected",
                                  queue_id))
                self._commit()
                return {"id": queue_id, "status": decision}

            a, b = self._canonical(r["a"]), self._canonical(r["b"])
            if a == b:
                self.con.execute("UPDATE merge_queue SET status='merged' WHERE id=?",
                                 (queue_id,))
                self._commit()
                return {"id": queue_id, "status": "already_merged"}

            def richness(eid: int) -> tuple:
                """Sopravvive l'entita' piu' RICCA, non quella arrivata prima.
                A parita' di ricchezza vince il nome piu' CORTO: 'Partner
                royalty Q2 2026' e' il nome canonico, 'Partner royalty Q2 2026
                controllo manuale' e' quello stesso nome con una fase attaccata.
                Il nome scartato resta comunque come alias, quindi si trova lo
                stesso."""
                edges = self.con.execute(
                    "SELECT COUNT(*) c FROM edges WHERE source_id=? OR target_id=?",
                    (eid, eid)).fetchone()["c"]
                keys = self.con.execute(
                    "SELECT COUNT(*) c FROM entity_keys WHERE entity_id=?",
                    (eid,)).fetchone()["c"]
                name = self.con.execute("SELECT name FROM entities WHERE id=?",
                                        (eid,)).fetchone()["name"]
                return (keys, edges, -len(name), -eid)

            keep, drop = (a, b) if richness(a) >= richness(b) else (b, a)
            self.con.execute("UPDATE entities SET merged_into=? WHERE id=?",
                             (keep, drop))
            dn = self.con.execute("SELECT name_norm FROM entities WHERE id=?",
                                  (drop,)).fetchone()
            self.con.execute(
                "INSERT OR IGNORE INTO aliases (alias_norm, entity_id) VALUES (?,?)",
                (dn["name_norm"], keep))
            self.con.execute("UPDATE merge_queue SET status='merged' WHERE id=?",
                             (queue_id,))
            cons = self.consolidate_family(keep)
            self._commit()
            return {"id": queue_id, "status": "merged", "kept": keep, "merged": drop,
                    "duplicates_closed": cons["closed"],
                    "reversible": "UPDATE entities SET merged_into=NULL WHERE id="
                                  f"{drop}"}

    def consolidate_family(self, entity_id: int) -> dict:
        """Dopo una fusione, chiude i doppioni che la fusione stessa crea.

        Due entita' separate potevano avere ognuna il proprio 'stato corrente'
        senza essere in conflitto. Una volta fuse parlano della stessa cosa, e
        due valori diversi sullo stesso (slot, aspetto) diventano una vera
        supersessione: vince il piu' recente. Le protezioni sono le stesse del
        consolidamento globale: mai due edge dallo stesso episodio, mai un pin
        messo a mano."""
        with self._write_txn():
            fam = self._family(entity_id)
            ph = ",".join("?" * len(fam))
            multi = {r[0] for r in self.con.execute(
                "SELECT slot FROM relation_slots WHERE multi=1")}
            rows = self.con.execute(
                f"SELECT id, slot, aspect, value, target_id, valid_at, relation, "
                f"pinned_manual, source_episode_id FROM edges "
                f"WHERE source_id IN ({ph}) AND invalid_at IS NULL AND expired_at IS NULL "
                f"AND slot IS NOT NULL ORDER BY valid_at DESC, id DESC", fam).fetchall()
            groups: dict[tuple, list] = {}
            for r in rows:
                if r["slot"] in multi:
                    continue
                groups.setdefault((r["slot"], r["aspect"]), []).append(r)
            now = time.time()
            closed = []
            for (slot, aspect), rs in groups.items():
                if len(rs) < 2:
                    continue
                winner = rs[0]
                for r in rs[1:]:
                    if r["pinned_manual"]:
                        continue
                    if (r["source_episode_id"] is not None
                            and r["source_episode_id"] == winner["source_episode_id"]):
                        continue
                    self.con.execute(
                        "UPDATE edges SET invalid_at=?, expired_at=?, pinned=0 WHERE id=?",
                        (winner["valid_at"], now, r["id"]))
                    # DDP-03: il sopravvissuto eredita il sostegno del doppione
                    # chiuso, senza contare due volte lo stesso episodio.
                    moved = 0
                    for (ep,) in self.con.execute(
                            "SELECT episode_id FROM edge_support WHERE edge_id=?",
                            (r["id"],)).fetchall():
                        cur = self.con.execute(
                            "INSERT OR IGNORE INTO edge_support (edge_id, episode_id, "
                            "agent, created_at) VALUES (?,?,?,?)",
                            (winner["id"], ep, "merge", now))
                        moved += cur.rowcount
                    if moved:
                        self.con.execute(
                            "UPDATE edges SET support_count=support_count+? WHERE id=?",
                            (moved, winner["id"]))
                    closed.append({"closed": r["id"], "relation": r["relation"],
                                   "slot": slot, "aspect": aspect,
                                   "superseded_by": winner["id"],
                                   "support_moved": moved})
            self._commit()
            return {"entity": entity_id, "closed": len(closed), "detail": closed}

    def unmerge(self, entity_id: int) -> dict:
        """Annulla un merge. Possibile solo perche' gli edge non vengono piu'
        riscritti: la fusione e' un puntatore, non una riscrittura."""
        with self._write_txn():
            r = self.con.execute("SELECT merged_into, name_norm FROM entities "
                                 "WHERE id=?", (entity_id,)).fetchone()
            if not r or r["merged_into"] is None:
                return {"error": f"entita' {entity_id} non e' fusa in nessuna"}
            self.con.execute("UPDATE entities SET merged_into=NULL WHERE id=?",
                             (entity_id,))
            self.con.execute("DELETE FROM aliases WHERE alias_norm=? AND entity_id=?",
                             (r["name_norm"], r["merged_into"]))
            self._commit()
            return {"id": entity_id, "status": "unmerged",
                    "was_merged_into": r["merged_into"]}

    def revoke_alias(self, alias_norm: str, entity_id: int | None = None) -> dict:
        """Toglie un alias sbagliato. Nell'archivio ce n'erano tre certi:
        'beta goods' verso 'Acme and Beta Goods' (due brand distinti),
        'acme east' verso 'Alex' (una sede dentro una persona),
        'claude code' verso 'Claude Code hook anti-32MB'."""
        norm = normalize(alias_norm)
        with self._write_txn():
            if entity_id is None:
                cur = self.con.execute("DELETE FROM aliases WHERE alias_norm=?", (norm,))
            else:
                cur = self.con.execute(
                    "DELETE FROM aliases WHERE alias_norm=? AND entity_id=?",
                    (norm, entity_id))
            self._commit()
            return {"alias": norm, "removed": cur.rowcount}

    # ---------------------------------------------------------- migration

    def migrate_facts(self) -> dict:
        """One-shot, idempotent: legacy `facts` rows become entities + edges.
        Legacy table is kept untouched as a read-only backup (D4)."""
        with self._wlock:
            done = self.con.execute(
                "SELECT value FROM meta WHERE key='facts_migrated'").fetchone()
            if done:
                return {"status": "already_migrated", "migrated": 0}
        with self._write_txn():
            done = self.con.execute(
                "SELECT value FROM meta WHERE key='facts_migrated'").fetchone()
            if done:
                return {"status": "already_migrated", "migrated": 0}
            # Su archivi nuovi la tabella legacy non esiste proprio: non e' un
            # errore, e' il caso normale da v3 in poi.
            if not self.con.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='facts'"
            ).fetchone():
                self.con.execute(
                    "INSERT OR REPLACE INTO meta (key, value) "
                    "VALUES ('facts_migrated', 'n/a: nessuna tabella legacy')")
                self._commit()
                return {"status": "no_legacy_table", "migrated": 0}
            n = 0
            rows = self.con.execute(
                "SELECT * FROM facts ORDER BY id ASC").fetchall()
            for f in rows:
                ent = self.resolve_entity(f["subject"], agent=f["agent"],
                                          source_episode_id=f["source_episode_id"])
                relation = re.sub(r"\W+", "_", f["predicate"].strip().upper()).strip("_")
                # Lo slot va risolto anche qui: senza, i fatti migrati dall'archivio
                # legacy nascono senza slot e non superano mai un valore successivo,
                # che e' esattamente la patologia che gli slot devono curare.
                slot, _ = resolve_slot(relation, self.con)
                aspect = relation_aspect(relation, slot)
                # created_at = valid_from: e' il limite A14 documentato, la
                # tabella legacy non registrava quando il fatto era stato appreso.
                self.con.execute(
                    "INSERT INTO edges (source_id, relation, slot, aspect, target_id, "
                    "value, fact, confidence, valid_at, invalid_at, created_at, expired_at, "
                    "agent, source_episode_id, pinned, provenance_kind) "
                    "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,'migrated')",
                    (ent["id"], relation, slot, aspect, None, f["object"],
                     f"{f['subject']} {f['predicate']}: {f['object']}",
                     f["confidence"], f["valid_from"], f["valid_to"],
                     f["valid_from"], f["valid_to"], f["agent"],
                     f["source_episode_id"], f["pinned"]))
                n += 1
            self.con.execute(
                "INSERT OR REPLACE INTO meta (key, value) VALUES ('facts_migrated', ?)",
                (str(time.time()),))
            self._commit()
            return {"status": "migrated", "migrated": n}
