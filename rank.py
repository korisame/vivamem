"""
rank.py - un solo ranker per tutto VivaMem (v3).

Prima esistevano due ranker incoerenti e nessuno dei due funzionava:

  core.recall sommava un bm25 grezzo NON normalizzato (misurato fra 4,6 e 24,6
  a seconda della query) a bonus in [0,1] con pesi 2.0 e 1.5. Lo stesso peso
  valeva il 40 per cento del punteggio in una query e il 6 per cento in
  un'altra. Peggio: il pool era `ORDER BY rank LIMIT max(k*4, 20)` su 3.872
  episodi con una query OR pura che ne matchava 2.064, quindi recency e
  importanza potevano solo permutare venti documenti gia' scelti dal lessico.
  Un episodio recente e importante fuori dalla top-20 BM25 era irraggiungibile.

  compiler._items_recall faceva RRF su tre ORDINAMENTI DELLO STESSO POOL BM25,
  quindi non fondeva niente: senza liste indipendenti nessun ramo puo'
  introdurre un documento che il lessico non aveva gia' trovato.

Qui c'e' una sola funzione di fusione, Reciprocal Rank Fusion pesata, e le
liste candidate arrivano da rami DAVVERO indipendenti. RRF normalizza per
RANGO, quindi il problema delle scale eterogenee sparisce per costruzione:
e' esattamente il motivo per cui RRF esiste.
"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass, field
from typing import Any, Callable, Iterable, Optional

# k basso = piu' peso alla testa di ogni lista. Il 60 canonico viene da pool di
# migliaia di documenti; qui le liste sono da 100-300 e con k=60 lo scarto fra
# primo e ultimo era 1/60 contro 1/99, cioe' quasi nessuna discriminazione.
RRF_K_DEFAULT = 30


@dataclass
class Candidate:
    id: int
    row: Any
    score: float = 0.0
    branches: dict = field(default_factory=dict)


def fuse(lists: dict[str, list], weights: dict[str, float] | None = None,
         k: int = RRF_K_DEFAULT, key: Callable[[Any], int] = None
         ) -> list[Candidate]:
    """Reciprocal Rank Fusion pesata.

    lists   : {nome_ramo: [righe gia' ordinate, migliore per prima]}
    weights : {nome_ramo: peso}, default 1.0
    key     : come estrarre l'id da una riga (default: row['id'])

    Ogni riga contribuisce weight / (k + posizione). Un documento trovato da
    piu' rami sale; un documento trovato da un ramo solo, ma in testa, resta
    competitivo. Nessuna scala da normalizzare a mano.
    """
    key = key or (lambda r: r["id"])
    weights = weights or {}
    acc: dict[int, Candidate] = {}
    for branch, rows in lists.items():
        w = weights.get(branch, 1.0)
        if w <= 0:
            continue
        for pos, row in enumerate(rows):
            rid = key(row)
            c = acc.get(rid)
            if c is None:
                c = acc[rid] = Candidate(id=rid, row=row)
            contrib = w / (k + pos)
            c.score += contrib
            c.branches[branch] = pos + 1
    return sorted(acc.values(), key=lambda c: (-c.score, -c.id))


# ------------------------------------------------------------ query FTS

# Stop-list italiana e inglese. La precedente aveva 27 voci, con 'a' duplicato,
# e le mancavano del, della, nel, come, non, quando, sono: parole che in una
# domanda in italiano ci sono quasi sempre e che allargavano il match a caso.
_STOP = {
    "il", "lo", "la", "i", "gli", "le", "un", "uno", "una", "del", "dello",
    "della", "dei", "degli", "delle", "al", "allo", "alla", "ai", "agli",
    "alle", "dal", "dalla", "nel", "nello", "nella", "nei", "negli", "nelle",
    "sul", "sulla", "col", "di", "a", "da", "in", "con", "su", "per", "tra",
    "fra", "e", "ed", "o", "od", "ma", "che", "chi", "cui", "come", "quando",
    "dove", "perche", "quale", "quali", "quanto", "non", "piu", "meno",
    "molto", "poco", "anche", "ancora", "gia", "sempre", "mai", "ora",
    "sono", "sei", "siamo", "siete", "essere", "stato", "stata", "ho", "hai",
    "ha", "abbiamo", "hanno", "avere", "mi", "ti", "si", "ci", "vi", "ne",
    "lui", "lei", "noi", "voi", "loro", "io", "tu", "suo", "sua", "mio",
    "mia", "questo", "questa", "quello", "quella", "se", "quindi", "poi",
    "the", "a", "an", "of", "to", "and", "or", "is", "are", "was", "were",
    "be", "been", "for", "on", "at", "in", "with", "by", "from", "this",
    "that", "it", "as", "can", "do", "does", "did", "have", "has", "had",
}

# Token da NON scartare anche se corti: numeri, unita', sigle.
_KEEP_SHORT = re.compile(r"^[0-9]+[a-z]*$|^[a-z]{1,2}[0-9]+$")


def tokens(text: str) -> list[str]:
    """Tokenizza per FTS5. A differenza della versione precedente NON scarta i
    token di un carattere quando sono numeri o unita': prima il '5' di '5 GHz'
    spariva, e con lui l'unico termine discriminante della query."""
    out = []
    for t in re.findall(r"\w+", (text or "").lower()):
        if t in _STOP:
            continue
        if len(t) > 1 or _KEEP_SHORT.match(t):
            out.append(t)
    return out[:16]


# Desinenze italiane e inglesi piu' frequenti, dalla piu' lunga alla piu' corta.
# Non e' Snowball ed e' voluto: serve solo a trovare il PREFISSO comune fra
# 'comprare' e 'compriamo', non ad analizzare la lingua.
_SUFFIXES = (
    "azioni", "azione", "amento", "amenti", "issimo", "issima",
    "iamo", "ando", "endo", "anno", "ente", "enti", "zione", "ioni",
    "are", "ere", "ire", "ato", "ata", "ati", "ate", "uto", "uta",
    "ito", "ita", "iti", "ite", "oso", "osa", "osi", "ose",
    "ing", "ed", "es", "er", "ly",
    "o", "a", "i", "e",
)
_STEM_MIN = 4      # sotto questa lunghezza non si tronca
_PREFIX_MIN = 5    # sotto questa lunghezza il token va cercato esatto


def stem(token: str) -> str:
    """Prefisso stabile di un token. 'comprare'/'compriamo' -> 'compr',
    'privato'/'privati' -> 'privat'.

    Serve perche' il retrieval era puramente lessicale e senza stemmer: la
    domanda 'posso comprare oro da un privato' non trovava l'episodio 'non
    compriamo oro da privati', che e' una delle regole sempre attive dell'utente.
    In italiano singolare, plurale e coniugazioni non si incontravano mai.
    """
    t = token
    for suf in _SUFFIXES:
        if len(t) - len(suf) >= _STEM_MIN and t.endswith(suf):
            return t[: -len(suf)]
    return t


def fts_query(text: str, mode: str = "and") -> str:
    """Costruisce una query FTS5 sicura da input libero.

    mode='and': congiunzione, precisione alta, e' il default.
    mode='or' : disgiunzione, usata SOLO come fallback quando l'AND rende
                troppo pochi risultati. Prima era sempre OR: una query di sei
                parole matchava 2.064 episodi su 3.872 e il ranking lavorava
                su rumore.

    I token abbastanza lunghi diventano ricerche per PREFISSO sullo stem, cosi'
    la morfologia italiana smette di essere un muro. Nessun reindex necessario:
    FTS5 risolve i prefissi sull'indice esistente.
    """
    ts = tokens(text)
    if not ts:
        return '""'
    terms = []
    for t in ts:
        s = stem(t)
        terms.append(f'"{s}"*' if len(t) >= _PREFIX_MIN and len(s) >= _STEM_MIN
                     else f'"{t}"')
    joiner = " AND " if mode == "and" else " OR "
    return joiner.join(terms)


_IDF_CACHE: dict[tuple[int, str, str], tuple[tuple[int, int], int, dict[str, int]]] = {}


def idf_profile(con, terms: list[str], table: str = "episodes_fts") -> float:
    """IDF medio dei termini della query, 0..1 normalizzato grossolanamente.

    Serve alla pesatura adattiva: se la query contiene termini RARI (uno SKU,
    un id ordine, un nome proprio) il ramo lessicale merita piu' peso; se sono
    tutti termini comuni, contano di piu' recency ed entita'. E' la stessa idea
    della pesatura IDF-per-query di vstash, calcolata sull'indice che gia' c'e'.
    """
    if not terms:
        return 0.5
    cache_slot: tuple[int, str, str] | None = None
    cache_key: tuple[int, int] | None = None
    df_cache: dict[str, int] | None = None
    total = None
    try:
        dv = con.execute("PRAGMA data_version").fetchone()[0]
        db_file = str(con.execute("PRAGMA database_list").fetchone()[2] or "")
        cache_slot = (id(con), db_file, table)
        cache_key = (int(con.total_changes), int(dv))
        entry = _IDF_CACHE.get(cache_slot)
        if entry is not None and entry[0] == cache_key:
            total, df_cache = entry[1], entry[2]
    except Exception:
        cache_slot = None
        cache_key = None

    if total is None:
        total = con.execute(f"SELECT COUNT(*) FROM {table}_docsize").fetchone()[0] or 1
        df_cache = {}
        if cache_slot is not None and cache_key is not None:
            if len(_IDF_CACHE) >= 16:
                _IDF_CACHE.clear()
            _IDF_CACHE[cache_slot] = (cache_key, total, df_cache)

    vals = []
    for t in terms:
        if df_cache is not None and t in df_cache:
            n = df_cache[t]
        else:
            try:
                n = con.execute(
                    f"SELECT COUNT(*) FROM {table} WHERE {table} MATCH ?",
                    (f'"{t}"',)).fetchone()[0]
            except Exception:
                continue
            if df_cache is not None and len(df_cache) < 2048:
                df_cache[t] = n
        vals.append(math.log((total + 1) / (n + 1)))
    if not vals:
        return 0.5
    avg = sum(vals) / len(vals)
    return max(0.0, min(1.0, avg / math.log(total + 1)))


def coverage(text: str, query_tokens: list[str]) -> float:
    """Frazione dei termini della query effettivamente presenti nel documento.

    Serve a dire al modello QUANTO e' sostenuto un risultato, invece di
    servirgli cinque righe con la stessa aria di certezza. Su una domanda la
    cui risposta non e' mai stata scritta, BM25 restituisce comunque cinque
    documenti: senza questo numero, il modello non ha modo di accorgersene.
    Il confronto e' sugli stem, quindi 'privati' copre 'privato'."""
    if not query_tokens:
        return 0.0
    low = " " + " ".join(re.findall(r"\w+", (text or "").lower())) + " "
    hit = 0
    for t in query_tokens:
        s = stem(t)
        if len(t) >= _PREFIX_MIN and len(s) >= _STEM_MIN:
            if re.search(r"\b" + re.escape(s), low):
                hit += 1
        elif f" {t} " in low:
            hit += 1
    return round(hit / len(query_tokens), 3)


def adaptive_weights(idf: float) -> dict[str, float]:
    """Da IDF medio a pesi dei rami.

    idf alto (termini rari)  -> il lessico sa gia' la risposta: 0.65/0.15/0.20
    idf basso (termini comuni) -> il lessico non discrimina: 0.35/0.35/0.30
    """
    lex = 0.35 + 0.30 * idf
    rec = 0.35 - 0.20 * idf
    ent = 1.0 - lex - rec
    return {"lexical": round(lex, 3), "recency": round(rec, 3),
            "entity": round(ent, 3)}
