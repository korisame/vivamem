-- VivaMem 3.0 - migrazione 003: vocabolario iniziale degli slot
--
-- Problema che risolve: 382 relazioni distinte su 509 edge, 336 usate una sola
-- volta. L'esclusivita' e' su (source_id, relation) letterale, quindi la
-- supersessione non scatta quasi mai e la bi-temporalita' resta decorazione.
-- Lo slot e' cio' su cui si applica l'esclusivita'; la relation resta come
-- etichetta di visualizzazione.
--
-- slot=NULL e' un esito legittimo e frequente: l'edge esiste, non partecipa
-- alla supersessione, e la relazione finisce in relation_queue.

INSERT OR IGNORE INTO relation_slots (slot, label, multi, volatile, half_life_d, description) VALUES
 ('STATE',         'stato',            0, 1, 30,   'stato corrente di un progetto, ordine, dispositivo, installazione'),
 ('VERSION',       'versione',         0, 1, 90,   'versione, release, build, commit installato'),
 ('OWNER',         'responsabile',     0, 0, NULL, 'chi possiede o gestisce la cosa'),
 ('CONTACT',       'contatto',         1, 0, NULL, 'telefono, email, handle, canale di contatto'),
 ('PRICE',         'prezzo',           0, 0, NULL, 'prezzo, tariffa, costo, quotazione'),
 ('LOCATION',      'luogo',            0, 0, NULL, 'sede, indirizzo, paese, stanza, posizione fisica'),
 ('ROUTING',       'instradamento',    0, 0, NULL, 'a chi va indirizzata una richiesta o un cliente'),
 ('POLICY',        'regola',           1, 0, NULL, 'regola vincolante, policy, divieto, requisito'),
 ('DEADLINE',      'scadenza',         0, 1, 14,   'data limite, scadenza, finestra temporale'),
 ('IDENTIFIER',    'identificativo',   1, 0, NULL, 'SKU, id ordine, partita IVA, codice fiscale, targa'),
 ('URL',           'indirizzo web',    1, 0, NULL, 'url, dominio, endpoint, path di file'),
 ('ROLE',          'ruolo',            0, 0, NULL, 'ruolo di una persona o di un sistema'),
 ('CREDENTIAL_REF','riferimento credenziale', 1, 0, NULL, 'DOVE stanno le credenziali, mai il valore'),
 ('QUANTITY',      'quantita',         0, 1, 30,   'peso, stock, conteggio, misura'),
 ('RELATION',      'collegamento',     1, 0, NULL, 'legame fra due entita (target_id valorizzato)'),
 ('NOTE',          'nota',             1, 0, NULL, 'valvola di sfogo non esclusiva: tutto cio che non ha slot');

-- Alias di partenza: coprono le relazioni realmente presenti nell'archivio.
-- source='seed' distingue queste dalle mappature imparate o decise a mano.
INSERT OR IGNORE INTO relation_aliases (alias_norm, slot, source) VALUES
 ('stato','STATE','seed'), ('status','STATE','seed'), ('state','STATE','seed'),
 ('stato attuale','STATE','seed'), ('stato corrente','STATE','seed'),
 ('current','STATE','seed'), ('stato implementazione','STATE','seed'),
 ('stato installazione','STATE','seed'), ('stato accesso','STATE','seed'),
 ('delivery status','STATE','seed'), ('stato consegna','STATE','seed'),
 ('stato home assistant','STATE','seed'), ('situazione','STATE','seed'),
 ('versione','VERSION','seed'), ('version','VERSION','seed'),
 ('release','VERSION','seed'), ('build','VERSION','seed'),
 ('commit','VERSION','seed'), ('commit installato','VERSION','seed'),
 ('owner','OWNER','seed'), ('responsabile','OWNER','seed'),
 ('gestito da','OWNER','seed'), ('proprietario','OWNER','seed'),
 ('contatto','CONTACT','seed'), ('contact','CONTACT','seed'),
 ('manager contact','CONTACT','seed'), ('telefono','CONTACT','seed'),
 ('email','CONTACT','seed'), ('whatsapp','CONTACT','seed'),
 ('instagram','CONTACT','seed'), ('handle','CONTACT','seed'),
 ('prezzo','PRICE','seed'), ('price','PRICE','seed'),
 ('costo','PRICE','seed'), ('tariffa','PRICE','seed'),
 ('shopify product price eur','PRICE','seed'), ('prezzo eur','PRICE','seed'),
 ('luogo','LOCATION','seed'), ('location','LOCATION','seed'),
 ('sede','LOCATION','seed'), ('indirizzo','LOCATION','seed'),
 ('paese','LOCATION','seed'), ('country','LOCATION','seed'),
 ('routing','ROUTING','seed'), ('instradamento','ROUTING','seed'),
 ('gestione commerciale','ROUTING','seed'), ('assegnato a','ROUTING','seed'),
 ('policy','POLICY','seed'), ('regola','POLICY','seed'),
 ('access policy','POLICY','seed'), ('policy qualita','POLICY','seed'),
 ('vincolo','POLICY','seed'), ('divieto','POLICY','seed'),
 ('scadenza','DEADLINE','seed'), ('deadline','DEADLINE','seed'),
 ('entro','DEADLINE','seed'), ('data limite','DEADLINE','seed'),
 ('identificativo','IDENTIFIER','seed'), ('identifier','IDENTIFIER','seed'),
 ('sku','IDENTIFIER','seed'), ('codice fiscale','IDENTIFIER','seed'),
 ('partita iva','IDENTIFIER','seed'), ('id ordine','IDENTIFIER','seed'),
 ('url','URL','seed'), ('link','URL','seed'), ('dominio','URL','seed'),
 ('endpoint','URL','seed'), ('path','URL','seed'), ('repo','URL','seed'),
 ('ruolo','ROLE','seed'), ('role','ROLE','seed'),
 ('inventario','QUANTITY','seed'), ('quantita','QUANTITY','seed'),
 ('peso','QUANTITY','seed'), ('stock','QUANTITY','seed'),
 ('current members','RELATION','seed'), ('membri','RELATION','seed'),
 ('purpose','NOTE','seed'), ('scopo','NOTE','seed'), ('nota','NOTE','seed');

-- Scope canonici delle lezioni: 41 scope distinti oggi, di cui ~92 lezioni
-- irraggiungibili perche' il match e' per uguaglianza esatta col nome agente.
INSERT OR IGNORE INTO scopes (scope_norm, canonical, kind) VALUES
 ('global', 'global', 'global'),
 ('claude-code', 'claude-code', 'agent'),
 ('codex', 'codex', 'agent'),
 ('hermes', 'hermes', 'agent'),
 ('openclaw', 'openclaw', 'agent'),
 ('worker-bot', 'worker-bot', 'agent'),
 ('sleep-cycle', 'sleep-cycle', 'agent');
