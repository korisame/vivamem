-- VivaMem 3.1 - migrazione 005: aspetto delle relazioni
--
-- Problema misurato: 29 gruppi di "contraddizioni" su 94 edge, ma la maggior
-- parte non erano contraddizioni. L'esclusivita' su (soggetto, slot) trattava
-- come conflitto otto edge di 'Home Automation Hub' che parlavano di
-- otto sottosistemi diversi (bridge Zigbee, bridge Matter, bridge Alexa, dataset
-- Thread, stanze). Chiuderne sette avrebbe cancellato informazione vera.
--
-- L'aspetto e' il qualificatore della relazione: cosa distingue questo fatto
-- dagli altri dello stesso slot sullo stesso soggetto. Aspetto vuoto significa
-- "lo stato della cosa in se'", e allora due valori diversi sono davvero in
-- conflitto e il piu' recente vince.
--
-- Chiave di esclusivita': (source_id, slot, aspect).

ALTER TABLE edges ADD COLUMN aspect TEXT NOT NULL DEFAULT '';

DROP INDEX IF EXISTS idx_edges_slot;
CREATE INDEX IF NOT EXISTS idx_edges_slot ON edges(source_id, slot, aspect, invalid_at);
