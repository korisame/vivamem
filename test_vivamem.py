"""Test end-to-end: simula il flusso multi-agente resale."""
import os, tempfile, time

tmp = tempfile.mkdtemp()
os.environ["VIVAMEM_DB"] = f"{tmp}/memory.db"
os.environ["VIVAMEM_STATE"] = f"{tmp}/STATE.md"

from core import VivaMem

m = VivaMem(os.environ["VIVAMEM_DB"], os.environ["VIVAMEM_STATE"])

# 1. OpenClaw archivia conversazioni raw
e1 = m.remember("Acquirente Bob su marketplace offre 800 EUR per prodotto-42, chiede spedizione",
                agent="openclaw", kind="message", tags=["marketplace", "prodotto-42"], importance=0.7)
e2 = m.remember("Bob rilancia: 850 EUR con ritiro a mano a Bologna sabato",
                agent="openclaw", kind="message", tags=["marketplace", "prodotto-42"], importance=0.8)
e3 = m.remember("Decisione: accettare 850 EUR ritiro a mano, mai sotto 830",
                agent="owner", kind="decision", tags=["prodotto-42"], importance=0.95)

# 2. Fatti temporali con supersede
r1 = m.assert_fact("prodotto-42 listing", "prezzo trattato", "800 EUR", agent="openclaw", source_episode_id=e1)
r2 = m.assert_fact("prodotto-42 listing", "prezzo trattato", "850 EUR", agent="openclaw", source_episode_id=e2)
assert r2["superseded"] == "800 EUR", "supersede fallito"

# 3. Lezione condivisa
m.add_lesson("Acquirenti marketplace che insistono su pagamento anomalo: alta probabilita' scam", agent="openclaw")

# 4. Cowork (altro agente) recupera contesto
res = m.recall("prodotto prezzo Bob", k=3)
assert res and "850" in res[0].content or any("850" in r.content for r in res), "recall fallito"

# 5. Storia dei fatti preservata
hist = m.get_facts("prodotto-42", include_history=True)
assert len(hist) == 2, f"storia fatti: attesi 2, trovati {len(hist)}"
active = m.get_facts("prodotto-42")
assert len(active) == 1 and active[0]["object"] == "850 EUR"

# 6. Sleep cycle + STATE.md
for _ in range(4):
    m.recall("iPhone 16 Pro listing")
out = m.consolidate()
state = open(os.environ["VIVAMEM_STATE"]).read()
assert "850 EUR" in state and "Lezioni" in state and "ep:" in state

print("TUTTI I TEST PASSATI")
print(f"STATE.md: {out['state_bytes']} byte | fatti classificati: {out['facts_ranked']}")
print("-" * 60)
print(state)
