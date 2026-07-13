"""Test end-to-end: simulate the multi-agent demo flow."""
import os, tempfile, time

tmp = tempfile.mkdtemp()
os.environ["VIVAMEM_DB"] = f"{tmp}/memory.db"
os.environ["VIVAMEM_STATE"] = f"{tmp}/STATE.md"

from core import VivaMem

m = VivaMem(os.environ["VIVAMEM_DB"], os.environ["VIVAMEM_STATE"])

# 1. agent-a archives raw conversations
e1 = m.remember("Buyer Bob in inbox offers 800 EUR for product-42, asks about shipping",
                agent="agent-a", kind="message", tags=["inbox", "product-42"], importance=0.7)
e2 = m.remember("Bob raises to 850 EUR with hand pickup in Berlin on Saturday",
                agent="agent-a", kind="message", tags=["inbox", "product-42"], importance=0.8)
e3 = m.remember("Decision: accept 850 EUR hand pickup, never below 830",
                agent="agent-c", kind="decision", tags=["product-42"], importance=0.95)

# 2. Fatti temporali con supersede
r1 = m.assert_fact("product-42 listing", "quoted price", "800 EUR", agent="agent-a", source_episode_id=e1)
r2 = m.assert_fact("product-42 listing", "quoted price", "850 EUR", agent="agent-a", source_episode_id=e2)
assert r2["superseded"] == "800 EUR", "supersede fallito"

# 3. Lezione condivisa
m.add_lesson("Buyers pushing an unusual off-platform payment are higher fraud risk", agent="agent-a")

# 4. agent-b (another agent) retrieves context
res = m.recall("product Bob 850", k=3)
assert res and "850" in res[0].content or any("850" in r.content for r in res), "recall fallito"

# 5. Storia dei fatti preservata
hist = m.get_facts("product-42", include_history=True)
assert len(hist) == 2, f"storia fatti: attesi 2, trovati {len(hist)}"
active = m.get_facts("product-42")
assert len(active) == 1 and active[0]["object"] == "850 EUR"

# 6. Sleep cycle + STATE.md
for _ in range(4):
    m.recall("product-42 listing")
out = m.consolidate()
state = open(os.environ["VIVAMEM_STATE"]).read()
assert "850 EUR" in state and "Lezioni" in state and "ep:" in state

print("TUTTI I TEST PASSATI")
print(f"STATE.md: {out['state_bytes']} byte | fatti promossi: {out['facts_promoted']}")
print("-" * 60)
print(state)
