"""Ad-hoc: misura costo aggiunto vs risparmio token di VivaMem. Non e' un test."""
import time, re
from pathlib import Path
from core import VivaMem
from compiler import count_tokens as T

m = VivaMem()
sa = m.generate_state(agent='claude-code')
st_tok = T(sa)
srv = Path(__file__).parent.joinpath('server.py').read_text()
tool_text = "\n".join(re.findall(r'(@mcp\.tool.*?)(?=@mcp\.tool|\Z)', srv, re.DOTALL))
mcp_tok = T(tool_text)
sk = 0
for s in ['memory-write', 'context-compile', 'sleep-cycle', 'graph-query']:
    p = Path.home() / f'.claude/skills/vivamem-{s}/SKILL.md'
    if p.exists():
        d = [l for l in p.read_text().split('---')[1].splitlines()
             if l.startswith('description:')]
        sk += T(d[0]) if d else 0

day0 = m.con.execute("SELECT MIN(ts) FROM episodes").fetchone()[0]
days = max(1, (time.time() - day0) / 86400)
neps = m.con.execute("SELECT COUNT(*) FROM episodes").fetchone()[0]
tot = sum(T(r[0]) for r in m.con.execute("SELECT content FROM episodes"))
d = m.con.execute("SELECT COUNT(*), COALESCE(SUM(LENGTH(content)),0) "
                  "FROM episodes WHERE tags LIKE '%session-dump%'").fetchone()
sessions_seen = m.con.execute(
    "SELECT COUNT(DISTINCT substr(content,1,60)) FROM episodes "
    "WHERE tags LIKE '%session-dump%'").fetchone()[0]

print("ADDED_STATE", st_tok)
print("ADDED_MCP", mcp_tok)
print("ADDED_SKILL", sk)
print("ADDED_FIXED_PER_SESSION", st_tok + mcp_tok + sk)
print("DAYS", round(days, 1))
print("EPISODES", neps)
print("ARCHIVED_TOK", tot)
print("DUMPS_N", d[0])
print("DUMPS_CHARS", d[1])
print("SESSIONS_DUMPED", sessions_seen)
rl = Path.home() / '.vivamem/router.log'
print("ROUTER_LOG", "yes" if rl.exists() else "no")
