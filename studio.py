"""
studio.py - VivaMem Studio local web dashboard and JSON API (VivaMem v4.0).

Serves an offline single-page workspace at http://127.0.0.1:8765/ui alongside
the MCP server without changing Bearer authentication on /mcp.

Security invariants:
- Listens only on 127.0.0.1 (enforced by local_http_service.py + Host check).
- /ui serves only the empty application shell; all memory data comes from /api/*.
- /api/* requires either Authorization: Bearer <token> or a short-lived
  HttpOnly + SameSite=Strict session cookie obtained via POST /api/auth/login.
- Cookie-authenticated mutating requests (POST/PUT/PATCH/DELETE) require
  X-Requested-With: VivaMemStudio and same-origin headers.
- Every response carries CSP, X-Frame-Options: DENY, X-Content-Type-Options:
  nosniff, and no-store cache headers on API endpoints.
"""

from __future__ import annotations

import json
import math
import os
import secrets
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any, Callable, Optional
from urllib.parse import unquote, urlsplit

from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, RedirectResponse, Response
from starlette.routing import Route

from core import redact as _redact
import briefs as _briefs
import lessons_evo as _lessons_evo
import radar as _radar

SESSION_COOKIE = "vivamem_studio_session"
SESSION_TTL_SECONDS = 86400
MAX_SESSIONS = 32
DEFAULT_PORT = 8765
MAX_BODY_BYTES = 1024 * 1024  # 1 MiB
LOGIN_RATE_LIMIT_MAX = 10
LOGIN_RATE_LIMIT_WINDOW_S = 60.0
CSRF_HEADER = "x-requested-with"
CSRF_VALUE = "VivaMemStudio"
STUDIO_HTML_PATH = Path(__file__).resolve().parent / "studio_ui.html"
STUDIO_JS_PATH = Path(__file__).resolve().parent / "studio_ui.js"


class _BodyTooLarge(Exception):
    pass


def _configured_port(port: Optional[int] = None) -> int:
    if port is not None:
        return int(port)
    raw = os.environ.get("VIVAMEM_HTTP_PORT", "").strip()
    if raw:
        try:
            p = int(raw)
            if 1 <= p <= 65535:
                return p
        except ValueError:
            pass
    return DEFAULT_PORT

STUDIO_FAVICON_SVG = """<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 64 64" fill="none">
  <rect width="64" height="64" rx="14" fill="#141312"/>
  <rect x="2" y="2" width="60" height="60" rx="12" stroke="#D99B52" stroke-opacity="0.35" stroke-width="2"/>
  <circle cx="32" cy="32" r="20" stroke="#D99B52" stroke-width="2.5" stroke-dasharray="84 22" stroke-linecap="round"/>
  <circle cx="32" cy="32" r="11.5" stroke="#5CA8A6" stroke-width="2" stroke-dasharray="48 16" stroke-linecap="round"/>
  <path d="M32 16 L44 38 L20 38 Z" stroke="#F4EFEA" stroke-width="2" stroke-linejoin="round"/>
  <circle cx="32" cy="32" r="3" fill="#D99B52"/>
</svg>
"""

_CSP_HEADER = (
    "default-src 'self'; "
    "script-src 'self'; "
    "style-src 'self' 'unsafe-inline'; "
    "img-src 'self' data:; "
    "connect-src 'self'; "
    "object-src 'none'; "
    "base-uri 'none'; "
    "frame-ancestors 'none'"
)


def _sec_headers(resp: Response, no_store: bool = False) -> Response:
    resp.headers["Content-Security-Policy"] = _CSP_HEADER
    resp.headers["X-Content-Type-Options"] = "nosniff"
    resp.headers["X-Frame-Options"] = "DENY"
    resp.headers["Referrer-Policy"] = "no-referrer"
    if no_store:
        resp.headers["Cache-Control"] = "no-store"
    return resp


def _is_local_host(host_header: str, port: Optional[int] = None) -> bool:
    if not host_header or not host_header.strip():
        return False
    expected_port = _configured_port(port)
    h = host_header.strip().lower()
    if h.startswith("[::1]"):
        rest = h[5:]
        if not rest:
            return expected_port == 80
        if rest.startswith(":") and rest[1:].isdigit():
            return rest[1:] == str(expected_port)
        return False
    name, sep, port_str = h.partition(":")
    if name not in ("127.0.0.1", "localhost"):
        return False
    if not sep:
        return expected_port == 80
    if not port_str.isdigit():
        return False
    return port_str == str(expected_port)


def _is_local_origin(origin_header: str, port: Optional[int] = None) -> bool:
    if not origin_header or not origin_header.strip():
        return False
    expected_port = _configured_port(port)
    try:
        parsed = urlsplit(origin_header.strip())
        parsed_port = parsed.port
    except ValueError:
        return False
    if parsed.scheme.lower() != "http":
        return False
    if parsed.username is not None or parsed.password is not None:
        return False
    if parsed.path != "" or parsed.query != "" or parsed.fragment != "":
        return False
    host = (parsed.hostname or "").lower()
    if host not in ("127.0.0.1", "localhost", "::1"):
        return False
    effective_port = 80 if parsed_port is None else parsed_port
    return effective_port == expected_port


def _has_table(con: sqlite3.Connection, name: str) -> bool:
    try:
        return bool(con.execute(
            "SELECT COUNT(*) FROM sqlite_master WHERE type IN ('table','view') AND name=?",
            (name,),
        ).fetchone()[0])
    except Exception:
        return False


def _parse_ts(val: Optional[str], end_of_day: bool = True) -> Optional[float]:
    s = (val or "").strip()
    if not s:
        return None
    try:
        return float(s)
    except ValueError:
        pass
    try:
        t = time.mktime(time.strptime(s[:10], "%Y-%m-%d"))
        return t + (86399.0 if end_of_day else 0.0)
    except ValueError:
        return None


def _fmt_ts(ts: Optional[float]) -> Optional[str]:
    if ts is None:
        return None
    try:
        return time.strftime("%Y-%m-%d %H:%M", time.localtime(float(ts)))
    except Exception:
        return None


def _safe_embed_info(mem) -> dict[str, Any]:
    try:
        import embed as _embed
        st = _embed.status()
        curated = int(mem.con.execute(
            "SELECT COUNT(*) FROM episodes WHERE tier='curated'"
        ).fetchone()[0])
        indexed = (
            int(mem.con.execute(
                "SELECT COUNT(DISTINCT episode_id) FROM episode_chunk_meta"
            ).fetchone()[0])
            if _has_table(mem.con, "episode_chunk_meta") else 0
        )
        raw_reason = getattr(mem, "_semantic_reason", None) or st.get("reason")
        safe_reason = _redact(str(raw_reason))[0][:180] if raw_reason else None
        raw_sock = st.get("socket") or os.environ.get("VIVAMEM_EMBED_SOCKET", "")
        return {
            "enabled": bool(mem.semantic_enabled()),
            "reason": safe_reason,
            "backend": st.get("backend") or "none",
            "socket": Path(raw_sock).name if raw_sock else "",
            "daemon_alive": (st.get("backend") == "rust-daemon" and bool(st.get("available"))),
            "indexed": indexed,
            "pending": max(0, curated - indexed),
            "model": st.get("model") or "",
        }
    except Exception as e:
        return {"enabled": False, "error": f"{type(e).__name__}: status unavailable"}


class _LoginRateLimiter:
    def __init__(
        self,
        max_attempts: int = LOGIN_RATE_LIMIT_MAX,
        window_s: float = LOGIN_RATE_LIMIT_WINDOW_S,
    ):
        self.max_attempts = max_attempts
        self.window_s = window_s
        self._lock = threading.Lock()
        self._hits: dict[str, list[float]] = {}

    def allow(self, key: str) -> bool:
        now = time.monotonic()
        cutoff = now - self.window_s
        with self._lock:
            if len(self._hits) > 128:
                stale_keys = [
                    k for k, ts_list in self._hits.items()
                    if not ts_list or ts_list[-1] < cutoff
                ]
                for k in stale_keys:
                    self._hits.pop(k, None)
                while len(self._hits) > 128:
                    oldest_k = min(
                        self._hits.items(),
                        key=lambda kv: kv[1][-1] if kv[1] else 0.0,
                    )[0]
                    self._hits.pop(oldest_k, None)
            bucket = [t for t in self._hits.get(key, ()) if t >= cutoff]
            if len(bucket) >= self.max_attempts:
                self._hits[key] = bucket
                return False
            bucket.append(now)
            self._hits[key] = bucket
            return True


class _SessionStore:
    def __init__(self, token: str, max_sessions: int = MAX_SESSIONS):
        self._token = token
        self._max_sessions = max(1, int(max_sessions))
        self._lock = threading.Lock()
        self._sessions: dict[str, float] = {}

    def verify_token(self, supplied: str) -> bool:
        if not supplied or not self._token:
            return False
        return secrets.compare_digest(supplied.encode("utf-8"), self._token.encode("utf-8"))

    def create(self) -> str:
        sid = secrets.token_urlsafe(32)
        now = time.time()
        with self._lock:
            self._prune_locked(now)
            while len(self._sessions) >= self._max_sessions:
                oldest_sid = min(self._sessions.items(), key=lambda kv: kv[1])[0]
                self._sessions.pop(oldest_sid, None)
            self._sessions[sid] = now + SESSION_TTL_SECONDS
        return sid

    def valid_cookie(self, sid: str) -> bool:
        if not sid:
            return False
        now = time.time()
        with self._lock:
            exp = self._sessions.get(sid)
            if exp is None:
                return False
            if exp < now:
                self._sessions.pop(sid, None)
                return False
            return True

    def revoke(self, sid: str) -> None:
        if not sid:
            return
        with self._lock:
            self._sessions.pop(sid, None)

    def _prune_locked(self, now: float) -> None:
        dead = [k for k, exp in self._sessions.items() if exp < now]
        for k in dead:
            self._sessions.pop(k, None)


class StudioAuthMiddleware:
    """Authenticates /api/* with Bearer token or HttpOnly session cookie."""

    _PUBLIC_EXACT = frozenset({
        "/", "/ui", "/ui/", "/ui/favicon.svg", "/ui/studio_ui.js",
        "/api/auth/login", "/api/auth/logout", "/api/auth/session",
    })

    def __init__(
        self,
        app,
        sessions: _SessionStore,
        port: Optional[int] = None,
        max_body_bytes: int = MAX_BODY_BYTES,
    ):
        self.app = app
        self.sessions = sessions
        self.port = _configured_port(port)
        self.max_body_bytes = max_body_bytes

    async def __call__(self, scope, receive, send):
        stype = scope["type"]
        if stype == "websocket":
            await send({"type": "websocket.close", "code": 1008, "reason": "WebSocket not allowed"})
            return
        if stype != "http":
            await self.app(scope, receive, send)
            return

        headers = {k.lower(): v for k, v in scope.get("headers", [])}
        host = headers.get(b"host", b"").decode("latin-1", "ignore")
        if not _is_local_host(host, port=self.port):
            resp = _sec_headers(JSONResponse({"error": "Forbidden host"}, status_code=403), no_store=True)
            await resp(scope, receive, send)
            return

        raw_cl = headers.get(b"content-length")
        if raw_cl is not None:
            try:
                content_length = int(raw_cl.decode("ascii").strip())
                if content_length < 0:
                    raise ValueError("negative")
            except (UnicodeDecodeError, ValueError):
                resp = _sec_headers(JSONResponse({"error": "Invalid Content-Length"}, status_code=400), no_store=True)
                await resp(scope, receive, send)
                return
            if content_length > self.max_body_bytes:
                resp = _sec_headers(JSONResponse({"error": "Request body too large"}, status_code=413), no_store=True)
                await resp(scope, receive, send)
                return

        method = (scope.get("method") or "GET").upper()
        path = scope.get("path") or "/"
        origin = headers.get(b"origin", b"").decode("latin-1", "ignore").strip()
        sec_fetch_site = headers.get(b"sec-fetch-site", b"").decode("latin-1", "ignore").strip().lower()
        csrf = headers.get(CSRF_HEADER.encode("ascii"), b"").decode("latin-1", "ignore").strip()
        has_csrf = csrf.lower() == CSRF_VALUE.lower()

        if method in ("POST", "PUT", "PATCH", "DELETE"):
            if sec_fetch_site and sec_fetch_site not in ("same-origin", "none"):
                resp = _sec_headers(JSONResponse({"error": "Forbidden cross-site request"}, status_code=403), no_store=True)
                await resp(scope, receive, send)
                return
            if origin and not _is_local_origin(origin, port=self.port):
                resp = _sec_headers(JSONResponse({"error": "Forbidden origin"}, status_code=403), no_store=True)
                await resp(scope, receive, send)
                return
            if path == "/api/auth/logout" and not (origin or has_csrf):
                resp = _sec_headers(
                    JSONResponse({"error": "Missing Origin or X-Requested-With CSRF header"}, status_code=403),
                    no_store=True,
                )
                await resp(scope, receive, send)
                return

        auth_mode = self._check_auth(headers)
        scope["studio_auth"] = auth_mode

        if path not in self._PUBLIC_EXACT:
            if not auth_mode:
                resp = _sec_headers(
                    JSONResponse({"error": "Authentication required"}, status_code=401),
                    no_store=True,
                )
                await resp(scope, receive, send)
                return
            if auth_mode == "cookie" and method in ("POST", "PUT", "PATCH", "DELETE"):
                if not has_csrf:
                    resp = _sec_headers(
                        JSONResponse({"error": "Missing X-Requested-With CSRF header"}, status_code=403),
                        no_store=True,
                    )
                    await resp(scope, receive, send)
                    return

        received_bytes = 0

        async def capped_receive():
            nonlocal received_bytes
            message = await receive()
            if message.get("type") == "http.request":
                body = message.get("body", b"") or b""
                received_bytes += len(body)
                if received_bytes > self.max_body_bytes:
                    raise _BodyTooLarge()
            return message

        started = False

        async def tracked_send(message):
            nonlocal started
            if message.get("type") == "http.response.start":
                started = True
            await send(message)

        try:
            await self.app(scope, capped_receive, tracked_send)
        except _BodyTooLarge:
            if not started:
                resp = _sec_headers(
                    JSONResponse({"error": "Request body too large"}, status_code=413),
                    no_store=True,
                )
                await resp(scope, receive, send)

    def _check_auth(self, headers: dict[bytes, bytes]) -> str:
        raw_auth = headers.get(b"authorization", b"").decode("latin-1", "ignore")
        scheme, _, supplied = raw_auth.partition(" ")
        if scheme.lower() == "bearer" and self.sessions.verify_token(supplied.strip()):
            return "bearer"
        raw_cookie = headers.get(b"cookie", b"").decode("latin-1", "ignore")
        for part in raw_cookie.split(";"):
            k, _, v = part.strip().partition("=")
            if k.strip() == SESSION_COOKIE and self.sessions.valid_cookie(v.strip()):
                return "cookie"
        return ""


def _read_cookie(request: Request, name: str) -> str:
    return (request.cookies.get(name) or "").strip()


async def _json_body(request: Request) -> dict[str, Any]:
    chunks: list[bytes] = []
    total = 0
    async for chunk in request.stream():
        if not chunk:
            continue
        total += len(chunk)
        if total > MAX_BODY_BYTES:
            raise _BodyTooLarge()
        chunks.append(chunk)
    if not chunks:
        return {}
    try:
        data = json.loads(b"".join(chunks))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _ok(payload: dict[str, Any], status_code: int = 200) -> JSONResponse:
    return _sec_headers(JSONResponse(payload, status_code=status_code), no_store=True)


def _err(msg: str, status_code: int = 400) -> JSONResponse:
    return _ok({"error": msg}, status_code=status_code)


def _edge_dict(r: sqlite3.Row | dict[str, Any]) -> dict[str, Any]:
    d = dict(r)
    d["valid_at_iso"] = _fmt_ts(d.get("valid_at"))
    d["created_at_iso"] = _fmt_ts(d.get("created_at"))
    d["valid_until_iso"] = _fmt_ts(d.get("valid_until"))
    d["invalid_at_iso"] = _fmt_ts(d.get("invalid_at"))
    d["expired_at_iso"] = _fmt_ts(d.get("expired_at"))
    return d


def _xray_branches(branches: dict[str, int]) -> dict[str, Any]:
    rrf_k = 30.0
    contrib: dict[str, float] = {}
    for b in ("lexical", "recency", "entity", "semantic"):
        rank = branches.get(b)
        if rank:
            contrib[b] = round(1.0 / (rrf_k + max(0, int(rank) - 1)), 5)
        else:
            contrib[b] = 0.0
    tot = sum(contrib.values()) or 1.0
    shares = {b: round((v / tot) * 100.0, 1) for b, v in contrib.items()}
    return {"ranks": dict(branches), "contrib": contrib, "shares": shares}


def build_studio_app(
    mem_getter: Callable[[], Any],
    token: str,
    port: Optional[int] = None,
) -> Starlette:
    """Build standalone Starlette ASGI app for VivaMem Studio."""
    sessions = _SessionStore(token)
    login_limiter = _LoginRateLimiter()
    expected_port = _configured_port(port)

    async def _handle_body_too_large(_request: Request, _exc: _BodyTooLarge) -> Response:
        return _err("Request body too large", status_code=413)

    async def index_redirect(_request: Request) -> Response:
        return _sec_headers(RedirectResponse("/ui", status_code=307))

    async def ui_shell(_request: Request) -> Response:
        if not STUDIO_HTML_PATH.exists():
            return _sec_headers(Response("studio_ui.html not found", status_code=404))
        html = STUDIO_HTML_PATH.read_text(encoding="utf-8")
        return _sec_headers(Response(html, media_type="text/html; charset=utf-8"))

    async def ui_js(_request: Request) -> Response:
        if not STUDIO_JS_PATH.exists():
            return _sec_headers(Response("studio_ui.js not found", status_code=404))
        js = STUDIO_JS_PATH.read_text(encoding="utf-8")
        return _sec_headers(Response(js, media_type="application/javascript; charset=utf-8"))

    async def ui_favicon(_request: Request) -> Response:
        return _sec_headers(Response(STUDIO_FAVICON_SVG, media_type="image/svg+xml"))

    async def auth_session(request: Request) -> Response:
        return _ok({"authenticated": bool(request.scope.get("studio_auth"))})

    async def auth_login(request: Request) -> Response:
        client_key = request.client.host if request.client and request.client.host else "local"
        if not login_limiter.allow(client_key):
            resp = _err("Too many login attempts", status_code=429)
            resp.headers["Retry-After"] = str(int(LOGIN_RATE_LIMIT_WINDOW_S))
            return resp
        body = await _json_body(request)
        supplied = str(body.get("token") or "").strip()
        if not sessions.verify_token(supplied):
            return _err("Invalid access token", status_code=401)
        sid = sessions.create()
        resp = _ok({"ok": True})
        resp.set_cookie(
            SESSION_COOKIE,
            sid,
            max_age=SESSION_TTL_SECONDS,
            httponly=True,
            samesite="strict",
            path="/",
        )
        return resp

    async def auth_logout(request: Request) -> Response:
        sid = _read_cookie(request, SESSION_COOKIE)
        if sid:
            sessions.revoke(sid)
        resp = _ok({"ok": True})
        resp.delete_cookie(SESSION_COOKIE, path="/")
        return resp

    async def api_overview(_request: Request) -> Response:
        mem = mem_getter()
        with mem._wlock:
            con = mem.con
            stats = mem.stats()
            health = mem.health(brief=True)
            rad = _radar.list_radar(mem, include_closed=False, limit=30)

            prop_cnt = (
                int(con.execute("SELECT COUNT(*) FROM fact_proposals WHERE status='pending'").fetchone()[0])
                if _has_table(con, "fact_proposals") else 0
            )
            lmerge_cnt = (
                int(con.execute("SELECT COUNT(*) FROM lesson_merges WHERE status='pending'").fetchone()[0])
                if _has_table(con, "lesson_merges") else 0
            )
            cand_cnt = int(con.execute(
                "SELECT COUNT(*) FROM lessons WHERE active=1 AND retired_at IS NULL AND candidate=1"
            ).fetchone()[0])
            stale_cnt = len(_lessons_evo.stale_lessons(mem, limit=100))

            distill_stats = {"noise_skipped": 0, "distilled": 0, "total": 0}
            if _has_table(con, "bulk_distill_log"):
                for row in con.execute("SELECT status, COUNT(*) c FROM bulk_distill_log GROUP BY status"):
                    c = int(row["c"])
                    distill_stats["total"] += c
                    if row["status"] == "skipped_noise":
                        distill_stats["noise_skipped"] += c
                    elif row["status"] == "distilled":
                        distill_stats["distilled"] += c

            briefs_cnt = (
                int(con.execute("SELECT COUNT(*) FROM entity_briefs").fetchone()[0])
                if _has_table(con, "entity_briefs") else 0
            )

            recent_eps = []
            for r in con.execute(
                "SELECT id, ts, agent, kind, tier, importance, session_id, source_kind, trust, content "
                "FROM episodes WHERE tier='curated' ORDER BY id DESC LIMIT 14"
            ).fetchall():
                txt = " ".join((r["content"] or "").split())
                recent_eps.append({
                    "id": int(r["id"]),
                    "ts": float(r["ts"]),
                    "ts_iso": _fmt_ts(r["ts"]),
                    "agent": r["agent"],
                    "kind": r["kind"],
                    "importance": round(float(r["importance"] or 0.5), 2),
                    "session_id": r["session_id"],
                    "source_kind": r["source_kind"],
                    "trust": r["trust"],
                    "preview": txt[:180] + ("..." if len(txt) > 180 else ""),
                })

            recall_logs = []
            avg_ms = 0.0
            if _has_table(con, "recall_log"):
                rows = con.execute(
                    "SELECT id, ts, agent, query, k, n_results, latency_ms, branches "
                    "FROM recall_log ORDER BY id DESC LIMIT 15"
                ).fetchall()
                for r in rows:
                    br = {}
                    try:
                        br = json.loads(r["branches"] or "{}")
                    except Exception:
                        br = {}
                    recall_logs.append({
                        "id": int(r["id"]),
                        "ts": float(r["ts"]),
                        "ts_iso": _fmt_ts(r["ts"]),
                        "caller": r["agent"],
                        "query": r["query"],
                        "k": int(r["k"] or 0),
                        "hits": int(r["n_results"] or 0),
                        "ms": round(float(r["latency_ms"] or 0.0), 1),
                        "mode": br.get("mode", ""),
                        "filtered_total": br.get("filtered_total", 0),
                    })
                agg = con.execute(
                    "SELECT AVG(latency_ms) FROM (SELECT latency_ms FROM recall_log ORDER BY id DESC LIMIT 50)"
                ).fetchone()[0]
                if agg is not None:
                    avg_ms = round(float(agg), 2)

            return _ok({
                "stats": stats,
                "health": health,
                "radar_counts": rad["counts"],
                "curation_counts": {
                    "fact_proposals": prop_cnt,
                    "entity_merges": int(stats.get("pending_merges", 0) or 0),
                    "lesson_merges": lmerge_cnt,
                    "lesson_candidates": cand_cnt,
                    "stale_lessons": stale_cnt,
                    "total": prop_cnt + int(stats.get("pending_merges", 0) or 0) + lmerge_cnt + cand_cnt,
                },
                "briefs_cached": briefs_cnt,
                "distill": distill_stats,
                "embed": _safe_embed_info(mem),
                "recent_episodes": recent_eps,
                "recall_telemetry": {"avg_ms": avg_ms, "recent": recall_logs},
            })

    async def api_recall(request: Request) -> Response:
        mem = mem_getter()
        qp = request.query_params
        q = (qp.get("q") or "").strip()
        if not q:
            return _ok({
                "query": "", "confidence": "bassa", "coverage": 0.0,
                "ms": 0.0, "results": [], "facts": [], "lessons": [], "brief": None,
            })
        try:
            k = max(1, min(40, int(qp.get("k") or 12)))
        except ValueError:
            k = 12
        agent = (qp.get("agent") or "").strip() or None
        kind = (qp.get("kind") or "").strip() or None
        tier = (qp.get("tier") or "curated").strip() or "curated"
        if tier not in ("curated", "bulk"):
            tier = "curated"
        since_days: Optional[float] = None
        if (qp.get("since_days") or "").strip():
            try:
                since_days = max(0.01, float(qp.get("since_days") or 0))
            except ValueError:
                since_days = None

        t0 = time.monotonic()
        res, conf, cov = mem.recall_with_confidence(
            q, k=k, agent=agent, kind=kind, since_days=since_days,
            tier=tier, with_context=False, log=False,
        )
        facts = mem.recall_facts(q, limit=6) if tier == "curated" else []
        lessons = mem.recall_lessons(q, agent=agent, limit=5) if tier == "curated" else []

        brief = None
        with mem._wlock:
            hits_ent = mem._entities_in_text(q)
            if hits_ent:
                first_eid = next(iter(hits_ent))
                brief = _briefs.get_entity_brief(mem, str(first_eid))

        ms = round((time.monotonic() - t0) * 1000, 2)
        rows = []
        for r in res:
            txt = " ".join((r.content or "").split())
            rows.append({
                "id": r.id,
                "ts": r.ts,
                "ts_iso": _fmt_ts(r.ts),
                "agent": r.agent,
                "kind": r.kind,
                "score": r.score,
                "coverage": r.coverage,
                "est_tokens": r.est_tokens,
                "session_id": r.session_id,
                "source_kind": r.source_kind,
                "trust": r.trust,
                "tags": r.tags,
                "preview": txt[:420] + ("..." if len(txt) > 420 else ""),
                "total_chars": len(r.content or ""),
                "xray": _xray_branches(r.branches),
            })

        return _ok({
            "query": q,
            "confidence": conf,
            "coverage": cov,
            "ms": ms,
            "results": rows,
            "facts": facts,
            "lessons": lessons,
            "brief": brief,
        })

    async def api_auto_recall_preview(request: Request) -> Response:
        mem = mem_getter()
        body = await _json_body(request)
        prompt = str(body.get("prompt") or "")
        agent = str(body.get("agent") or "").strip() or None
        try:
            max_chars = max(200, min(3000, int(body.get("max_chars") or 1100)))
        except ValueError:
            max_chars = 1100
        res = mem.auto_recall(prompt, agent=agent, max_chars=max_chars)
        return _ok(res)

    async def api_episode(request: Request) -> Response:
        mem = mem_getter()
        try:
            eid = int(request.path_params["eid"])
        except Exception:
            return _err("Invalid episode id", 400)
        ep = mem.get_episode(eid)
        if not ep:
            return _err(f"Episode {eid} not found", 404)
        ep = dict(ep)
        ep["ts_iso"] = _fmt_ts(ep.get("ts"))
        tl = mem.episode_timeline(eid, before=3, after=3)
        with mem._wlock:
            edges = [
                _edge_dict(r) for r in mem.con.execute(
                    "SELECT e.*, s.name AS source_name, t.name AS target_name "
                    "FROM edges e JOIN entities s ON s.id=e.source_id "
                    "LEFT JOIN entities t ON t.id=e.target_id "
                    "WHERE e.source_episode_id=? ORDER BY e.id ASC LIMIT 40",
                    (eid,),
                ).fetchall()
            ]
        return _ok({"episode": ep, "timeline": tl, "edges": edges})

    async def api_timeline(request: Request) -> Response:
        mem = mem_getter()
        qp = request.query_params
        valid_at = _parse_ts(qp.get("valid_at"), end_of_day=True)
        known_at = _parse_ts(qp.get("known_at"), end_of_day=True)
        entity_q = (qp.get("entity") or "").strip()
        try:
            limit = max(10, min(400, int(qp.get("limit") or 150)))
        except ValueError:
            limit = 150

        import graph as _g
        with mem._wlock:
            con = mem.con
            tf_slice, tp_slice = _g.active_edge_sql(as_of_valid=valid_at, as_of_known=known_at, alias="e")
            tf_now, tp_now = _g.active_edge_sql(alias="e")

            ent_sql = ""
            ent_params: list[Any] = []
            if entity_q:
                like = f"%{entity_q}%"
                ent_sql = " AND (s.name LIKE ? OR t.name LIKE ? OR e.fact LIKE ?)"
                ent_params = [like, like, like]

            slice_rows = con.execute(
                f"SELECT e.*, s.name AS source_name, t.name AS target_name "
                f"FROM edges e JOIN entities s ON s.id=e.source_id "
                f"LEFT JOIN entities t ON t.id=e.target_id "
                f"WHERE {tf_slice}{ent_sql} "
                f"ORDER BY e.state_rank DESC, e.valid_at DESC, e.id DESC LIMIT ?",
                tp_slice + ent_params + [limit],
            ).fetchall()

            slice_ids = {
                int(r[0]) for r in con.execute(
                    f"SELECT e.id FROM edges e JOIN entities s ON s.id=e.source_id "
                    f"LEFT JOIN entities t ON t.id=e.target_id WHERE {tf_slice}{ent_sql}",
                    tp_slice + ent_params,
                )
            }
            now_ids = {
                int(r[0]) for r in con.execute(
                    f"SELECT e.id FROM edges e JOIN entities s ON s.id=e.source_id "
                    f"LEFT JOIN entities t ON t.id=e.target_id WHERE {tf_now}{ent_sql}",
                    tp_now + ent_params,
                )
            }

            added_ids = sorted(now_ids - slice_ids, reverse=True)[:15]
            closed_ids = sorted(slice_ids - now_ids, reverse=True)[:15]

            def _fetch_ids(ids_list: list[int]) -> list[dict[str, Any]]:
                if not ids_list:
                    return []
                ph = ",".join("?" * len(ids_list))
                return [
                    _edge_dict(r) for r in con.execute(
                        f"SELECT e.*, s.name AS source_name, t.name AS target_name "
                        f"FROM edges e JOIN entities s ON s.id=e.source_id "
                        f"LEFT JOIN entities t ON t.id=e.target_id "
                        f"WHERE e.id IN ({ph}) ORDER BY e.id DESC",
                        ids_list,
                    ).fetchall()
                ]

            bounds = con.execute(
                "SELECT MIN(valid_at), MAX(valid_at), MIN(created_at), MAX(created_at) FROM edges"
            ).fetchone()
            ep_bounds = con.execute("SELECT MIN(ts), MAX(ts) FROM episodes").fetchone()

            min_candidates = [x for x in (bounds[0], bounds[2], ep_bounds[0]) if x is not None]
            max_candidates = [x for x in (bounds[1], bounds[3], ep_bounds[1], time.time()) if x is not None]
            min_ts = float(min(min_candidates)) if min_candidates else time.time() - 30 * 86400
            max_ts = float(max(max_candidates)) if max_candidates else time.time()

            return _ok({
                "valid_at": valid_at,
                "known_at": known_at,
                "valid_at_iso": _fmt_ts(valid_at) or "now",
                "known_at_iso": _fmt_ts(known_at) or "now",
                "summary": {
                    "snapshot_count": len(slice_ids),
                    "current_count": len(now_ids),
                    "added_since": len(now_ids - slice_ids),
                    "closed_since": len(slice_ids - now_ids),
                },
                "bounds": {
                    "min_ts": min_ts,
                    "max_ts": max_ts,
                    "min_date": time.strftime("%Y-%m-%d", time.localtime(min_ts)),
                    "max_date": time.strftime("%Y-%m-%d", time.localtime(max_ts)),
                },
                "facts": [_edge_dict(r) for r in slice_rows],
                "added_since_facts": _fetch_ids(added_ids),
                "closed_since_facts": _fetch_ids(closed_ids),
            })

    async def api_graph(request: Request) -> Response:
        mem = mem_getter()
        qp = request.query_params
        q = (qp.get("q") or "").strip()
        valid_at = _parse_ts(qp.get("valid_at"), end_of_day=True)
        known_at = _parse_ts(qp.get("known_at"), end_of_day=True)
        try:
            hops = max(1, min(3, int(qp.get("hops") or 2)))
        except ValueError:
            hops = 2
        try:
            limit = max(10, min(160, int(qp.get("limit") or 65)))
        except ValueError:
            limit = 65

        import graph as _g
        with mem._wlock:
            con = mem.con
            act, actp = _g.active_edge_sql(as_of_valid=valid_at, as_of_known=known_at, alias="e")
            top_entities = [
                {
                    "id": int(r["id"]),
                    "name": r["name"],
                    "type": r["type"],
                    "degree": int(r["deg"]),
                }
                for r in con.execute(
                    f"SELECT en.id, en.name, en.type, COUNT(e.id) AS deg "
                    f"FROM entities en "
                    f"JOIN edges e ON (e.source_id=en.id OR e.target_id=en.id) AND {act} "
                    f"WHERE en.merged_into IS NULL "
                    f"GROUP BY en.id ORDER BY deg DESC, en.id ASC LIMIT 100",
                    actp,
                ).fetchall()
            ]

            center_entity = None
            if q:
                if q.isdigit():
                    center_entity = mem.graph.get_entity(int(q), include_edges=False)
                if not center_entity:
                    center_entity = mem.graph.get_entity(q, include_edges=False)
                if not center_entity:
                    row = con.execute(
                        "SELECT id FROM entities WHERE merged_into IS NULL AND name LIKE ? "
                        "ORDER BY LENGTH(name) ASC LIMIT 1",
                        (f"%{q}%",),
                    ).fetchone()
                    if row:
                        center_entity = mem.graph.get_entity(int(row["id"]), include_edges=False)

            if center_entity:
                hood = mem.graph.neighborhood(
                    center_entity["id"], hops=hops, at_time=valid_at,
                    known_at=known_at, limit=limit,
                )
                raw_nodes = hood["entities"]
                raw_edges = hood["edges"]
            else:
                # Focus on the densest active entity-to-entity neighborhood or top active nodes.
                rel_nodes = con.execute(
                    f"SELECT en.id, en.name, en.type, en.summary, COUNT(e.id) AS rdeg "
                    f"FROM entities en "
                    f"JOIN edges e ON (e.source_id=en.id OR e.target_id=en.id) "
                    f"AND e.target_id IS NOT NULL AND {act} "
                    f"WHERE en.merged_into IS NULL "
                    f"GROUP BY en.id ORDER BY rdeg DESC, en.id ASC LIMIT ?",
                    actp + [limit],
                ).fetchall()
                if rel_nodes:
                    raw_nodes = [
                        {"id": int(r["id"]), "name": r["name"], "type": r["type"],
                         "summary": r["summary"], "depth": 0}
                        for r in rel_nodes
                    ]
                else:
                    raw_nodes = [
                        {"id": int(e["id"]), "name": e["name"], "type": e["type"],
                         "summary": None, "depth": 0}
                        for e in top_entities[:limit]
                    ]
                node_ids = [int(n["id"]) for n in raw_nodes]
                raw_edges = []
                if node_ids:
                    ph = ",".join("?" * len(node_ids))
                    raw_edges = [
                        dict(r) for r in con.execute(
                            f"SELECT e.*, s.name AS source_name, t.name AS target_name "
                            f"FROM edges e JOIN entities s ON s.id=e.source_id "
                            f"LEFT JOIN entities t ON t.id=e.target_id "
                            f"WHERE e.source_id IN ({ph}) AND e.target_id IN ({ph}) AND {act} "
                            f"ORDER BY e.id ASC",
                            node_ids + node_ids + actp,
                        ).fetchall()
                    ]

            # Build node metrics cleanly (canonicalize merged edge endpoints in display).
            merge_map = dict(con.execute(
                "SELECT id, merged_into FROM entities WHERE merged_into IS NOT NULL"
            ).fetchall())

            def canon(x: int) -> int:
                seen = set()
                cur = int(x)
                while cur in merge_map and cur not in seen:
                    seen.add(cur)
                    cur = int(merge_map[cur])
                return cur

            node_id_set = {int(n["id"]) for n in raw_nodes}
            deg_map: dict[int, int] = {nid: 0 for nid in node_id_set}
            fact_counts: dict[int, int] = {nid: 0 for nid in node_id_set}
            if node_id_set:
                ph = ",".join("?" * len(node_id_set))
                ids_list = sorted(node_id_set)
                for r in con.execute(
                    f"SELECT e.source_id, COUNT(*) c FROM edges e "
                    f"WHERE e.source_id IN ({ph}) AND {act} GROUP BY e.source_id",
                    ids_list + actp,
                ):
                    sid = canon(r[0])
                    if sid in fact_counts:
                        fact_counts[sid] += int(r[1])

            links = []
            seen_link_keys = set()
            for e in raw_edges:
                tid = e.get("target_id")
                if tid is None:
                    continue
                s = canon(e["source_id"])
                t = canon(tid)
                if s not in node_id_set or t not in node_id_set:
                    continue
                key = (s, t, e["relation"], int(e["id"]))
                if key in seen_link_keys:
                    continue
                seen_link_keys.add(key)
                deg_map[s] = deg_map.get(s, 0) + 1
                deg_map[t] = deg_map.get(t, 0) + 1
                links.append({
                    "id": int(e["id"]),
                    "source": s,
                    "target": t,
                    "relation": e["relation"],
                    "slot": e.get("slot"),
                    "confidence": float(e.get("confidence") or 0.7),
                    "source_episode_id": e.get("source_episode_id"),
                })

            nodes = [
                {
                    "id": int(n["id"]),
                    "name": n["name"],
                    "type": n.get("type") or "entity",
                    "depth": int(n.get("depth") or 0),
                    "degree": deg_map.get(int(n["id"]), 0),
                    "fact_count": fact_counts.get(int(n["id"]), 0),
                }
                for n in raw_nodes
            ]

            center_brief = None
            if center_entity:
                center_brief = _briefs.get_entity_brief(mem, str(center_entity["id"]))
            elif nodes:
                center_brief = _briefs.get_entity_brief(mem, str(nodes[0]["id"]))

            return _ok({
                "center": center_entity["id"] if center_entity else (nodes[0]["id"] if nodes else None),
                "nodes": nodes,
                "links": links,
                "top_entities": top_entities,
                "center_brief": center_brief,
            })

    async def api_brief(request: Request) -> Response:
        mem = mem_getter()
        raw_ent = unquote(str(request.path_params["entity"])).strip()
        target = raw_ent
        with mem._wlock:
            brief = _briefs.get_entity_brief(mem, target)
            if not brief:
                return _err(f"Entity brief not found for '{raw_ent}'", 404)
            ent = mem.graph.get_entity(brief["entity_id"], include_edges=True)
            scalar_facts = []
            rel_edges = []
            for e in (ent or {}).get("edges", []):
                row = _edge_dict(e)
                if row.get("target_id") is not None:
                    rel_edges.append(row)
                else:
                    scalar_facts.append(row)
            loops = []
            if _has_table(mem.con, "open_loops"):
                loops = [
                    dict(r) for r in mem.con.execute(
                        "SELECT id, title, kind, due_at, status, source_episode_id "
                        "FROM open_loops WHERE LOWER(entity_name)=LOWER(?) AND status='open' "
                        "ORDER BY due_at IS NULL, due_at ASC LIMIT 12",
                        (brief["name"],),
                    ).fetchall()
                ]
            return _ok({
                "brief": brief,
                "entity": {"id": brief["entity_id"], "name": brief["name"], "type": brief["type"]},
                "scalar_facts": scalar_facts[:25],
                "relations": rel_edges[:25],
                "open_loops": loops,
            })

    async def api_curation(_request: Request) -> Response:
        mem = mem_getter()
        with mem._wlock:
            con = mem.con
            candidates = _lessons_evo.score_candidates(mem, limit=80)
            for c in candidates:
                c["ts_iso"] = _fmt_ts(c.get("ts"))

            stale = _lessons_evo.stale_lessons(mem, limit=40)

            lesson_merges = []
            if _has_table(con, "lesson_merges"):
                rows = con.execute(
                    "SELECT * FROM lesson_merges WHERE status='pending' ORDER BY similarity DESC, id DESC LIMIT 40"
                ).fetchall()
                for r in rows:
                    d = dict(r)
                    d["created_at_iso"] = _fmt_ts(d.get("created_at"))
                    surv = con.execute(
                        "SELECT id, scope, lesson, used_count, shown_count FROM lessons WHERE id=?",
                        (d["survivor_id"],),
                    ).fetchone()
                    mids = [int(x) for x in json.loads(d.get("merged_ids") or "[]")]
                    merged_rows = []
                    if mids:
                        ph = ",".join("?" * len(mids))
                        merged_rows = [
                            dict(mr) for mr in con.execute(
                                f"SELECT id, scope, lesson, used_count, shown_count FROM lessons WHERE id IN ({ph})",
                                mids,
                            ).fetchall()
                        ]
                    d["survivor"] = dict(surv) if surv else None
                    d["merged_lessons"] = merged_rows
                    lesson_merges.append(d)

            fact_proposals = []
            if _has_table(con, "fact_proposals"):
                import graph as _g
                act, actp = _g.active_edge_sql(alias="e")
                for r in con.execute(
                    "SELECT * FROM fact_proposals WHERE status='pending' ORDER BY id DESC LIMIT 50"
                ).fetchall():
                    d = dict(r)
                    d["created_at_iso"] = _fmt_ts(d.get("created_at"))
                    # Find current active claim on matching entity + relation/slot for comparison.
                    existing = None
                    if d.get("conflicts_edge_id"):
                        ex = con.execute(
                            "SELECT e.id, e.relation, e.value, e.fact, e.confidence, e.provenance_kind, e.valid_at "
                            "FROM edges e WHERE e.id=?",
                            (int(d["conflicts_edge_id"]),),
                        ).fetchone()
                        if ex:
                            existing = _edge_dict(ex)
                    if not existing:
                        ent_hit = mem.graph.resolve_entity(d["source"], create=False)
                        if ent_hit:
                            slot_name, _ = _g.resolve_slot(d["relation"], con=con)
                            if slot_name:
                                ex = con.execute(
                                    f"SELECT e.id, e.relation, e.value, e.fact, e.confidence, e.provenance_kind, e.valid_at "
                                    f"FROM edges e WHERE e.source_id=? AND e.slot=? AND {act} "
                                    f"ORDER BY e.id DESC LIMIT 1",
                                    [ent_hit["id"], slot_name] + actp,
                                ).fetchone()
                                if ex:
                                    existing = _edge_dict(ex)
                    d["existing_fact"] = existing
                    fact_proposals.append(d)

            entity_merges = mem.graph.pending_merges(limit=40)
            for em in entity_merges:
                a_info = mem.graph.get_entity(em["a"], include_edges=True) or {}
                b_info = mem.graph.get_entity(em["b"], include_edges=True) or {}
                em["type_a"] = a_info.get("type", "")
                em["type_b"] = b_info.get("type", "")
                em["edges_a"] = len(a_info.get("edges", []))
                em["edges_b"] = len(b_info.get("edges", []))

            return _ok({
                "candidates": candidates,
                "lesson_merges": lesson_merges,
                "fact_proposals": fact_proposals,
                "entity_merges": entity_merges,
                "stale_lessons": stale,
            })

    async def api_resolve_candidate(request: Request) -> Response:
        mem = mem_getter()
        try:
            lid = int(request.path_params["lid"])
        except Exception:
            return _err("Invalid lesson id", 400)
        body = await _json_body(request)
        decision = str(body.get("decision") or "").strip().lower()
        agent = str(body.get("agent") or "studio").strip() or "studio"
        reason = str(body.get("reason") or "").strip()
        if decision == "promote":
            res = mem.promote_lesson(lid, reason or "Promoted from VivaMem Studio", agent)
        elif decision == "retire":
            why = reason or "Retired from VivaMem Studio"
            with mem.write():
                res = mem.retire_lesson(lid, why)
                if "error" not in res:
                    mem.remember(
                        f"[LEZIONE RITIRATA L{lid}] {why}",
                        agent=agent, kind="decision",
                        tags=["lezione-ritirata"], importance=0.6,
                    )
        else:
            return _err("decision must be promote | retire", 400)
        return _ok(res, status_code=400 if "error" in res else 200)

    async def api_resolve_lesson_merge(request: Request) -> Response:
        mem = mem_getter()
        try:
            mid = int(request.path_params["mid"])
        except Exception:
            return _err("Invalid lesson merge id", 400)
        body = await _json_body(request)
        decision = str(body.get("decision") or "").strip().lower()
        agent = str(body.get("agent") or "studio").strip() or "studio"
        reason = str(body.get("reason") or "").strip()
        res = _lessons_evo.resolve_lesson_merge(mem, mid, decision, agent=agent, reason=reason)
        return _ok(res, status_code=400 if "error" in res else 200)

    async def api_resolve_fact_proposal(request: Request) -> Response:
        mem = mem_getter()
        try:
            pid = int(request.path_params["pid"])
        except Exception:
            return _err("Invalid proposal id", 400)
        body = await _json_body(request)
        decision = str(body.get("decision") or "").strip().lower()
        agent = str(body.get("agent") or "studio").strip() or "studio"
        reason = str(body.get("reason") or "").strip()
        res = mem.resolve_proposal(pid, decision, agent=agent, reason=reason)
        return _ok(res, status_code=400 if "error" in res else 200)

    async def api_resolve_entity_merge(request: Request) -> Response:
        mem = mem_getter()
        try:
            qid = int(request.path_params["qid"])
        except Exception:
            return _err("Invalid entity merge id", 400)
        body = await _json_body(request)
        decision = str(body.get("decision") or "").strip().lower()
        res = mem.graph.judge_merge(qid, decision=decision)
        return _ok(res, status_code=400 if "error" in res else 200)

    async def api_radar(request: Request) -> Response:
        mem = mem_getter()
        inc = (request.query_params.get("include_closed") or "").strip() in ("1", "true", "yes")
        try:
            limit = max(10, min(250, int(request.query_params.get("limit") or 120)))
        except ValueError:
            limit = 120
        with mem._wlock:
            return _ok(_radar.list_radar(mem, include_closed=inc, limit=limit))

    async def api_radar_scan(_request: Request) -> Response:
        mem = mem_getter()
        scan = _radar.scan_open_loops(mem)
        rad = _radar.list_radar(mem, include_closed=False, limit=120)
        return _ok({"scan": scan, "radar": rad})

    async def api_radar_close(request: Request) -> Response:
        mem = mem_getter()
        try:
            lid = int(request.path_params["lid"])
        except Exception:
            return _err("Invalid loop id", 400)
        body = await _json_body(request)
        status = str(body.get("status") or "done").strip().lower()
        reason = str(body.get("reason") or "").strip()
        agent = str(body.get("agent") or "studio").strip() or "studio"
        res = _radar.close_loop(mem, lid, status=status, reason=reason, agent=agent)
        return _ok(res, status_code=400 if "error" in res else 200)

    routes = [
        Route("/", index_redirect, methods=["GET"]),
        Route("/ui", ui_shell, methods=["GET"]),
        Route("/ui/", ui_shell, methods=["GET"]),
        Route("/ui/favicon.svg", ui_favicon, methods=["GET"]),
        Route("/ui/studio_ui.js", ui_js, methods=["GET"]),
        Route("/api/auth/session", auth_session, methods=["GET"]),
        Route("/api/auth/login", auth_login, methods=["POST"]),
        Route("/api/auth/logout", auth_logout, methods=["POST"]),
        Route("/api/overview", api_overview, methods=["GET"]),
        Route("/api/recall", api_recall, methods=["GET"]),
        Route("/api/auto-recall/preview", api_auto_recall_preview, methods=["POST"]),
        Route("/api/episodes/{eid:int}", api_episode, methods=["GET"]),
        Route("/api/timeline", api_timeline, methods=["GET"]),
        Route("/api/graph", api_graph, methods=["GET"]),
        Route("/api/briefs/{entity:path}", api_brief, methods=["GET"]),
        Route("/api/curation", api_curation, methods=["GET"]),
        Route("/api/curation/lesson-candidate/{lid:int}", api_resolve_candidate, methods=["POST"]),
        Route("/api/curation/lesson-merge/{mid:int}", api_resolve_lesson_merge, methods=["POST"]),
        Route("/api/curation/fact-proposal/{pid:int}", api_resolve_fact_proposal, methods=["POST"]),
        Route("/api/curation/entity-merge/{qid:int}", api_resolve_entity_merge, methods=["POST"]),
        Route("/api/radar", api_radar, methods=["GET"]),
        Route("/api/radar/scan", api_radar_scan, methods=["POST"]),
        Route("/api/radar/{lid:int}/close", api_radar_close, methods=["POST"]),
    ]
    app = Starlette(routes=routes, exception_handlers={_BodyTooLarge: _handle_body_too_large})
    app.add_middleware(StudioAuthMiddleware, sessions=sessions, port=expected_port)
    return app


class StudioASGIGateway:
    """ASGI dispatcher routing /ui and /api/* to Studio, /mcp* to MCP."""

    def __init__(self, mcp_asgi_app, studio_app: Starlette):
        self.mcp_app = mcp_asgi_app
        self.studio_app = studio_app

    async def __call__(self, scope, receive, send):
        stype = scope["type"]
        if stype == "websocket":
            await send({"type": "websocket.close", "code": 1008, "reason": "WebSocket not allowed"})
            return
        if stype != "http":
            await self.mcp_app(scope, receive, send)
            return
        path = scope.get("path") or "/"
        if (
            path == "/"
            or path == "/ui"
            or path.startswith("/ui/")
            or path.startswith("/api/")
        ):
            await self.studio_app(scope, receive, send)
            return
        await self.mcp_app(scope, receive, send)


def build_studio_gateway(
    mcp_asgi_app,
    mem_getter: Callable[[], Any],
    token: str,
    port: Optional[int] = None,
) -> StudioASGIGateway:
    """Attach VivaMem Studio alongside an authenticated MCP ASGI app."""
    studio_app = build_studio_app(mem_getter=mem_getter, token=token, port=port)
    return StudioASGIGateway(mcp_asgi_app=mcp_asgi_app, studio_app=studio_app)
