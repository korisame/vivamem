#!/usr/bin/env python3
"""Authenticated per-user HTTP entrypoint; uses VivaMem's native MCP app."""

from __future__ import annotations

import logging
import os
import secrets

# launchd executes the named interpreter directly so Background Items identifies
# this project component. -E ignores inherited Python configuration; replace the
# remaining environment before importing the MCP/runtime application packages.
if __name__ == "__main__":
    import pwd
    _pw = pwd.getpwuid(os.getuid())
    env_clean = {
        "HOME": _pw.pw_dir, "USER": _pw.pw_name, "LOGNAME": _pw.pw_name,
        "PATH": "/usr/bin:/bin:/usr/sbin:/sbin", "LANG": "en_US.UTF-8",
        "VIVAMEM_NAMESPACE": "codex",
    }
    _embed_sock = os.path.join(_pw.pw_dir, ".vivamem", "embed.sock")
    if os.path.exists(_embed_sock):
        env_clean["VIVAMEM_EMBED_SOCKET"] = _embed_sock
    os.environ.clear()
    os.environ.update(env_clean)

from mcp.server.transport_security import TransportSecuritySettings
from starlette.responses import PlainTextResponse
import uvicorn

from local_http_headers import read_local_token


HOST = "127.0.0.1"
PORT = 8765
ALLOWED_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "::1", "localhost"})
MAX_HTTP_BODY_BYTES = 1024 * 1024  # 1 MiB


class _BodyTooLarge(Exception):
    pass


def validate_loopback_host(raw_host: str | None) -> str:
    host = (raw_host or "").strip().lower()
    if host.startswith("[") and host.endswith("]"):
        host = host[1:-1]
    if host not in ALLOWED_LOOPBACK_HOSTS:
        raise ValueError(
            f"VIVAMEM_HTTP_HOST non valido ({raw_host!r}): consentiti solo "
            "indirizzi loopback (127.0.0.1, ::1, localhost)"
        )
    return host


def validate_port(raw_port: str | int | None) -> int:
    try:
        port = int(str(raw_port).strip())
    except (TypeError, ValueError):
        raise ValueError(f"VIVAMEM_HTTP_PORT non valido ({raw_port!r})")
    if not (1 <= port <= 65535):
        raise ValueError(f"VIVAMEM_HTTP_PORT fuori range 1..65535 ({port})")
    return port


class LocalBearerAuth:
    def __init__(self, app, token: str, max_body_bytes: int = MAX_HTTP_BODY_BYTES):
        self.app = app
        self.token = token.encode("utf-8")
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
        raw = headers.get(b"authorization", b"")
        scheme, _, supplied = raw.partition(b" ")
        if scheme.lower() != b"bearer" or not secrets.compare_digest(supplied, self.token):
            response = PlainTextResponse(
                "Authentication required", status_code=401,
                headers={"WWW-Authenticate": 'Bearer realm="vivamem-local"'},
            )
            await response(scope, receive, send)
            return

        raw_cl = headers.get(b"content-length")
        if raw_cl is not None:
            try:
                content_length = int(raw_cl.decode("ascii").strip())
                if content_length < 0:
                    raise ValueError("negative")
            except (UnicodeDecodeError, ValueError):
                response = PlainTextResponse("Invalid Content-Length", status_code=400)
                await response(scope, receive, send)
                return
            if content_length > self.max_body_bytes:
                response = PlainTextResponse("Request body too large", status_code=413)
                await response(scope, receive, send)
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
        completed = False

        async def tracked_send(message):
            nonlocal started, completed
            mtype = message.get("type")
            if mtype == "http.response.start":
                started = True
            elif mtype == "http.response.body" and not message.get("more_body", False):
                completed = True
            await send(message)

        try:
            await self.app(scope, capped_receive, tracked_send)
        except _BodyTooLarge:
            if not started:
                response = PlainTextResponse("Request body too large", status_code=413)
                await response(scope, receive, send)
                started = True
                completed = True
        finally:
            if started and not completed:
                try:
                    await send({"type": "http.response.body", "body": b"", "more_body": False})
                except Exception:
                    pass


def main(
    host: str | None = None,
    port: int | None = None,
    mcp_obj=None,
    mem_obj=None,
) -> None:
    for _name in ("mcp", "mcp.server", "httpx"):
        logging.getLogger(_name).setLevel(logging.WARNING)
    bind_host = validate_loopback_host(
        host if host is not None else os.environ.get("VIVAMEM_HTTP_HOST", HOST)
    )
    bind_port = validate_port(
        port if port is not None else (os.environ.get("VIVAMEM_HTTP_PORT") or PORT)
    )
    token = read_local_token()
    # The Codex profile keeps its existing attribution. Hermes remains on its
    # own stdio configuration and is not redirected to this service.
    os.environ.setdefault("VIVAMEM_NAMESPACE", "codex")
    if mcp_obj is None or mem_obj is None:
        from server import mcp as _mcp, mem as _mem
        mcp_obj = _mcp if mcp_obj is None else mcp_obj
        mem_obj = _mem if mem_obj is None else mem_obj

    bind_host_fmt = f"[{bind_host}]" if ":" in bind_host else bind_host
    host_names = [bind_host_fmt]
    if bind_host != "localhost":
        host_names.append("localhost")
    else:
        host_names.extend(["127.0.0.1", "[::1]"])
    allowed_hosts = [f"{h}:{bind_port}" for h in host_names]
    allowed_origins = [f"http://{h}:{bind_port}" for h in host_names]

    mcp_obj.settings.host = bind_host
    mcp_obj.settings.port = bind_port
    mcp_obj.settings.transport_security = TransportSecuritySettings(
        enable_dns_rebinding_protection=True,
        allowed_hosts=allowed_hosts,
        allowed_origins=allowed_origins,
    )
    mcp_app = mcp_obj.streamable_http_app()
    mcp_authed = LocalBearerAuth(mcp_app, token=token)
    from studio import build_studio_gateway
    app = build_studio_gateway(
        mcp_authed,
        mem_getter=lambda: mem_obj,
        token=token,
        port=bind_port,
    )
    uvicorn.run(
        app,
        host=bind_host,
        port=bind_port,
        access_log=False,
        proxy_headers=False,
        log_level="warning",
        timeout_graceful_shutdown=10,
    )


if __name__ == "__main__":
    main()
