#!/usr/bin/env python3
"""Authenticated per-user HTTP entrypoint; uses VivaMem's native MCP app."""

from __future__ import annotations

import logging
import os
import pwd
import secrets

# launchd executes the named interpreter directly so Background Items identifies
# this project component. -E ignores inherited Python configuration; replace the
# remaining environment before importing the MCP/runtime application packages.
if __name__ == "__main__":
    account = pwd.getpwuid(os.getuid())
    env_clean = {
        "HOME": account.pw_dir,
        "USER": account.pw_name,
        "LOGNAME": account.pw_name,
        "PATH": "/usr/bin:/bin:/usr/sbin:/sbin", "LANG": "en_US.UTF-8",
        "VIVAMEM_NAMESPACE": "codex",
    }
    sock = os.path.join(account.pw_dir, ".vivamem", "embed.sock")
    if os.path.exists(sock):
        env_clean["VIVAMEM_EMBED_SOCKET"] = sock
    os.environ.clear()
    os.environ.update(env_clean)

from mcp.server.transport_security import TransportSecuritySettings
from starlette.responses import PlainTextResponse
import uvicorn

from local_http_headers import read_local_token


HOST = "127.0.0.1"
PORT = 8765


class LocalBearerAuth:
    def __init__(self, app, token: str):
        self.app = app
        self.token = token.encode("ascii")

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        headers = dict(scope.get("headers", []))
        raw = headers.get(b"authorization", b"")
        scheme, _, supplied = raw.partition(b" ")
        if scheme.lower() != b"bearer" or not secrets.compare_digest(supplied, self.token):
            response = PlainTextResponse(
                "Authentication required", status_code=401,
                headers={"WWW-Authenticate": 'Bearer realm="vivamem-local"'},
            )
            await response(scope, receive, send)
            return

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
            await self.app(scope, receive, tracked_send)
        finally:
            if started and not completed:
                try:
                    await send({"type": "http.response.body", "body": b"", "more_body": False})
                except Exception:
                    pass


def main() -> None:
    for _name in ("mcp", "mcp.server", "httpx"):
        logging.getLogger(_name).setLevel(logging.WARNING)
    token = read_local_token()
    # The Codex profile keeps its existing attribution. Hermes remains on its
    # own stdio configuration and is not redirected to this service.
    os.environ.setdefault("VIVAMEM_NAMESPACE", "codex")
    from server import mcp, mem

    mcp.settings.host = HOST
    mcp.settings.port = PORT
    mcp.settings.transport_security = TransportSecuritySettings(
        enable_dns_rebinding_protection=True,
        allowed_hosts=[f"{HOST}:{PORT}", f"localhost:{PORT}"],
        allowed_origins=[f"http://{HOST}:{PORT}", f"http://localhost:{PORT}"],
    )
    mcp_app = mcp.streamable_http_app()
    mcp_authed = LocalBearerAuth(mcp_app, token=token)
    from studio import build_studio_gateway
    app = build_studio_gateway(mcp_authed, mem_getter=lambda: mem, token=token)
    uvicorn.run(app, host=HOST, port=PORT, access_log=False,
                proxy_headers=False, log_level="warning")


if __name__ == "__main__":
    main()
