#!/usr/bin/env python3
"""Codex header helper. Its stdout is consumed privately by the MCP client."""

import json
import os
from pathlib import Path
import stat


TOKEN_PATH = Path.home() / ".config" / "vivamem" / "http.token"


def read_local_token() -> str:
    """Fail closed if another user could read or replace this credential."""
    info = TOKEN_PATH.lstat()
    parent = TOKEN_PATH.parent.stat()
    if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid()
            or info.st_mode & 0o077 or parent.st_uid != os.getuid()
            or parent.st_mode & 0o077):
        raise RuntimeError("VivaMem HTTP credential must be private to this user")
    token = TOKEN_PATH.read_text().strip()
    if len(token) < 32:
        raise RuntimeError("VivaMem HTTP credential is missing or too short")
    return token


if __name__ == "__main__":
    print(json.dumps({"Authorization": "Bearer " + read_local_token()}))
