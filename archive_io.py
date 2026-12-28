"""Shared safe archive I/O helpers for VivaMem core and session_dump hooks.

Provides bounded reads, strict manifest/tar-member validation, symlink-safe
locks with explicit timeouts, atomic file replacement with fsync, and unified
archive location resolution (.log > .log.zst > archive-YYYY-MM.tar.zst).
"""
from __future__ import annotations

import errno
import fcntl
import hashlib
import json
import os
import re
import tempfile
import time
from pathlib import Path

SOLID_MANIFEST_RE = re.compile(r"^archive-(\d{4}-\d{2})\.manifest\.json$")
MAX_MANIFEST_BYTES = 16 * 1024 * 1024
MAX_READ_BYTES = 64 * 1024 * 1024
MAX_TAR_MEMBERS = 10_000
MAX_DECOMPRESSED_MEMBER_BYTES = 128 * 1024 * 1024
MAX_DECOMPRESSED_ARCHIVE_BYTES = 1024 * 1024 * 1024
DEFAULT_FLOCK_TIMEOUT_S = 30.0
SAFE_NAME_RE = re.compile(r"[^A-Za-z0-9_.-]")


def sanitize_token(value: str | None, fallback: str = "na", max_len: int = 64) -> str:
    """Restrict an identifier used in filenames to [A-Za-z0-9_.-]."""
    raw = str(value or "").strip()
    if not raw:
        raw = fallback
    cleaned = SAFE_NAME_RE.sub("_", raw)
    cleaned = cleaned.replace("..", "_").lstrip(".")
    if not cleaned:
        cleaned = fallback
    return cleaned[:max_len]


def is_safe_member_name(name: str) -> bool:
    """True only for flat single-segment filenames (no /, \\, .., .)."""
    if not isinstance(name, str) or not name or "\x00" in name:
        return False
    if "/" in name or "\\" in name:
        return False
    if name in (".", ".."):
        return False
    if os.path.basename(name) != name:
        return False
    if name.startswith("archive-") and (
        name.endswith(".tar.zst") or name.endswith(".manifest.json")
    ):
        return False
    return True


def fsync_dir(directory: Path) -> None:
    """Best-effort fsync of a directory entry update (handles platforms lacking it)."""
    fd = None
    try:
        flags = os.O_RDONLY
        if hasattr(os, "O_DIRECTORY"):
            flags |= os.O_DIRECTORY
        if hasattr(os, "O_NOFOLLOW"):
            flags |= os.O_NOFOLLOW
        fd = os.open(str(directory), flags)
        os.fsync(fd)
    except OSError:
        pass
    finally:
        if fd is not None:
            try:
                os.close(fd)
            except OSError:
                pass


def write_atomic_bytes(path: Path, data: bytes, mode: int = 0o600) -> None:
    """Write bytes to an exclusive temp file on the same FS, fsync, chmod, replace."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.tmp-", dir=str(path.parent))
    tmp_path = Path(tmp_name)
    try:
        os.fchmod(fd, mode)
        view = memoryview(data)
        written = 0
        while written < len(view):
            n = os.write(fd, view[written:])
            if n <= 0:
                raise OSError(errno.EIO, f"short write to {tmp_path}")
            written += n
        os.fsync(fd)
        os.close(fd)
        fd = -1
        os.replace(str(tmp_path), str(path))
        fsync_dir(path.parent)
    except BaseException:
        if fd >= 0:
            try:
                os.close(fd)
            except OSError:
                pass
        try:
            tmp_path.unlink()
        except OSError:
            pass
        raise


def write_atomic_json(path: Path, payload: object, mode: int = 0o600) -> None:
    raw = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True).encode("utf-8") + b"\n"
    write_atomic_bytes(path, raw, mode=mode)


def read_limited(stream, max_bytes: int = MAX_READ_BYTES, label: str = "stream") -> bytes:
    """Read up to max_bytes from stream; raise ValueError if exceeded."""
    chunks: list[bytes] = []
    total = 0
    while True:
        chunk_size = min(1 << 20, max_bytes - total + 1)
        buf = stream.read(chunk_size)
        if not buf:
            break
        total += len(buf)
        if total > max_bytes:
            raise ValueError(f"{label} supera limite {max_bytes} byte")
        chunks.append(buf)
    return b"".join(chunks)


def read_file_limited(path: Path, max_bytes: int = MAX_READ_BYTES) -> bytes:
    """Open path with O_NOFOLLOW and read up to max_bytes."""
    flags = os.O_RDONLY
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    fd = os.open(str(path), flags)
    try:
        st = os.fstat(fd)
        if st.st_size > max_bytes:
            raise ValueError(f"{path.name} supera limite {max_bytes} byte ({st.st_size})")
        with os.fdopen(fd, "rb", closefd=False) as fh:
            return read_limited(fh, max_bytes=max_bytes, label=path.name)
    finally:
        try:
            os.close(fd)
        except OSError:
            pass


def hash_stream(
    stream,
    limit: int | None = None,
    max_bytes: int = MAX_DECOMPRESSED_MEMBER_BYTES,
) -> tuple[str, int]:
    """Stream-hash bytes up to limit (or EOF) with a hard cap against bombs."""
    h = hashlib.sha256()
    total = 0
    while True:
        if limit is not None and total >= limit:
            break
        want = 1 << 20
        if limit is not None:
            want = min(want, limit - total)
        buf = stream.read(want)
        if not buf:
            break
        total += len(buf)
        if total > max_bytes:
            raise ValueError(f"stream supera limite massimo {max_bytes} byte")
        h.update(buf)
    return h.hexdigest(), total


def parse_nonneg_int(val: object, field: str = "bytes") -> int:
    """Strictly parse a non-negative integer (rejecting bool, float, negative)."""
    if isinstance(val, bool) or not isinstance(val, int) or val < 0:
        raise ValueError(f"valore {field} non valido nel manifest: {val!r}")
    return val


def flock_with_timeout(
    fd: int,
    flags: int,
    timeout_s: float = DEFAULT_FLOCK_TIMEOUT_S,
    poll_s: float = 0.05,
) -> None:
    """Acquire flock using LOCK_NB loop with monotonic wall-clock deadline."""
    deadline = time.monotonic() + max(0.0, timeout_s)
    nb_flags = flags | fcntl.LOCK_NB
    while True:
        try:
            fcntl.flock(fd, nb_flags)
            return
        except BlockingIOError:
            if time.monotonic() >= deadline:
                raise TimeoutError(f"flock timeout dopo {timeout_s:.1f}s")
            time.sleep(poll_s)
        except OSError as exc:
            if exc.errno in (errno.EAGAIN, errno.EACCES):
                if time.monotonic() >= deadline:
                    raise TimeoutError(f"flock timeout dopo {timeout_s:.1f}s")
                time.sleep(poll_s)
                continue
            raise


def load_solid_manifest(manifest_path: Path, max_bytes: int = MAX_MANIFEST_BYTES) -> dict[str, dict]:
    """Load and validate an archive-YYYY-MM.manifest.json file."""
    if manifest_path.is_symlink():
        raise ValueError(f"manifest e' un symlink non consentito: {manifest_path.name}")
    raw = read_file_limited(manifest_path, max_bytes=max_bytes)
    data = json.loads(raw.decode("utf-8"))
    if not isinstance(data, dict):
        raise ValueError(f"manifest non e' un oggetto JSON: {manifest_path.name}")
    out: dict[str, dict] = {}
    for k, v in data.items():
        if not is_safe_member_name(k):
            raise ValueError(f"nome membro non valido nel manifest {manifest_path.name}: {k!r}")
        if not isinstance(v, dict):
            raise ValueError(f"entry manifest non valida per {k} in {manifest_path.name}")
        out[k] = v
    return out


def solid_archive_path(transcripts_dir: Path, month: str) -> Path:
    return transcripts_dir / f"archive-{month}.tar.zst"


def solid_manifest_path(transcripts_dir: Path, month: str) -> Path:
    return transcripts_dir / f"archive-{month}.manifest.json"


def _load_dir_manifests(
    parent: Path,
    manifest_cache: dict[Path, list[tuple[Path, dict[str, dict] | None, str | None]]],
) -> list[tuple[Path, dict[str, dict] | None, str | None]]:
    cached = manifest_cache.get(parent)
    if cached is not None:
        return cached
    entries: list[tuple[Path, dict[str, dict] | None, str | None]] = []
    if parent.is_dir():
        for mp in sorted(parent.glob("archive-*.manifest.json")):
            m = SOLID_MANIFEST_RE.match(mp.name)
            if not m:
                continue
            tp = solid_archive_path(parent, m.group(1))
            try:
                data = load_solid_manifest(mp)
                entries.append((tp, data, None))
            except Exception as exc:
                entries.append((tp, None, f"{mp.name}: {type(exc).__name__}: {exc}"))
    manifest_cache[parent] = entries
    return entries


def resolve_archive_path(
    raw_path: str | Path,
    manifest_cache: dict[Path, list[tuple[Path, dict[str, dict] | None, str | None]]] | None = None,
) -> dict:
    """Resolve an archive path in precedence order: plain > warm .zst > solid tar.zst."""
    p = Path(raw_path)
    if p.exists() and not p.is_symlink():
        return {
            "storage_kind": "plain",
            "resolved_path": str(p),
            "tar_member": None,
            "manifest_entry": None,
            "error": None,
        }
    warm = p.with_name(p.name + ".zst")
    if warm.exists() and not warm.is_symlink():
        return {
            "storage_kind": "zst",
            "resolved_path": str(warm),
            "tar_member": None,
            "manifest_entry": None,
            "error": None,
        }
    cache = manifest_cache if manifest_cache is not None else {}
    parent = p.parent
    corrupt_errors: list[str] = []
    for tp, data, err in _load_dir_manifests(parent, cache):
        if err is not None:
            corrupt_errors.append(err)
            continue
        if data is None:
            continue
        entry = data.get(p.name)
        if entry is not None:
            return {
                "storage_kind": "solid",
                "resolved_path": str(tp),
                "tar_member": p.name,
                "manifest_entry": entry,
                "error": None,
            }
    if corrupt_errors:
        return {
            "storage_kind": "corrupt_manifest",
            "resolved_path": None,
            "tar_member": p.name,
            "manifest_entry": None,
            "error": "; ".join(corrupt_errors),
        }
    return {
        "storage_kind": "missing",
        "resolved_path": None,
        "tar_member": None,
        "manifest_entry": None,
        "error": "file assente",
    }
