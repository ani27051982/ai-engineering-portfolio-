# Author: Animesh Kumar Dubey

"""Content addressed file store for uploads that a worker ingests later (Kafka mode)."""

from __future__ import annotations

import hashlib
import os
import re
import tempfile
from pathlib import Path

_SHA256 = re.compile(r"^[0-9a-f]{64}$")


class BlobError(RuntimeError):
    """A blob cannot be read."""


class BlobMissing(BlobError):
    """No file for this digest (yet): on a shared volume this can be transient."""


class BlobCorrupt(BlobError):
    """The stored bytes no longer match their SHA-256: retrying will not help."""


class BlobStore:
    """Files stored under ``root/<first 2 hex>/<sha256>``.

    The name is the SHA-256 of the bytes, so writing the same upload twice is a no-op and
    a reader can check that what it read is what was written. Writes go to a temporary
    file first and are renamed into place, so a reader never sees half a file.
    """

    def __init__(self, root: Path | str) -> None:
        self.root = Path(root)

    def path(self, sha256: str) -> Path:
        if not _SHA256.match(sha256):
            raise BlobError(f"not a SHA-256 hex digest: {sha256!r}")
        return self.root / sha256[:2] / sha256

    def put(self, data: bytes) -> str:
        digest = hashlib.sha256(data).hexdigest()
        target = self.path(digest)
        if target.exists():
            return digest
        target.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=target.parent, prefix=".tmp-")
        try:
            with os.fdopen(fd, "wb") as handle:
                handle.write(data)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp, target)
        except BaseException:
            Path(tmp).unlink(missing_ok=True)
            raise
        return digest

    def get(self, sha256: str) -> bytes:
        try:
            data = self.path(sha256).read_bytes()
        except FileNotFoundError as exc:
            raise BlobMissing(f"blob {sha256[:16]} not found under {self.root}") from exc
        if hashlib.sha256(data).hexdigest() != sha256:
            raise BlobCorrupt(f"blob {sha256[:16]} does not match its SHA-256")
        return data
