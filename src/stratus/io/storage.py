"""Filesystem abstraction over the lake.

``fsspec`` lets the identical code path write to a local directory in tests and
to S3 in production. Writes are atomic: bytes land on a temporary key and are
moved into place only after the full payload is persisted, so a crashed task can
never leave a half-written partition for a downstream reader to pick up.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from typing import Any

import fsspec

from stratus.logging import get_logger

log = get_logger(__name__)


class LakeStorage:
    """Thin, test-friendly wrapper around an fsspec filesystem."""

    def __init__(self, root: str, **storage_options: Any) -> None:
        self.root = root.rstrip("/")
        self.storage_options = storage_options
        self._fs, _ = fsspec.core.url_to_fs(self.root, **storage_options)

    @property
    def fs(self) -> Any:
        return self._fs

    def exists(self, uri: str) -> bool:
        return bool(self._fs.exists(uri))

    def size(self, uri: str) -> int:
        return int(self._fs.size(uri))

    def makedirs(self, uri: str) -> None:
        self._fs.makedirs(uri, exist_ok=True)

    def write_atomic(self, uri: str, payload: bytes) -> int:
        """Write ``payload`` to ``uri`` via a temporary key, then move into place."""
        parent = uri.rsplit("/", 1)[0]
        self.makedirs(parent)
        staging = f"{uri}.{uuid.uuid4().hex}.tmp"
        try:
            with self._fs.open(staging, "wb") as handle:
                handle.write(payload)
            self._fs.mv(staging, uri)
        except Exception:
            if self._fs.exists(staging):
                self._fs.rm(staging)
            raise
        written = self.size(uri)
        log.info("lake.write", uri=uri, bytes=written)
        return written

    def glob(self, pattern: str) -> Iterator[str]:
        yield from self._fs.glob(pattern)

    def delete(self, uri: str) -> None:
        if self._fs.exists(uri):
            self._fs.rm(uri, recursive=True)
            log.info("lake.delete", uri=uri)
