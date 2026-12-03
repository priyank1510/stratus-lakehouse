from __future__ import annotations

import pytest

from stratus.io.storage import LakeStorage


def test_write_atomic_round_trip(storage: LakeStorage, settings) -> None:
    uri = settings.bronze_uri("yellow", "2024-03-01")
    written = storage.write_atomic(uri, b"hello-lake")

    assert storage.exists(uri)
    assert written == len(b"hello-lake")


def test_write_atomic_leaves_no_staging_file(storage: LakeStorage, settings) -> None:
    uri = settings.bronze_uri("yellow", "2024-03-01")
    storage.write_atomic(uri, b"payload")

    parent = uri.rsplit("/", 1)[0]
    leftovers = [p for p in storage.fs.ls(parent) if str(p).endswith(".tmp")]
    assert leftovers == []


def test_failed_write_does_not_publish_partial_file(
    storage: LakeStorage, settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A crash mid-write must leave the destination absent, not half-written."""
    uri = settings.bronze_uri("yellow", "2024-04-01")

    def explode(*args, **kwargs):
        raise OSError("disk full")

    monkeypatch.setattr(storage.fs, "mv", explode)

    with pytest.raises(OSError, match="disk full"):
        storage.write_atomic(uri, b"partial")

    assert not storage.exists(uri)


def test_delete_is_idempotent(storage: LakeStorage, settings) -> None:
    uri = settings.bronze_uri("yellow", "2024-05-01")
    storage.delete(uri)  # must not raise on a missing key
    storage.write_atomic(uri, b"x")
    storage.delete(uri)
    assert not storage.exists(uri)
