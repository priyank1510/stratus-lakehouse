from __future__ import annotations

import httpx
import pytest

from stratus.ingest.tlc import (
    CorruptPartitionError,
    PartitionNotPublishedError,
    build_source_url,
    ingest_partition,
)


def _client(handler) -> httpx.Client:
    return httpx.Client(transport=httpx.MockTransport(handler))


def test_build_source_url_zero_pads_the_month(settings) -> None:
    url = build_source_url("yellow", "2024-03-15", settings)
    assert url.endswith("/yellow_tripdata_2024-03.parquet")


def test_build_source_url_rejects_a_malformed_partition(settings) -> None:
    with pytest.raises(ValueError):
        build_source_url("yellow", "not-a-date", settings)


def test_ingest_lands_a_verified_partition(settings, storage, trip_parquet_bytes) -> None:
    client = _client(lambda request: httpx.Response(200, content=trip_parquet_bytes))

    result = ingest_partition(
        "yellow", "2024-03-01", settings=settings, storage=storage, client=client
    )

    assert not result.skipped
    assert result.rows == 2_000
    assert storage.exists(result.uri)


def test_ingest_is_idempotent(settings, storage, trip_parquet_bytes) -> None:
    calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(str(request.url))
        return httpx.Response(200, content=trip_parquet_bytes)

    client = _client(handler)
    ingest_partition("yellow", "2024-03-01", settings=settings, storage=storage, client=client)
    second = ingest_partition(
        "yellow", "2024-03-01", settings=settings, storage=storage, client=client
    )

    assert second.skipped
    assert len(calls) == 1, "a materialised partition must not be re-downloaded"


def test_force_redownloads_an_existing_partition(settings, storage, trip_parquet_bytes) -> None:
    calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(str(request.url))
        return httpx.Response(200, content=trip_parquet_bytes)

    client = _client(handler)
    ingest_partition("yellow", "2024-03-01", settings=settings, storage=storage, client=client)
    result = ingest_partition(
        "yellow", "2024-03-01", settings=settings, storage=storage, client=client, force=True
    )

    assert not result.skipped
    assert len(calls) == 2


def test_missing_month_raises_a_terminal_error(settings, storage) -> None:
    client = _client(lambda request: httpx.Response(404))

    with pytest.raises(PartitionNotPublishedError):
        ingest_partition("yellow", "2099-01-01", settings=settings, storage=storage, client=client)


def test_html_error_page_is_rejected_not_stored(settings, storage) -> None:
    """A CDN that returns an error page under a 200 must not poison the lake."""
    client = _client(
        lambda request: httpx.Response(200, content=b"<html>503 Service Unavailable</html>")
    )

    with pytest.raises(CorruptPartitionError):
        ingest_partition("yellow", "2024-03-01", settings=settings, storage=storage, client=client)

    assert not storage.exists(settings.bronze_uri("yellow", "2024-03-01"))


def test_transient_server_error_is_retried(settings, storage, trip_parquet_bytes) -> None:
    attempts = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        attempts["n"] += 1
        if attempts["n"] < 3:
            return httpx.Response(503)
        return httpx.Response(200, content=trip_parquet_bytes)

    client = _client(handler)
    result = ingest_partition(
        "yellow", "2024-03-01", settings=settings, storage=storage, client=client
    )

    assert attempts["n"] == 3
    assert result.rows == 2_000
