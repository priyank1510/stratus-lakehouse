"""Bronze-layer ingestion of NYC TLC trip records.

Design notes
------------
* **Idempotent.** A partition already present in the lake is skipped unless the
  caller forces a refresh, so a backfill can be re-run safely after a failure.
* **Streamed.** Monthly files run to hundreds of megabytes; the download is
  consumed in chunks rather than held as one contiguous response body.
* **Verified.** The payload must parse as Parquet with a non-zero row count
  before it is promoted, which stops the common failure mode of a CDN serving an
  HTML error page under a 200 status.
* **Retried.** Transient transport faults back off exponentially; a 404 is
  terminal, because it means the publisher has not released that month yet.
"""

from __future__ import annotations

import io
from dataclasses import dataclass
from datetime import date

import httpx
import pyarrow.parquet as pq
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from stratus.config import Settings, get_settings
from stratus.io.storage import LakeStorage
from stratus.logging import get_logger

log = get_logger(__name__)

CHUNK_BYTES = 1 << 20  # 1 MiB


class PartitionNotPublishedError(RuntimeError):
    """The upstream publisher has not released the requested month."""


class CorruptPartitionError(RuntimeError):
    """Downloaded bytes are not a readable, non-empty Parquet file."""


@dataclass(frozen=True, slots=True)
class IngestResult:
    """Outcome of ingesting a single monthly partition."""

    dataset: str
    partition: str
    uri: str
    rows: int
    bytes_written: int
    skipped: bool

    def as_metadata(self) -> dict[str, int | str | bool]:
        return {
            "dataset": self.dataset,
            "partition": self.partition,
            "uri": self.uri,
            "rows": self.rows,
            "bytes_written": self.bytes_written,
            "skipped": self.skipped,
        }


def build_source_url(dataset: str, partition: str, settings: Settings | None = None) -> str:
    """Return the upstream URL for ``dataset`` and an ISO ``partition`` date."""
    settings = settings or get_settings()
    month = date.fromisoformat(partition)
    base = settings.source_base_url.rstrip("/")
    return f"{base}/{dataset}_tripdata_{month.year:04d}-{month.month:02d}.parquet"


@retry(
    retry=retry_if_exception_type((httpx.TransportError, httpx.HTTPStatusError)),
    wait=wait_exponential(multiplier=2, min=2, max=60),
    stop=stop_after_attempt(5),
    reraise=True,
)
def _download(url: str, timeout: float, client: httpx.Client | None = None) -> bytes:
    owns_client = client is None
    client = client or httpx.Client(timeout=timeout, follow_redirects=True)
    try:
        with client.stream("GET", url) as response:
            if response.status_code == httpx.codes.NOT_FOUND:
                raise PartitionNotPublishedError(url)
            response.raise_for_status()
            buffer = io.BytesIO()
            for chunk in response.iter_bytes(CHUNK_BYTES):
                buffer.write(chunk)
        return buffer.getvalue()
    finally:
        if owns_client:
            client.close()


def _verify_parquet(payload: bytes) -> int:
    """Return the row count, raising if the payload is not usable Parquet."""
    try:
        metadata = pq.read_metadata(io.BytesIO(payload))
    except Exception as exc:
        raise CorruptPartitionError("payload is not readable parquet") from exc
    if metadata.num_rows <= 0:
        raise CorruptPartitionError("parquet file contains zero rows")
    return int(metadata.num_rows)


def ingest_partition(
    dataset: str,
    partition: str,
    *,
    settings: Settings | None = None,
    storage: LakeStorage | None = None,
    force: bool = False,
    client: httpx.Client | None = None,
) -> IngestResult:
    """Download one monthly partition into the bronze layer.

    Args:
        dataset: Upstream dataset slug, e.g. ``yellow`` or ``green``.
        partition: Any ISO date inside the target month.
        force: Re-download even when the partition already exists.

    Raises:
        PartitionNotPublishedError: The month is not available upstream.
        CorruptPartitionError: The response was not valid, non-empty Parquet.
    """
    settings = settings or get_settings()
    storage = storage or LakeStorage(settings.lake_root)
    uri = settings.bronze_uri(dataset, partition)
    bound = log.bind(dataset=dataset, partition=partition[:7], uri=uri)

    if storage.exists(uri) and not force:
        bound.info("ingest.skip", reason="partition already materialised")
        return IngestResult(dataset, partition, uri, rows=0, bytes_written=0, skipped=True)

    url = build_source_url(dataset, partition, settings)
    bound.info("ingest.download.start", url=url)
    payload = _download(url, settings.request_timeout_seconds, client)

    rows = _verify_parquet(payload)
    written = storage.write_atomic(uri, payload)
    bound.info("ingest.download.complete", rows=rows, bytes=written)

    return IngestResult(dataset, partition, uri, rows=rows, bytes_written=written, skipped=False)
