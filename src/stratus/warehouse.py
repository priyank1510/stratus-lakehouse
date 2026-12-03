"""DuckDB serving layer.

DuckDB is the query engine for the silver and gold layers. It reads Parquet in
place, so the lake stays the single source of truth and the warehouse file holds
only views and materialised marts. The same SQL runs unchanged against the local
file in CI and against a lake on S3 in production — only the httpfs credentials
change.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import duckdb

from stratus.config import Settings, get_settings
from stratus.logging import get_logger

log = get_logger(__name__)

BRONZE_SCHEMA = "bronze"
_PRAGMAS = (
    "SET enable_progress_bar = false",
    "SET preserve_insertion_order = false",
)


@contextmanager
def connect(
    settings: Settings | None = None, *, read_only: bool = False
) -> Iterator[duckdb.DuckDBPyConnection]:
    """Yield a configured DuckDB connection, closing it on exit."""
    settings = settings or get_settings()
    path = Path(settings.warehouse_path)
    path.parent.mkdir(parents=True, exist_ok=True)

    connection = duckdb.connect(str(path), read_only=read_only)
    try:
        for pragma in _PRAGMAS:
            connection.execute(pragma)
        if settings.is_remote_lake:
            connection.execute("INSTALL httpfs")
            connection.execute("LOAD httpfs")
            connection.execute("SET s3_region = getenv('AWS_REGION')")
        yield connection
    finally:
        connection.close()


def register_bronze_source(
    dataset: str,
    *,
    settings: Settings | None = None,
    connection: duckdb.DuckDBPyConnection | None = None,
) -> int:
    """Expose every bronze partition of ``dataset`` as a single DuckDB view.

    The view is defined over a Hive-partitioned glob, so a newly landed month is
    visible to dbt without any DDL change. Returns the row count behind the view.
    """
    settings = settings or get_settings()
    if not dataset.isidentifier():
        raise ValueError(f"dataset must be a bare identifier, got {dataset!r}")

    root = settings.lake_root.replace("\\", "/").rstrip("/")
    glob = f"{root}/bronze/{dataset}/month=*/data.parquet"
    view = f"{BRONZE_SCHEMA}.{dataset}_trips"

    # DuckDB cannot prepare DDL, so the glob is inlined. It comes from
    # configuration rather than user input, and single quotes are escaped so a
    # path containing one cannot terminate the literal.
    literal = "'" + glob.replace("'", "''") + "'"

    def _run(conn: duckdb.DuckDBPyConnection) -> int:
        conn.execute(f"CREATE SCHEMA IF NOT EXISTS {BRONZE_SCHEMA}")
        conn.execute(
            f"CREATE OR REPLACE VIEW {view} AS SELECT * FROM "
            f"read_parquet({literal}, union_by_name => true, hive_partitioning => true)"
        )
        rows = conn.execute(f"SELECT count(*) FROM {view}").fetchone()
        count = int(rows[0]) if rows else 0
        log.info("warehouse.register", view=view, glob=glob, rows=count)
        return count

    if connection is not None:
        return _run(connection)
    with connect(settings) as conn:
        return _run(conn)


def query(sql: str, settings: Settings | None = None) -> list[tuple[Any, ...]]:
    """Run a read-only query against the warehouse and return the rows."""
    with connect(settings, read_only=True) as conn:
        return conn.execute(sql).fetchall()
