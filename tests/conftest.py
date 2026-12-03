from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

from generate_fixture import build_frame

from stratus.config import Settings
from stratus.io.storage import LakeStorage


@pytest.fixture
def settings(tmp_path: Path) -> Settings:
    return Settings(
        environment="ci",
        lake_root=str(tmp_path / "lake"),
        warehouse_path=str(tmp_path / "warehouse" / "test.duckdb"),
        max_download_retries=1,
        request_timeout_seconds=5.0,
    )


@pytest.fixture
def storage(settings: Settings) -> LakeStorage:
    return LakeStorage(settings.lake_root)


@pytest.fixture(scope="session")
def trip_frame() -> pd.DataFrame:
    """A small, deterministic trip frame with a known share of defects."""
    return build_frame("2024-03", rows=2_000)


@pytest.fixture(scope="session")
def trip_parquet_bytes(trip_frame: pd.DataFrame, tmp_path_factory: pytest.TempPathFactory) -> bytes:
    path = tmp_path_factory.mktemp("fixture") / "trips.parquet"
    trip_frame.to_parquet(path, index=False)
    return path.read_bytes()
