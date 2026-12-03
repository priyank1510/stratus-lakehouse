from __future__ import annotations

import pytest

from stratus.config import Settings


def test_bronze_uri_is_hive_partitioned(settings) -> None:
    uri = settings.bronze_uri("yellow", "2024-03-15")
    assert uri.endswith("/bronze/yellow/month=2024-03/data.parquet")


def test_malformed_start_partition_is_rejected() -> None:
    with pytest.raises(ValueError):
        Settings(start_partition="March 2024")


@pytest.mark.parametrize(
    ("root", "expected"),
    [
        ("/var/data/lake", False),
        ("file:///var/data/lake", False),
        ("s3://stratus-prod/lake", True),
        ("gs://stratus-prod/lake", True),
    ],
)
def test_remote_lake_detection(root: str, expected: bool) -> None:
    assert Settings(lake_root=root).is_remote_lake is expected


def test_environment_overrides_are_picked_up(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STRATUS_ENVIRONMENT", "prod")
    monkeypatch.setenv("STRATUS_LOG_LEVEL", "WARNING")

    settings = Settings()

    assert settings.environment == "prod"
    assert settings.log_level == "WARNING"
