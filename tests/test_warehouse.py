from __future__ import annotations

import pandas as pd

from stratus import warehouse


def _land(settings, frame: pd.DataFrame, month: str) -> None:
    from pathlib import Path

    target = Path(settings.lake_root) / "bronze" / "yellow" / f"month={month}" / "data.parquet"
    target.parent.mkdir(parents=True, exist_ok=True)
    frame.to_parquet(target, index=False)


def test_bronze_view_spans_every_partition(settings, trip_frame: pd.DataFrame) -> None:
    _land(settings, trip_frame.head(500), "2024-03")
    _land(settings, trip_frame.tail(300), "2024-04")

    rows = warehouse.register_bronze_source("yellow", settings=settings)

    assert rows == 800


def test_view_exposes_the_hive_partition_column(settings, trip_frame: pd.DataFrame) -> None:
    _land(settings, trip_frame.head(10), "2024-03")
    warehouse.register_bronze_source("yellow", settings=settings)

    months = warehouse.query("select distinct month from bronze.yellow_trips", settings)

    assert [m[0] for m in months] == ["2024-03"]


def test_registration_is_rerunnable(settings, trip_frame: pd.DataFrame) -> None:
    _land(settings, trip_frame.head(10), "2024-03")
    first = warehouse.register_bronze_source("yellow", settings=settings)
    second = warehouse.register_bronze_source("yellow", settings=settings)

    assert first == second == 10
