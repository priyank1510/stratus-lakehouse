from __future__ import annotations

import pandas as pd
import pytest

from stratus.contracts import ContractViolationError, validate_trips


def test_clean_frame_passes_whole(trip_frame: pd.DataFrame) -> None:
    clean = trip_frame[trip_frame["tpep_dropoff_datetime"] > trip_frame["tpep_pickup_datetime"]]
    valid, quarantined, report = validate_trips(clean.copy(), threshold=0.5)

    assert len(valid) + len(quarantined) == len(clean)
    assert report.total_rows == len(clean)


def test_out_of_range_rows_are_quarantined_not_dropped(trip_frame: pd.DataFrame) -> None:
    frame = trip_frame.copy()
    frame.loc[frame.index[:5], "PULocationID"] = 9_999  # outside the 1..265 zone range

    valid, quarantined, report = validate_trips(frame, threshold=0.5)

    assert len(quarantined) >= 5
    assert report.quarantined_rows == len(quarantined)
    assert 9_999 not in set(valid["PULocationID"])


def test_breaching_the_threshold_fails_the_run(trip_frame: pd.DataFrame) -> None:
    frame = trip_frame.copy()
    frame["PULocationID"] = 9_999  # every row now violates the contract

    with pytest.raises(ContractViolationError, match="exceeds threshold"):
        validate_trips(frame, threshold=0.02)


def test_empty_partition_is_always_a_violation() -> None:
    with pytest.raises(ContractViolationError, match="empty"):
        validate_trips(pd.DataFrame(columns=["fare_amount"]))


def test_report_metadata_is_json_friendly(trip_frame: pd.DataFrame) -> None:
    _, _, report = validate_trips(trip_frame.copy(), threshold=0.9)
    metadata = report.as_metadata()

    assert set(metadata) >= {"total_rows", "valid_rows", "quarantined_rows", "quarantine_rate"}
    assert all(isinstance(v, (int, float, str)) for v in metadata.values())
