"""Data contract for the raw trip-record feed.

The contract is enforced at the boundary between bronze and silver. Catching a
schema drift here means the upstream publisher changed something, which is a
very different incident from a bug in our own SQL — and it keeps a bad month
from silently poisoning every downstream mart.

Checks are expressed as *warnings on the row* rather than hard failures where
the real-world feed is known to be dirty (negative fares from refunds, a handful
of zero-distance trips). Those rows are quarantined, counted and reported; the
pipeline fails only when the quarantine rate crosses a threshold, so one bad
record never pages an on-call engineer at 3am while a 40% corruption rate does.
"""

from __future__ import annotations

from dataclasses import dataclass, field

import pandas as pd

try:  # pandera >= 0.23 moved the pandas backend behind a submodule
    import pandera.pandas as pa
except ImportError:  # pragma: no cover - older pandera
    import pandera as pa  # type: ignore[no-redef]

from stratus.logging import get_logger

log = get_logger(__name__)

#: Fraction of rows allowed to fail the contract before the run is failed.
DEFAULT_QUARANTINE_THRESHOLD = 0.02

#: Columns required to exist with the stated physical types.
TripRecordSchema = pa.DataFrameSchema(
    {
        "tpep_pickup_datetime": pa.Column("datetime64[ns]", nullable=False),
        "tpep_dropoff_datetime": pa.Column("datetime64[ns]", nullable=False),
        "passenger_count": pa.Column(float, pa.Check.in_range(0, 9), nullable=True, coerce=True),
        "trip_distance": pa.Column(float, pa.Check.in_range(0, 1000), coerce=True),
        "PULocationID": pa.Column(int, pa.Check.in_range(1, 265), coerce=True),
        "DOLocationID": pa.Column(int, pa.Check.in_range(1, 265), coerce=True),
        "fare_amount": pa.Column(float, pa.Check.in_range(-500, 10_000), coerce=True),
        "tip_amount": pa.Column(float, pa.Check.ge(-100), coerce=True),
        "total_amount": pa.Column(float, pa.Check.in_range(-500, 20_000), coerce=True),
        "payment_type": pa.Column(int, pa.Check.in_range(0, 6), nullable=True, coerce=True),
    },
    strict=False,  # the publisher adds columns over time; extras are tolerated
    coerce=True,
    name="nyc_tlc_trip_record",
)


class ContractViolationError(RuntimeError):
    """Raised when the quarantine rate exceeds the configured threshold."""


@dataclass(slots=True)
class ValidationReport:
    """Result of validating one partition against the contract."""

    total_rows: int
    valid_rows: int
    quarantined_rows: int
    failure_counts: dict[str, int] = field(default_factory=dict)

    @property
    def quarantine_rate(self) -> float:
        return self.quarantined_rows / self.total_rows if self.total_rows else 0.0

    def as_metadata(self) -> dict[str, int | float | str]:
        return {
            "total_rows": self.total_rows,
            "valid_rows": self.valid_rows,
            "quarantined_rows": self.quarantined_rows,
            "quarantine_rate": round(self.quarantine_rate, 6),
            "top_failures": ", ".join(
                f"{check}={count}"
                for check, count in sorted(self.failure_counts.items(), key=lambda kv: -kv[1])[:5]
            )
            or "none",
        }


def validate_trips(
    frame: pd.DataFrame,
    *,
    threshold: float = DEFAULT_QUARANTINE_THRESHOLD,
) -> tuple[pd.DataFrame, pd.DataFrame, ValidationReport]:
    """Split ``frame`` into conforming and quarantined rows.

    Args:
        frame: Raw trip records read from the bronze layer.
        threshold: Maximum tolerated fraction of failing rows.

    Returns:
        ``(valid, quarantined, report)``.

    Raises:
        ContractViolationError: The quarantine rate exceeded ``threshold``.
    """
    total = len(frame)
    if total == 0:
        raise ContractViolationError(
            "partition is empty; refusing to publish an empty silver table"
        )

    try:
        valid = TripRecordSchema.validate(frame, lazy=True)
        report = ValidationReport(total_rows=total, valid_rows=total, quarantined_rows=0)
        log.info("contract.pass", **report.as_metadata())
        return valid, frame.iloc[0:0], report
    except pa.errors.SchemaErrors as errors:
        failure_cases = errors.failure_cases
        bad_index = (
            failure_cases["index"].dropna().astype("int64").unique()
            if "index" in failure_cases
            else []
        )
        counts = failure_cases.groupby("check").size().to_dict() if len(failure_cases) else {}

    mask = frame.index.isin(bad_index)
    quarantined = frame[mask]
    valid = frame[~mask]
    report = ValidationReport(
        total_rows=total,
        valid_rows=len(valid),
        quarantined_rows=len(quarantined),
        failure_counts={str(k): int(v) for k, v in counts.items()},
    )

    if report.quarantine_rate > threshold:
        log.error("contract.fail", threshold=threshold, **report.as_metadata())
        raise ContractViolationError(
            f"quarantine rate {report.quarantine_rate:.2%} exceeds threshold {threshold:.2%}"
        )

    log.warning("contract.quarantine", threshold=threshold, **report.as_metadata())
    return valid, quarantined, report
