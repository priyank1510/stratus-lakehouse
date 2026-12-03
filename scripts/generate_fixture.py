"""Generate a deterministic synthetic trip partition.

CI must be able to run the full dbt build without reaching the public CDN: a
test suite that depends on someone else's uptime is a test suite that fails for
reasons nobody on the team can fix. This script writes a Parquet file with the
same schema as the real feed, including a controlled share of the dirty records
the validity rules exist to catch, so the data-quality models have something to
report on.

    python scripts/generate_fixture.py --month 2024-03 --rows 50000
"""

from __future__ import annotations

import argparse
import sys
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd

SEED = 20240301
AIRPORT_ZONES = (132, 138, 1)


def build_frame(month: str, rows: int, *, dirty_share: float = 0.03) -> pd.DataFrame:
    """Return a synthetic trip frame for ``month`` (``YYYY-MM``)."""
    rng = np.random.default_rng(SEED)
    start = datetime.fromisoformat(f"{month}-01")
    days_in_month = ((start.replace(day=28) + timedelta(days=4)).replace(day=1) - start).days

    offsets = rng.integers(0, days_in_month * 24 * 3600, size=rows)
    pickup = pd.to_datetime([start + timedelta(seconds=int(o)) for o in offsets])

    distance = np.abs(rng.lognormal(mean=0.6, sigma=0.9, size=rows)).round(2)
    # Roughly 12 mph average in traffic, with a long tail for highway runs.
    duration_minutes = np.clip(distance / 0.2 + rng.normal(5, 3, size=rows), 1, 240)
    dropoff = pickup + pd.to_timedelta(duration_minutes, unit="m")

    fare = (2.5 + distance * 2.8 + duration_minutes * 0.35).round(2)
    tip = np.where(rng.random(rows) < 0.65, (fare * rng.uniform(0.1, 0.3, rows)).round(2), 0.0)
    tolls = np.where(rng.random(rows) < 0.08, rng.uniform(5, 12, rows).round(2), 0.0)
    surcharge = np.where(rng.random(rows) < 0.8, 2.5, 0.0)

    pickup_zone = rng.choice(np.arange(1, 266), size=rows, p=_zone_weights())
    dropoff_zone = rng.choice(np.arange(1, 266), size=rows, p=_zone_weights())

    frame = pd.DataFrame(
        {
            "VendorID": rng.choice([1, 2], size=rows),
            "tpep_pickup_datetime": pickup,
            "tpep_dropoff_datetime": dropoff,
            "passenger_count": rng.choice([1, 1, 1, 2, 2, 3, 4], size=rows).astype("float64"),
            "trip_distance": distance,
            "RatecodeID": rng.choice([1, 1, 1, 1, 2, 3], size=rows).astype("float64"),
            "store_and_fwd_flag": rng.choice(["N", "Y"], size=rows, p=[0.98, 0.02]),
            "PULocationID": pickup_zone,
            "DOLocationID": dropoff_zone,
            "payment_type": rng.choice([1, 1, 1, 2, 3, 4], size=rows),
            "fare_amount": fare,
            "extra": np.where(rng.random(rows) < 0.3, 1.0, 0.0),
            "mta_tax": np.full(rows, 0.5),
            "tip_amount": tip,
            "tolls_amount": tolls,
            "improvement_surcharge": np.full(rows, 0.3),
            "congestion_surcharge": surcharge,
            "airport_fee": np.where(np.isin(pickup_zone, AIRPORT_ZONES), 1.75, 0.0),
        }
    )
    frame["total_amount"] = (
        frame["fare_amount"]
        + frame["extra"]
        + frame["mta_tax"]
        + frame["tip_amount"]
        + frame["tolls_amount"]
        + frame["improvement_surcharge"]
        + frame["congestion_surcharge"]
        + frame["airport_fee"]
    ).round(2)

    # Cash trips never report a tip; mirror that so tipping tests are meaningful.
    frame.loc[frame["payment_type"] != 1, "tip_amount"] = 0.0

    return _inject_defects(frame, rng, dirty_share)


def _zone_weights() -> np.ndarray:
    """Weight Manhattan and the airports the way the real feed does."""
    weights = np.full(265, 1.0)
    weights[np.arange(230, 264)] = 6.0  # Midtown and the Upper East/West sides
    weights[131] = 12.0  # JFK
    weights[137] = 9.0  # LaGuardia
    return weights / weights.sum()


def _inject_defects(frame: pd.DataFrame, rng: np.random.Generator, share: float) -> pd.DataFrame:
    """Reproduce the defect classes present in the published feed."""
    count = max(int(len(frame) * share), 4)
    index = rng.choice(frame.index, size=count, replace=False)
    quarter = max(count // 4, 1)

    # 1. Clock skew: dropoff recorded before pickup.
    frame.loc[index[:quarter], "tpep_dropoff_datetime"] = frame.loc[
        index[:quarter], "tpep_pickup_datetime"
    ] - pd.Timedelta(minutes=3)

    # 2. GPS dropout: zero distance on a real, charged trip.
    frame.loc[index[quarter : 2 * quarter], "trip_distance"] = 0.0

    # 3. Refund posted against the original trip as a negative total.
    refunds = index[2 * quarter : 3 * quarter]
    frame.loc[refunds, "total_amount"] = -frame.loc[refunds, "total_amount"].abs()
    frame.loc[refunds, "fare_amount"] = -frame.loc[refunds, "fare_amount"].abs()

    # 4. Meter left running: multi-day trip duration.
    overnight = index[3 * quarter :]
    frame.loc[overnight, "tpep_dropoff_datetime"] = frame.loc[
        overnight, "tpep_pickup_datetime"
    ] + pd.Timedelta(days=2)

    return frame


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--month", default="2024-03", help="Target month, YYYY-MM.")
    parser.add_argument("--rows", type=int, default=50_000)
    parser.add_argument("--dataset", default="yellow")
    parser.add_argument(
        "--lake-root",
        default=str(Path(__file__).resolve().parents[1] / "data" / "lake"),
    )
    args = parser.parse_args(argv)

    frame = build_frame(args.month, args.rows)
    target = Path(args.lake_root) / "bronze" / args.dataset / f"month={args.month}" / "data.parquet"
    target.parent.mkdir(parents=True, exist_ok=True)
    frame.to_parquet(target, index=False, compression="zstd")

    print(f"wrote {len(frame):,} rows to {target}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
