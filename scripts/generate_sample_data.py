"""Generate a synthetic month of yellow-taxi data in the exact TLC file layout.

Useful for offline development and tests. Point the pipeline at it with
    TLC_BASE_URL=file:///absolute/path/to/output

The data intentionally contains dirty rows (negative fares, zero distances, out-of-month
pickups, duplicates, ...) so the cleaning rules and quality checks have something to catch.

    python scripts/generate_sample_data.py --year 2024 --month 1 --rows 200000 --out data/sample
"""

from __future__ import annotations

import argparse
from pathlib import Path

import numpy as np
import pandas as pd

BOROUGHS = ["Manhattan", "Queens", "Brooklyn", "Bronx", "Staten Island", "EWR"]


def write_zone_lookup(out: Path) -> None:
    rng = np.random.default_rng(0)
    ids = np.arange(1, 266)
    boroughs = np.where(ids <= 263, rng.choice(BOROUGHS[:5], size=len(ids),
                                                p=[0.3, 0.25, 0.25, 0.15, 0.05]), "Unknown")
    boroughs[0] = "EWR"
    zones = pd.DataFrame({
        "LocationID": ids,
        "Borough": boroughs,
        "Zone": [f"Sample Zone {i}" if i <= 263 else "N/A" for i in ids],
        "service_zone": np.where(boroughs == "Manhattan", "Yellow Zone", "Boro Zone"),
    })
    path = out / "misc" / "taxi_zone_lookup.csv"
    path.parent.mkdir(parents=True, exist_ok=True)
    zones.to_csv(path, index=False)


def generate_month(year: int, month: int, rows: int, seed: int = 42) -> pd.DataFrame:
    rng = np.random.default_rng(seed + year * 100 + month)
    start = pd.Timestamp(year=year, month=month, day=1)
    end = start + pd.offsets.MonthBegin(1)
    span = (end - start).total_seconds()

    pickup = start + pd.to_timedelta(rng.uniform(0, span, rows), unit="s")
    duration_min = np.clip(rng.lognormal(mean=2.6, sigma=0.55, size=rows), 2, 180)
    distance = np.round(np.clip(duration_min / 60 * rng.normal(12, 4, rows), 0.2, 60), 2)
    fare = np.round(3.0 + distance * 2.5 + duration_min * 0.7, 2)
    tip = np.round(np.where(rng.random(rows) < 0.7, fare * rng.uniform(0.1, 0.3, rows), 0), 2)

    df = pd.DataFrame({
        "VendorID": rng.choice([1, 2], rows).astype("int32"),
        "tpep_pickup_datetime": pickup.astype("datetime64[us]"),
        "tpep_dropoff_datetime": (pickup + pd.to_timedelta(duration_min, unit="m"))
        .astype("datetime64[us]"),
        "passenger_count": rng.choice([1, 1, 1, 2, 2, 3, 4, 5, 6], rows).astype("float64"),
        "trip_distance": distance,
        "RatecodeID": np.ones(rows, dtype="float64"),
        "store_and_fwd_flag": rng.choice(["N", "Y"], rows, p=[0.99, 0.01]),
        "PULocationID": rng.integers(1, 264, rows).astype("int32"),
        "DOLocationID": rng.integers(1, 264, rows).astype("int32"),
        "payment_type": rng.choice([1, 2, 3, 4, 0], rows, p=[0.75, 0.18, 0.02, 0.01, 0.04])
        .astype("int64"),
        "fare_amount": fare,
        "extra": 1.0,
        "mta_tax": 0.5,
        "tip_amount": tip,
        "tolls_amount": 0.0,
        "improvement_surcharge": 1.0,
        "congestion_surcharge": 2.5,
        "Airport_fee": 0.0,
    })
    df["total_amount"] = df[["fare_amount", "extra", "mta_tax", "tip_amount",
                             "tolls_amount", "improvement_surcharge",
                             "congestion_surcharge"]].sum(axis=1).round(2)

    # ---- inject realistic data problems (~6% of rows) --------------------------------
    def pick(share: float) -> np.ndarray:
        return rng.choice(rows, int(rows * share), replace=False)

    df.loc[pick(0.010), "fare_amount"] *= -1                       # refunds / bad meters
    df.loc[pick(0.010), "trip_distance"] = 0.0                     # zero-distance trips
    df.loc[pick(0.010), "passenger_count"] = 0                     # 0 passengers
    df.loc[pick(0.010), "passenger_count"] = np.nan                # missing passenger count
    idx = pick(0.005)
    df.loc[idx, "tpep_pickup_datetime"] -= pd.Timedelta(days=40)   # late-arriving old trips
    df.loc[idx, "tpep_dropoff_datetime"] -= pd.Timedelta(days=40)
    idx = pick(0.005)
    df.loc[idx, "tpep_dropoff_datetime"] = df.loc[idx, "tpep_pickup_datetime"]  # 0 duration
    idx = pick(0.003)
    df.loc[idx, "tpep_dropoff_datetime"] = df.loc[idx, "tpep_pickup_datetime"] + pd.Timedelta(hours=9)
    df.loc[pick(0.002), "trip_distance"] = 450.0                   # GPS glitches
    dupes = df.loc[pick(0.005)]                                    # duplicate records
    return pd.concat([df, dupes], ignore_index=True)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--year", type=int, required=True)
    parser.add_argument("--month", type=int, required=True)
    parser.add_argument("--months", type=int, default=1, help="number of consecutive months")
    parser.add_argument("--rows", type=int, default=200_000)
    parser.add_argument("--out", default="data/sample")
    args = parser.parse_args()

    out = Path(args.out).resolve()
    write_zone_lookup(out)
    y, m = args.year, args.month
    for _ in range(args.months):
        df = generate_month(y, m, args.rows)
        path = out / "trip-data" / f"yellow_tripdata_{y:04d}-{m:02d}.parquet"
        path.parent.mkdir(parents=True, exist_ok=True)
        df.to_parquet(path, index=False)
        print(f"wrote {len(df):,} rows -> {path}")
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    print(f"\nUse it with:  TLC_BASE_URL=file://{out}")


if __name__ == "__main__":
    main()
