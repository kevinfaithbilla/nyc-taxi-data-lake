"""Data quality gate on the processed layer.

Every check produces a result row; any failed *critical* check raises DataQualityError,
which fails the Airflow task and stops bad data from reaching the curated layer.
"""

from __future__ import annotations

import logging
from dataclasses import asdict, dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pipeline import config
from pipeline.storage import LakeStorage
from pipeline.transform import (
    DEDUP_KEY,
    MAX_DURATION_MIN,
    MIN_DURATION_MIN,
    month_bounds,
)

log = logging.getLogger(__name__)

NOT_NULL_COLUMNS = [
    "pickup_ts", "dropoff_ts", "pickup_location_id", "dropoff_location_id",
    "trip_distance", "fare_amount", "total_amount", "pickup_date",
]


class DataQualityError(RuntimeError):
    pass


@dataclass
class CheckResult:
    name: str
    passed: bool
    observed: float | int | str
    expected: str
    critical: bool = True


def run_checks(df: DataFrame, year: int, month: int, raw_rows: int,
               min_retention_ratio: float) -> list[CheckResult]:
    start, end = month_bounds(year, month)
    row_count = df.count()
    results = [
        CheckResult("row_count_positive", row_count > 0, row_count, "> 0"),
    ]

    null_counts = df.select(
        [F.sum(F.col(c).isNull().cast("int")).alias(c) for c in NOT_NULL_COLUMNS]
    ).first().asDict()
    for col, nulls in null_counts.items():
        nulls = nulls or 0
        results.append(CheckResult(f"not_null__{col}", nulls == 0, nulls, "0 nulls"))

    stats = df.agg(
        F.sum((F.col("fare_amount") < 0).cast("int")).alias("negative_fares"),
        F.sum(((F.col("pickup_ts") < F.lit(start)) | (F.col("pickup_ts") >= F.lit(end)))
              .cast("int")).alias("out_of_month"),
        F.sum((~F.col("trip_duration_min").between(MIN_DURATION_MIN, MAX_DURATION_MIN))
              .cast("int")).alias("bad_durations"),
        F.sum((F.col("pickup_zone") == "Unknown").cast("int")).alias("unknown_zones"),
    ).first().asDict()
    results += [
        CheckResult("no_negative_fares", (stats["negative_fares"] or 0) == 0,
                    stats["negative_fares"] or 0, "0 rows"),
        CheckResult("pickups_within_month", (stats["out_of_month"] or 0) == 0,
                    stats["out_of_month"] or 0, "0 rows"),
        CheckResult("duration_in_range", (stats["bad_durations"] or 0) == 0,
                    stats["bad_durations"] or 0,
                    f"all between {MIN_DURATION_MIN:g} and {MAX_DURATION_MIN:g} min"),
    ]

    duplicates = row_count - df.dropDuplicates(DEDUP_KEY).count()
    results.append(CheckResult("no_duplicate_trips", duplicates == 0, duplicates, "0 rows"))

    retention = row_count / raw_rows if raw_rows else 0.0
    results.append(CheckResult("retention_ratio", retention >= min_retention_ratio,
                               round(retention, 4), f">= {min_retention_ratio}"))

    unknown_share = (stats["unknown_zones"] or 0) / row_count if row_count else 0.0
    results.append(CheckResult("unknown_zone_share", unknown_share <= 0.02,
                               round(unknown_share, 4), "<= 0.02", critical=False))
    return results


def run_quality_checks(year: int, month: int, raw_rows: int, spark: SparkSession,
                       storage: LakeStorage | None = None) -> dict:
    storage = storage or LakeStorage()
    path = storage.spark_uri(
        config.partition_path(config.PROCESSED, config.PROCESSED_TRIPS_DATASET, year, month)
    )
    results = run_checks(spark.read.parquet(path), year, month, raw_rows,
                         storage.settings.min_retention_ratio)

    for r in results:
        level = logging.INFO if r.passed else (logging.ERROR if r.critical else logging.WARNING)
        log.log(level, "[%s] %s observed=%s expected=%s",
                "PASS" if r.passed else "FAIL", r.name, r.observed, r.expected)

    summary = {
        "checks_total": len(results),
        "checks_passed": sum(r.passed for r in results),
        "checks": [asdict(r) for r in results],
    }
    failed = [r.name for r in results if r.critical and not r.passed]
    if failed:
        raise DataQualityError(f"Critical data quality checks failed: {failed}")
    return summary
