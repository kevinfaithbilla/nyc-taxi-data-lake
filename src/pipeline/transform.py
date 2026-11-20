"""Raw -> processed: standardise schema, apply cleaning rules, deduplicate, enrich with zones."""

from __future__ import annotations

import logging
from datetime import datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from pipeline import config
from pipeline.storage import LakeStorage

log = logging.getLogger(__name__)

# Source column -> (clean name, type). Spark resolves column names case-insensitively,
# which absorbs TLC's naming drift (e.g. "Airport_fee" vs "airport_fee").
SOURCE_SCHEMA: dict[str, tuple[str, T.DataType]] = {
    "VendorID": ("vendor_id", T.IntegerType()),
    "tpep_pickup_datetime": ("pickup_ts", T.TimestampType()),
    "tpep_dropoff_datetime": ("dropoff_ts", T.TimestampType()),
    "passenger_count": ("passenger_count", T.IntegerType()),
    "trip_distance": ("trip_distance", T.DoubleType()),
    "RatecodeID": ("rate_code_id", T.IntegerType()),
    "store_and_fwd_flag": ("store_and_fwd_flag", T.StringType()),
    "PULocationID": ("pickup_location_id", T.IntegerType()),
    "DOLocationID": ("dropoff_location_id", T.IntegerType()),
    "payment_type": ("payment_type", T.IntegerType()),
    "fare_amount": ("fare_amount", T.DoubleType()),
    "extra": ("extra", T.DoubleType()),
    "mta_tax": ("mta_tax", T.DoubleType()),
    "tip_amount": ("tip_amount", T.DoubleType()),
    "tolls_amount": ("tolls_amount", T.DoubleType()),
    "improvement_surcharge": ("improvement_surcharge", T.DoubleType()),
    "total_amount": ("total_amount", T.DoubleType()),
    "congestion_surcharge": ("congestion_surcharge", T.DoubleType()),
    "airport_fee": ("airport_fee", T.DoubleType()),
}
REQUIRED_SOURCE_COLUMNS = {
    "tpep_pickup_datetime", "tpep_dropoff_datetime", "PULocationID", "DOLocationID",
    "trip_distance", "fare_amount", "total_amount",
}

PAYMENT_TYPES = {
    0: "Flex Fare", 1: "Credit Card", 2: "Cash", 3: "No Charge",
    4: "Dispute", 5: "Unknown", 6: "Voided Trip",
}

# Cleaning thresholds
MIN_DURATION_MIN = 1.0
MAX_DURATION_MIN = 360.0
MAX_DISTANCE_MILES = 200.0
MAX_FARE = 1000.0
MAX_SPEED_MPH = 80.0
MIN_PASSENGERS, MAX_PASSENGERS = 1, 8

DEDUP_KEY = [
    "vendor_id", "pickup_ts", "dropoff_ts", "pickup_location_id",
    "dropoff_location_id", "total_amount",
]


def standardize(raw: DataFrame) -> DataFrame:
    """Select, rename and cast source columns; add missing optional columns as nulls."""
    available = {c.lower() for c in raw.columns}
    missing_required = {c for c in REQUIRED_SOURCE_COLUMNS if c.lower() not in available}
    if missing_required:
        raise ValueError(f"Raw data is missing required columns: {sorted(missing_required)}")
    cols = []
    for source, (target, dtype) in SOURCE_SCHEMA.items():
        if source.lower() in available:
            cols.append(F.col(source).cast(dtype).alias(target))
        else:
            cols.append(F.lit(None).cast(dtype).alias(target))
    return raw.select(*cols)


def month_bounds(year: int, month: int) -> tuple[datetime, datetime]:
    start = datetime(year, month, 1)
    end = datetime(year + (month == 12), month % 12 + 1, 1)
    return start, end


def add_rejection_reason(df: DataFrame, year: int, month: int) -> DataFrame:
    """Tag every row with the first cleaning rule it breaks (null = row is valid)."""
    start, end = month_bounds(year, month)
    duration_min = (F.unix_timestamp("dropoff_ts") - F.unix_timestamp("pickup_ts")) / 60.0
    speed = F.col("trip_distance") / (duration_min / 60.0)

    reason = (
        F.when(F.col("pickup_ts").isNull() | F.col("dropoff_ts").isNull(), "missing_timestamp")
        .when(
            F.col("pickup_location_id").isNull() | F.col("dropoff_location_id").isNull(),
            "missing_location",
        )
        .when((F.col("pickup_ts") < F.lit(start)) | (F.col("pickup_ts") >= F.lit(end)),
              "pickup_outside_month")
        .when(F.col("dropoff_ts") <= F.col("pickup_ts"), "non_positive_duration")
        .when((duration_min < MIN_DURATION_MIN) | (duration_min > MAX_DURATION_MIN),
              "duration_out_of_range")
        .when(F.col("trip_distance").isNull() | (F.col("trip_distance") <= 0)
              | (F.col("trip_distance") > MAX_DISTANCE_MILES), "invalid_distance")
        .when(F.col("fare_amount").isNull() | F.col("total_amount").isNull()
              | (F.col("fare_amount") < 0) | (F.col("total_amount") < 0)
              | (F.col("fare_amount") > MAX_FARE), "invalid_fare")
        .when(F.col("passenger_count").isNotNull()
              & ~F.col("passenger_count").between(MIN_PASSENGERS, MAX_PASSENGERS),
              "invalid_passenger_count")
        .when(speed > MAX_SPEED_MPH, "unrealistic_speed")
    )
    return df.withColumn("reject_reason", reason)


def enrich(df: DataFrame, zones: DataFrame) -> DataFrame:
    """Add derived metrics, time attributes, payment description and pickup/dropoff zones."""
    duration_min = (F.unix_timestamp("dropoff_ts") - F.unix_timestamp("pickup_ts")) / 60.0
    payment_map = F.create_map(*[F.lit(x) for kv in PAYMENT_TYPES.items() for x in kv])

    zones = zones.select(
        F.col("LocationID").cast("int").alias("location_id"),
        F.col("Borough").alias("borough"),
        F.col("Zone").alias("zone"),
    )
    pu = zones.select(
        F.col("location_id").alias("pickup_location_id"),
        F.col("borough").alias("pickup_borough"),
        F.col("zone").alias("pickup_zone"),
    )
    do = zones.select(
        F.col("location_id").alias("dropoff_location_id"),
        F.col("borough").alias("dropoff_borough"),
        F.col("zone").alias("dropoff_zone"),
    )

    enriched = (
        df.withColumn("trip_duration_min", F.round(duration_min, 2))
        .withColumn("avg_speed_mph", F.round(F.col("trip_distance") / (duration_min / 60.0), 2))
        .withColumn(
            "tip_pct",
            F.when(F.col("fare_amount") > 0,
                   F.round(F.col("tip_amount") / F.col("fare_amount") * 100, 2)),
        )
        .withColumn("pickup_date", F.to_date("pickup_ts"))
        .withColumn("pickup_hour", F.hour("pickup_ts"))
        .withColumn("pickup_day_of_week", F.date_format("pickup_ts", "EEEE"))
        .withColumn("is_weekend", F.dayofweek("pickup_ts").isin(1, 7))
        .withColumn(
            "payment_type_desc", F.coalesce(payment_map[F.col("payment_type")], F.lit("Unknown"))
        )
        .join(F.broadcast(pu), "pickup_location_id", "left")
        .join(F.broadcast(do), "dropoff_location_id", "left")
        .fillna({"pickup_borough": "Unknown", "pickup_zone": "Unknown",
                 "dropoff_borough": "Unknown", "dropoff_zone": "Unknown"})
    )
    ordered = [
        "vendor_id", "pickup_ts", "dropoff_ts", "pickup_date", "pickup_hour",
        "pickup_day_of_week", "is_weekend", "pickup_location_id", "pickup_borough",
        "pickup_zone", "dropoff_location_id", "dropoff_borough", "dropoff_zone",
        "passenger_count", "trip_distance", "trip_duration_min", "avg_speed_mph",
        "rate_code_id", "payment_type", "payment_type_desc", "fare_amount", "extra",
        "mta_tax", "tip_amount", "tip_pct", "tolls_amount", "improvement_surcharge",
        "congestion_surcharge", "airport_fee", "total_amount", "store_and_fwd_flag",
    ]
    return enriched.select(*ordered)


def run_transform(
    year: int, month: int, spark: SparkSession, storage: LakeStorage | None = None
) -> dict:
    """Build the processed layer for one month. Idempotent: re-running overwrites the partition."""
    storage = storage or LakeStorage()
    raw_path = storage.spark_uri(config.raw_trip_key(year, month))
    zones_path = storage.spark_uri(config.zone_lookup_key())
    out_path = storage.spark_uri(
        config.partition_path(config.PROCESSED, config.PROCESSED_TRIPS_DATASET, year, month)
    )

    tagged = add_rejection_reason(standardize(spark.read.parquet(raw_path)), year, month).cache()
    raw_rows = tagged.count()
    reason_counts = {
        r["reject_reason"]: r["count"]
        for r in tagged.where(F.col("reject_reason").isNotNull())
        .groupBy("reject_reason").count().collect()
    }
    valid = tagged.where(F.col("reject_reason").isNull()).drop("reject_reason")
    valid_rows = raw_rows - sum(reason_counts.values())
    deduped = valid.dropDuplicates(DEDUP_KEY)

    zones = spark.read.option("header", True).csv(zones_path)
    processed = enrich(deduped, zones)
    processed.coalesce(4).write.mode("overwrite").parquet(out_path)

    clean_rows = spark.read.parquet(out_path).count()
    tagged.unpersist()
    if clean_rows < valid_rows:
        reason_counts["duplicate"] = valid_rows - clean_rows

    rejected = raw_rows - clean_rows
    metrics = {
        "year": year,
        "month": month,
        "raw_rows": raw_rows,
        "clean_rows": clean_rows,
        "rejected_rows": rejected,
        "retention_ratio": round(clean_rows / raw_rows, 4) if raw_rows else 0.0,
        "rejections_by_reason": dict(sorted(reason_counts.items(), key=lambda kv: -kv[1])),
        "processed_path": out_path,
    }
    log.info("Transform %d-%02d: %s raw -> %s clean (%.1f%% kept)", year, month,
             f"{raw_rows:,}", f"{clean_rows:,}", 100 * metrics["retention_ratio"])
    return metrics
