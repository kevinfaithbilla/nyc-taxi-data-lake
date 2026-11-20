"""Processed -> curated: business-ready aggregate tables for analytics and the dashboard."""

from __future__ import annotations

import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pipeline import config
from pipeline.storage import LakeStorage

log = logging.getLogger(__name__)


def daily_trip_metrics(trips: DataFrame) -> DataFrame:
    return (
        trips.groupBy("pickup_date", "pickup_day_of_week", "is_weekend")
        .agg(
            F.count("*").alias("trips"),
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
            F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
            F.round(F.avg("trip_distance"), 2).alias("avg_distance_miles"),
            F.round(F.avg("trip_duration_min"), 2).alias("avg_duration_min"),
            F.round(F.avg("avg_speed_mph"), 2).alias("avg_speed_mph"),
            F.round(F.avg("tip_pct"), 2).alias("avg_tip_pct"),
            F.round(F.sum("passenger_count"), 0).cast("long").alias("passengers"),
        )
        .orderBy("pickup_date")
    )


def zone_hourly_demand(trips: DataFrame) -> DataFrame:
    return (
        trips.groupBy("pickup_borough", "pickup_zone", "pickup_hour")
        .agg(
            F.count("*").alias("trips"),
            F.round(F.avg("total_amount"), 2).alias("avg_total_amount"),
            F.round(F.avg("trip_duration_min"), 2).alias("avg_duration_min"),
        )
        .orderBy("pickup_borough", "pickup_zone", "pickup_hour")
    )


def payment_type_summary(trips: DataFrame) -> DataFrame:
    return (
        trips.groupBy("payment_type", "payment_type_desc")
        .agg(
            F.count("*").alias("trips"),
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
            F.round(F.avg("tip_pct"), 2).alias("avg_tip_pct"),
        )
        .orderBy(F.desc("trips"))
    )


BUILDERS = {
    "daily_trip_metrics": daily_trip_metrics,
    "zone_hourly_demand": zone_hourly_demand,
    "payment_type_summary": payment_type_summary,
}


def run_curate(year: int, month: int, spark: SparkSession,
               storage: LakeStorage | None = None) -> dict:
    storage = storage or LakeStorage()
    trips = spark.read.parquet(storage.spark_uri(
        config.partition_path(config.PROCESSED, config.PROCESSED_TRIPS_DATASET, year, month)
    )).cache()

    row_counts = {}
    for table, build in BUILDERS.items():
        out = storage.spark_uri(config.partition_path(config.CURATED, table, year, month))
        df = build(trips)
        df.coalesce(1).write.mode("overwrite").parquet(out)
        row_counts[table] = spark.read.parquet(out).count()
        log.info("Curated %s: %d rows", table, row_counts[table])

    trips.unpersist()
    return {"curated_tables": row_counts}
