"""Central configuration, read from environment variables (see .env.example)."""

from __future__ import annotations

import os
from dataclasses import dataclass, field

# Lake layout: <root>/<layer>/<dataset>/year=YYYY/month=MM/
RAW = "raw"
PROCESSED = "processed"
CURATED = "curated"
METRICS = "_pipeline_metrics"

RAW_TRIPS_DATASET = "yellow_tripdata"
REFERENCE_DATASET = "reference"
PROCESSED_TRIPS_DATASET = "yellow_trips"
CURATED_TABLES = ("daily_trip_metrics", "zone_hourly_demand", "payment_type_summary")
ZONE_LOOKUP_FILE = "taxi_zone_lookup.csv"


def _env(name: str, default: str | None = None) -> str | None:
    value = os.getenv(name, default)
    return value if value not in ("", None) else default


@dataclass(frozen=True)
class Settings:
    """Runtime settings.

    Storage modes:
      * ``LAKE_ROOT`` set (e.g. ``/tmp/lake``)  -> plain local filesystem (tests, quick runs)
      * ``S3_ENDPOINT_URL`` set                 -> S3-compatible store (e.g. a self-hosted S3 server)
      * neither                                  -> real AWS S3
    """

    lake_bucket: str = field(default_factory=lambda: _env("LAKE_BUCKET", "nyc-taxi-lake"))
    lake_root: str | None = field(default_factory=lambda: _env("LAKE_ROOT"))
    s3_endpoint_url: str | None = field(default_factory=lambda: _env("S3_ENDPOINT_URL"))
    aws_region: str = field(default_factory=lambda: _env("AWS_DEFAULT_REGION", "us-east-1"))
    tlc_base_url: str = field(
        default_factory=lambda: _env("TLC_BASE_URL", "https://d37ci6vzurychx.cloudfront.net")
    )
    spark_driver_memory: str = field(default_factory=lambda: _env("SPARK_DRIVER_MEMORY", "1536m"))
    spark_jars: str | None = field(default_factory=lambda: _env("SPARK_JARS"))
    min_retention_ratio: float = field(
        default_factory=lambda: float(_env("MIN_RETENTION_RATIO", "0.80"))
    )
    # "local" = Spark started by this code (Docker/Airflow, tests); "glue" = AWS Glue job
    runtime: str = field(default_factory=lambda: _env("PIPELINE_RUNTIME", "local"))

    @property
    def is_local_fs(self) -> bool:
        return self.lake_root is not None

    @property
    def is_s3(self) -> bool:
        return not self.is_local_fs

    @property
    def is_glue(self) -> bool:
        return self.runtime == "glue"

    @property
    def spark_s3_scheme(self) -> str:
        """Glue reads S3 natively via s3://; open-source Spark needs the S3A connector (s3a://)."""
        return "s3" if self.is_glue else "s3a"


def get_settings() -> Settings:
    return Settings()


def partition_path(layer: str, dataset: str, year: int, month: int) -> str:
    """Relative key prefix for one monthly partition, e.g. processed/yellow_trips/year=2024/month=01"""
    return f"{layer}/{dataset}/year={year:04d}/month={month:02d}"


def raw_trip_key(year: int, month: int) -> str:
    return f"{partition_path(RAW, RAW_TRIPS_DATASET, year, month)}/yellow_tripdata_{year:04d}-{month:02d}.parquet"


def zone_lookup_key() -> str:
    return f"{RAW}/{REFERENCE_DATASET}/{ZONE_LOOKUP_FILE}"


def metrics_key(year: int, month: int) -> str:
    return f"{partition_path(METRICS, 'runs', year, month)}/metrics.json"


def step_result_key(year: int, month: int, step: str) -> str:
    """Per-step result, used to pass data between separate AWS Glue jobs."""
    return f"{partition_path(METRICS, 'runs', year, month)}/steps/{step}.json"
