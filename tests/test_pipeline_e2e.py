"""End-to-end: synthetic TLC files -> full pipeline -> lake layout, metrics and curated tables."""

import pytest

from generate_sample_data import generate_month, write_zone_lookup
from pipeline import config
from pipeline.config import Settings
from pipeline.curate import run_curate
from pipeline.ingest import SourceNotAvailableError, ingest_trips, ingest_zone_lookup
from pipeline.quality import DataQualityError, run_quality_checks
from pipeline.storage import LakeStorage
from pipeline.transform import run_transform


@pytest.fixture
def storage(tmp_path):
    source = tmp_path / "source"
    write_zone_lookup(source)
    path = source / "trip-data" / "yellow_tripdata_2024-03.parquet"
    path.parent.mkdir(parents=True)
    generate_month(2024, 3, rows=5_000).to_parquet(path, index=False)
    settings = Settings(lake_root=str(tmp_path / "lake"), tlc_base_url=f"file://{source}",
                        min_retention_ratio=0.8)
    lake = LakeStorage(settings)
    lake.ensure_bucket()
    return lake


def test_full_pipeline(spark, storage):
    ingest_zone_lookup(storage)
    ingested = ingest_trips(2024, 3, storage)
    assert storage.exists(config.raw_trip_key(2024, 3))

    metrics = run_transform(2024, 3, spark, storage)
    assert metrics["raw_rows"] == ingested["raw_rows"]
    assert metrics["clean_rows"] + metrics["rejected_rows"] == metrics["raw_rows"]
    assert 0.85 < metrics["retention_ratio"] < 1.0  # sample data has ~6% injected bad rows
    assert "duplicate" in metrics["rejections_by_reason"]

    dq = run_quality_checks(2024, 3, metrics["raw_rows"], spark, storage)
    assert dq["checks_passed"] == dq["checks_total"]

    curated = run_curate(2024, 3, spark, storage)
    assert curated["curated_tables"]["daily_trip_metrics"] == 31
    daily = spark.read.parquet(storage.spark_uri(
        config.partition_path(config.CURATED, "daily_trip_metrics", 2024, 3)))
    assert daily.agg({"trips": "sum"}).first()[0] == metrics["clean_rows"]


def test_rerun_is_idempotent(spark, storage):
    ingest_zone_lookup(storage)
    ingest_trips(2024, 3, storage)
    first = run_transform(2024, 3, spark, storage)
    second = run_transform(2024, 3, spark, storage)
    assert first["clean_rows"] == second["clean_rows"]


def test_quality_gate_blocks_bad_data(spark, storage):
    ingest_zone_lookup(storage)
    ingest_trips(2024, 3, storage)
    metrics = run_transform(2024, 3, spark, storage)
    with pytest.raises(DataQualityError, match="retention_ratio"):
        run_quality_checks(2024, 3, metrics["raw_rows"] * 3, spark, storage)


def test_missing_month_raises_clear_error(storage):
    with pytest.raises(SourceNotAvailableError):
        ingest_trips(2030, 1, storage)
