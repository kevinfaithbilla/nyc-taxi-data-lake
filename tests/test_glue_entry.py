"""The AWS Glue entry point: argument handling and step-to-step hand-off through the lake."""

import os
from datetime import date

import pytest

from generate_sample_data import generate_month, write_zone_lookup
from pipeline import config
from pipeline.config import Settings
from pipeline.glue_entry import main, parse_args, resolve_year_month
from pipeline.storage import LakeStorage


def test_explicit_month_is_used():
    assert resolve_year_month("2024", "03") == (2024, 3)


@pytest.mark.parametrize("today, expected", [
    (date(2026, 11, 20), (2026, 9)),
    (date(2026, 2, 5), (2025, 12)),
    (date(2026, 1, 5), (2025, 11)),
])
def test_auto_month_accounts_for_tlc_publication_lag(today, expected):
    assert resolve_year_month("auto", "auto", today) == expected


def test_glue_parameters_become_environment(monkeypatch):
    # register these with monkeypatch first so they are restored after the test
    for name in ("LAKE_BUCKET", "PIPELINE_RUNTIME"):
        monkeypatch.setenv(name, "placeholder")
    args = parse_args(["--JOB_NAME", "x", "--year", "2024", "--month", "02",
                       "--LAKE_BUCKET", "my-lake", "--PIPELINE_RUNTIME", "glue"])
    assert (args.year, args.month) == ("2024", "02")
    assert os.environ["LAKE_BUCKET"] == "my-lake"
    assert os.environ["PIPELINE_RUNTIME"] == "glue"


def test_glue_runtime_uses_native_s3_scheme():
    storage = LakeStorage(Settings(lake_root=None, lake_bucket="b", runtime="glue"))
    assert storage.spark_uri("raw/x") == "s3://b/raw/x"


def test_all_glue_steps_chain_through_the_lake(spark, tmp_path, monkeypatch):
    source = tmp_path / "source"
    write_zone_lookup(source)
    path = source / "trip-data" / "yellow_tripdata_2024-05.parquet"
    path.parent.mkdir(parents=True)
    generate_month(2024, 5, rows=3_000).to_parquet(path, index=False)
    monkeypatch.setenv("LAKE_ROOT", str(tmp_path / "lake"))
    monkeypatch.setenv("TLC_BASE_URL", "placeholder")  # restored after the test

    argv = ["--year", "2024", "--month", "05", "--TLC_BASE_URL", f"file://{source}"]
    for step in ("ingest", "transform", "quality", "curate"):
        main(step, argv)
    metrics = main("publish", argv)

    assert metrics["checks_passed"] == metrics["checks_total"]
    assert metrics["clean_rows"] > 0
    lake = LakeStorage()
    assert lake.exists(config.metrics_key(2024, 5))
    assert lake.exists(config.step_result_key(2024, 5, "transform"))
