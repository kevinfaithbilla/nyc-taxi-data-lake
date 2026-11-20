"""NYC Taxi batch data lake pipeline.

One DAG run per month (catchup backfills every month between PIPELINE_START and PIPELINE_END):

    create_lake ─┬─ ingest_zone_lookup ─┐
                 └─ ingest_trips ───────┴─ transform ─ quality_checks ─ build_curated ─ publish_metrics
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException
from airflow.operators.python import get_current_context

from pipeline import jobs
from pipeline.ingest import SourceNotAvailableError
from pipeline.quality import DataQualityError

START = datetime.fromisoformat(os.getenv("PIPELINE_START", "2024-01-01"))
END = datetime.fromisoformat(os.getenv("PIPELINE_END", "2024-03-01"))

default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(hours=1),
}


def _year_month() -> tuple[int, int]:
    """The month this run is responsible for (the start of its data interval)."""
    interval_start = get_current_context()["data_interval_start"]
    return interval_start.year, interval_start.month


@dag(
    dag_id="nyc_taxi_batch_pipeline",
    description="Monthly ETL: TLC -> raw -> processed (PySpark) -> quality gate -> curated",
    schedule="@monthly",
    start_date=START,
    end_date=END,
    catchup=True,
    max_active_runs=1,
    default_args=default_args,
    tags=["nyc-taxi", "spark", "data-lake"],
    doc_md=__doc__,
)
def nyc_taxi_batch_pipeline():
    @task
    def create_lake() -> None:
        jobs.create_lake()

    @task
    def ingest_zone_lookup() -> dict:
        return jobs.ingest_reference()

    @task
    def ingest_trips() -> dict:
        year, month = _year_month()
        try:
            return jobs.ingest(year, month)
        except SourceNotAvailableError as exc:  # retrying won't help: not published yet
            raise AirflowFailException(str(exc)) from exc

    @task
    def transform(ingest_result: dict) -> dict:
        year, month = _year_month()
        return jobs.transform(year, month)

    @task
    def quality_checks(transform_result: dict) -> dict:
        year, month = _year_month()
        try:
            return jobs.quality(year, month, transform_result["raw_rows"])
        except DataQualityError as exc:  # bad data won't fix itself on retry
            raise AirflowFailException(str(exc)) from exc

    @task
    def build_curated(quality_result: dict) -> dict:
        year, month = _year_month()
        return jobs.curate(year, month)

    @task
    def publish_metrics(ingest_result: dict, transform_result: dict,
                        quality_result: dict, curate_result: dict) -> dict:
        year, month = _year_month()
        return jobs.publish_metrics(year, month, ingest_result, transform_result,
                                    quality_result, curate_result)

    lake = create_lake()
    zones = ingest_zone_lookup()
    raw = ingest_trips()
    lake >> [zones, raw]

    processed = transform(raw)
    zones >> processed
    dq = quality_checks(processed)
    curated = build_curated(dq)
    publish_metrics(raw, processed, dq, curated)


nyc_taxi_batch_pipeline()
