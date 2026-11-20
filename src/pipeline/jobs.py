"""Task entry points shared by the Airflow DAG and the command-line runner.

Each function handles one pipeline step for one month and returns a small JSON-serialisable
dict (passed between Airflow tasks through XCom).
"""

from __future__ import annotations

import logging
import time
from datetime import UTC, datetime

from pipeline import config
from pipeline.curate import run_curate
from pipeline.ingest import ingest_trips, ingest_zone_lookup
from pipeline.quality import run_quality_checks
from pipeline.spark_session import get_spark
from pipeline.storage import LakeStorage
from pipeline.transform import run_transform

log = logging.getLogger(__name__)


def _timed(fn, *args, **kwargs) -> tuple[dict, float]:
    start = time.perf_counter()
    result = fn(*args, **kwargs)
    return result, round(time.perf_counter() - start, 1)


def create_lake() -> None:
    LakeStorage().ensure_bucket()


def ingest_reference() -> dict:
    return ingest_zone_lookup()


def ingest(year: int, month: int) -> dict:
    result, secs = _timed(ingest_trips, year, month)
    return {**result, "ingest_seconds": secs}


def transform(year: int, month: int) -> dict:
    result, secs = _timed(run_transform, year, month, get_spark("transform"))
    return {**result, "transform_seconds": secs}


def quality(year: int, month: int, raw_rows: int) -> dict:
    result, secs = _timed(run_quality_checks, year, month, raw_rows, get_spark("quality"))
    return {**result, "quality_seconds": secs}


def curate(year: int, month: int) -> dict:
    result, secs = _timed(run_curate, year, month, get_spark("curate"))
    return {**result, "curate_seconds": secs}


def publish_metrics(year: int, month: int, *step_results: dict) -> dict:
    """Write one run-metrics JSON per month to the lake (used by the dashboard and README)."""
    metrics: dict = {"year": year, "month": month,
                     "completed_at": datetime.now(UTC).isoformat()}
    for step in step_results:
        metrics.update(step or {})
    metrics["pipeline_seconds"] = round(
        sum(v for k, v in metrics.items() if k.endswith("_seconds")), 1
    )
    LakeStorage().put_json(config.metrics_key(year, month), metrics)
    log.info("Run metrics for %d-%02d published", year, month)
    return metrics


def run_month(year: int, month: int) -> dict:
    """Run every step for one month sequentially (CLI / local testing without Airflow)."""
    create_lake()
    ingest_reference()
    ing = ingest(year, month)
    trn = transform(year, month)
    dq = quality(year, month, trn["raw_rows"])
    cur = curate(year, month)
    return publish_metrics(year, month, ing, trn, dq, cur)
