"""Entry point for AWS Glue jobs (one Glue job per pipeline step).

Glue passes job parameters as command-line arguments (``--year 2024 --month 01
--LAKE_BUCKET my-bucket ...``). Each step saves its result to S3 so the next Glue job,
started by AWS Step Functions, can read it, the same role XCom plays in Airflow.

``--year auto --month auto`` (used by the monthly EventBridge schedule) resolves to the month
two months back, because the TLC publishes trip data with roughly a two-month delay.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from datetime import date

from pipeline import config, jobs
from pipeline.storage import LakeStorage

log = logging.getLogger(__name__)

STEPS = ("ingest", "transform", "quality", "curate", "publish")
ENV_PARAMS = ("LAKE_BUCKET", "TLC_BASE_URL", "MIN_RETENTION_RATIO", "PIPELINE_RUNTIME",
              "AWS_DEFAULT_REGION")
PUBLISH_INPUTS = ("ingest", "transform", "quality", "curate")
TLC_PUBLICATION_LAG_MONTHS = 2


def resolve_year_month(year: str, month: str, today: date | None = None) -> tuple[int, int]:
    if year != "auto" and month != "auto":
        return int(year), int(month)
    today = today or date.today()
    index = today.year * 12 + (today.month - 1) - TLC_PUBLICATION_LAG_MONTHS
    return index // 12, index % 12 + 1


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(allow_abbrev=False)
    parser.add_argument("--year", default="auto")
    parser.add_argument("--month", default="auto")
    for name in ENV_PARAMS:
        parser.add_argument(f"--{name}")
    args, _ = parser.parse_known_args(argv)  # ignore Glue's own args (--JOB_NAME, ...)
    for name in ENV_PARAMS:
        value = getattr(args, name)
        if value:
            os.environ[name] = value
    return args


def run_step(step: str, year: int, month: int, storage: LakeStorage | None = None) -> dict:
    storage = storage or LakeStorage()

    def previous(name: str) -> dict:
        return storage.get_json(config.step_result_key(year, month, name))

    if step == "ingest":
        jobs.create_lake()
        jobs.ingest_reference()
        result = jobs.ingest(year, month)
    elif step == "transform":
        result = jobs.transform(year, month)
    elif step == "quality":
        result = jobs.quality(year, month, previous("transform")["raw_rows"])
    elif step == "curate":
        result = jobs.curate(year, month)
    elif step == "publish":
        result = jobs.publish_metrics(year, month, *(previous(s) for s in PUBLISH_INPUTS))
    else:
        raise ValueError(f"Unknown step {step!r}; expected one of {STEPS}")

    storage.put_json(config.step_result_key(year, month, step), result)
    return result


def main(step: str, argv: list[str] | None = None) -> dict:
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    args = parse_args(sys.argv[1:] if argv is None else argv)
    year, month = resolve_year_month(args.year, args.month)
    log.info("Running step %s for %d-%02d", step, year, month)
    return run_step(step, year, month)
