"""Run the pipeline without Airflow.

    python -m pipeline.cli --start 2024-01 --end 2024-03
"""

from __future__ import annotations

import argparse
import json
import logging

from pipeline.jobs import run_month


def month_range(start: str, end: str) -> list[tuple[int, int]]:
    sy, sm = (int(x) for x in start.split("-"))
    ey, em = (int(x) for x in end.split("-"))
    months = []
    y, m = sy, sm
    while (y, m) <= (ey, em):
        months.append((y, m))
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return months


def main() -> None:
    parser = argparse.ArgumentParser(description="NYC Taxi data lake pipeline")
    parser.add_argument("--start", required=True, help="first month, YYYY-MM")
    parser.add_argument("--end", help="last month, YYYY-MM (defaults to --start)")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    for year, month in month_range(args.start, args.end or args.start):
        metrics = run_month(year, month)
        summary = {k: metrics[k] for k in ("raw_rows", "clean_rows", "retention_ratio",
                                           "checks_passed", "checks_total", "pipeline_seconds")}
        print(json.dumps({"month": f"{year}-{month:02d}", **summary}))


if __name__ == "__main__":
    main()
