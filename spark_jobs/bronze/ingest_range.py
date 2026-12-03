"""Run all Bronze ingestion jobs for a date range in a single Spark session.

Idempotent: every daily write replaces only its own `_batch_date`, so re-running
a range (or part of it) never duplicates rows.
"""

from __future__ import annotations

import argparse
import time
from datetime import date, timedelta

from spark_jobs.bronze import (
    ingest_clients,
    ingest_crm_surveys,
    ingest_finance,
    ingest_hr,
    ingest_reference,
)
from spark_jobs.common.spark_session import get_spark_session


def daterange(start: date, end: date):
    d = start
    while d <= end:
        yield d
        d += timedelta(days=1)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Bronze ingestion for a date range.")
    parser.add_argument("--start-date", required=True, help="First batch date (YYYY-MM-DD).")
    parser.add_argument("--end-date", required=True, help="Last batch date (YYYY-MM-DD).")
    parser.add_argument("--landing-root", default=None)
    parser.add_argument("--lakehouse-root", default=None)
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    start, end = date.fromisoformat(args.start_date), date.fromisoformat(args.end_date)
    roots = dict(landing_root=args.landing_root, lakehouse_root=args.lakehouse_root)

    spark = get_spark_session("bronze-ingest-range")
    try:
        # Full-load reference tables: once per run.
        ingest_clients.ingest_clients(spark, start.isoformat(), **roots)
        ingest_reference.run(spark, start.isoformat(), **roots)

        for d in daterange(start, end):
            t0 = time.time()
            bd = d.isoformat()
            ingest_hr.run(spark, bd, **roots)
            ingest_finance.run(spark, bd, **roots)
            ingest_crm_surveys.run(spark, bd, **roots)
            print(f"=== {bd} done in {time.time() - t0:.0f}s")
    finally:
        spark.stop()
