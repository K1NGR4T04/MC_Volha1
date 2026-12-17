"""Bronze ingestion for HR domain (`employees` CSV and `timesheets` Parquet)."""

from __future__ import annotations

import argparse

from pyspark.sql import SparkSession

from spark_jobs.common.bronze_io import all_string_schema, ingest_daily
from spark_jobs.common.spark_session import get_spark_session

EMPLOYEES_SCHEMA = all_string_schema(
    "emp_id",
    "full_name",
    "department",
    "role",
    "seniority_level",
    "hourly_rate_eur",
    "hire_date",
    "last_promotion_date",
    "work_mode",
    "distance_km",
    "manager_id",
    "is_active",
    "termination_date",
    "churn_type",
    "snapshot_date",
)


def run(
    spark: SparkSession,
    batch_date: str,
    landing_root: str | None = None,
    lakehouse_root: str | None = None,
) -> None:
    common = dict(batch_date=batch_date, landing_root=landing_root, lakehouse_root=lakehouse_root)
    ingest_daily(
        spark,
        table="employees",
        fmt="csv",
        ext="csv",
        schema=EMPLOYEES_SCHEMA,
        options={"header": "true"},
        **common,
    )
    ingest_daily(spark, table="timesheets", fmt="parquet", ext="parquet", **common)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Ingest HR datasets into Bronze Delta.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--landing-root", default=None, help="Override Landing Zone path.")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("bronze-ingest-hr")
    try:
        run(spark, args.batch_date, args.landing_root, args.lakehouse_root)
    finally:
        spark.stop()
