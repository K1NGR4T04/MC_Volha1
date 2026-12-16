"""Bronze ingestion for Finance domain (`fx_rates`, `invoices`, `expenses`).

`fx_rates` is delivered on weekdays only, so a missing weekend file is skipped,
not treated as a failure. `issued_at` / `paid_at` stay raw strings in Bronze.
"""

from __future__ import annotations

import argparse

from pyspark.sql import SparkSession
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from spark_jobs.common.bronze_io import all_string_schema, ingest_daily
from spark_jobs.common.spark_session import get_spark_session

FX_SCHEMA = StructType(
    [
        StructField("rate_date", StringType()),
        StructField("currency_from", StringType()),
        StructField("currency_to", StringType()),
        StructField("rate", DoubleType()),
    ]
)
INVOICES_SCHEMA = StructType(
    [
        StructField("inv_id", StringType()),
        StructField("client_id", StringType()),
        StructField("project_id", StringType()),
        StructField("amount", DoubleType()),
        StructField("currency", StringType()),
        StructField("issued_at", StringType()),
        StructField("paid_at", StringType()),
    ]
)
EXPENSES_SCHEMA = all_string_schema(
    "exp_id", "department", "category", "amount", "currency", "expense_date"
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
        table="fx_rates",
        fmt="json",
        ext="json",
        schema=FX_SCHEMA,
        options={"multiLine": "true"},
        skip_if_missing=True,
        **common,
    )
    ingest_daily(spark, table="invoices", fmt="json", ext="jsonl", schema=INVOICES_SCHEMA, **common)
    ingest_daily(
        spark,
        table="expenses",
        fmt="csv",
        ext="csv",
        schema=EXPENSES_SCHEMA,
        options={"header": "true"},
        **common,
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Ingest Finance datasets into Bronze Delta.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--landing-root", default=None, help="Override Landing Zone path.")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("bronze-ingest-finance")
    try:
        run(spark, args.batch_date, args.landing_root, args.lakehouse_root)
    finally:
        spark.stop()
