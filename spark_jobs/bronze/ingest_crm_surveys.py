"""Bronze ingestion for CRM events and employee surveys (JSONL)."""

from __future__ import annotations

import argparse

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    ArrayType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from spark_jobs.common.bronze_io import ingest_daily
from spark_jobs.common.spark_session import get_spark_session

CRM_SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("client_id", StringType()),
        StructField("event_type", StringType()),
        StructField("timestamp", StringType()),
        StructField("payload", StringType()),
    ]
)
SURVEYS_SCHEMA = StructType(
    [
        StructField("survey_id", StringType()),
        StructField("emp_id", StringType()),
        StructField("submitted_at", StringType()),
        StructField("enps_score", IntegerType()),
        StructField("overall_comment", StringType()),
        StructField(
            "answers",
            ArrayType(
                StructType(
                    [
                        StructField("question_id", StringType()),
                        StructField("dimension", StringType()),
                        StructField("numeric_score", IntegerType()),
                        StructField("written_answer", StringType()),
                    ]
                )
            ),
        ),
    ]
)


def run(
    spark: SparkSession,
    batch_date: str,
    landing_root: str | None = None,
    lakehouse_root: str | None = None,
) -> None:
    common = dict(batch_date=batch_date, landing_root=landing_root, lakehouse_root=lakehouse_root)
    ingest_daily(
        spark, table="crm_events", fmt="json", ext="jsonl", schema=CRM_SCHEMA, **common
    )
    ingest_daily(
        spark, table="employee_surveys", fmt="json", ext="jsonl",
        schema=SURVEYS_SCHEMA, skip_if_missing=True, **common,
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Ingest CRM and survey data into Bronze Delta.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--landing-root", default=None, help="Override Landing Zone path.")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("bronze-ingest-crm-surveys")
    try:
        run(spark, args.batch_date, args.landing_root, args.lakehouse_root)
    finally:
        spark.stop()
