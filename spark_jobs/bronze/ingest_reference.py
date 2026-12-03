"""Bronze ingestion for full-load reference data (`projects`, `survey_questions`)."""

from __future__ import annotations

import argparse

from pyspark.sql import SparkSession
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from spark_jobs.common.bronze_io import all_string_schema, ingest_full
from spark_jobs.common.spark_session import get_spark_session

PROJECTS_SCHEMA = all_string_schema("project_id", "client_id", "budget_eur", "status")
QUESTIONS_SCHEMA = StructType(
    [
        StructField("question_id", StringType()),
        StructField("dimension", StringType()),
        StructField("scale_min", IntegerType()),
        StructField("scale_max", IntegerType()),
        StructField("prompt_text", StringType()),
    ]
)


def run(
    spark: SparkSession,
    batch_date: str,
    landing_root: str | None = None,
    lakehouse_root: str | None = None,
) -> None:
    common = dict(batch_date=batch_date, landing_root=landing_root, lakehouse_root=lakehouse_root)
    ingest_full(
        spark, table="projects", relative_file="projects.csv", fmt="csv",
        schema=PROJECTS_SCHEMA, options={"header": "true"}, **common,
    )
    ingest_full(
        spark, table="survey_questions", relative_file="survey_questions.json", fmt="json",
        schema=QUESTIONS_SCHEMA, options={"multiLine": "true"}, **common,
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Ingest reference datasets into Bronze Delta.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--landing-root", default=None, help="Override Landing Zone path.")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("bronze-ingest-reference")
    try:
        run(spark, args.batch_date, args.landing_root, args.lakehouse_root)
    finally:
        spark.stop()
