"""Bronze ingestion skeleton for `projects` and `survey_questions` (full-load reference datasets).

TODO (Student Deliverable):
1. Ingest `<landing_root>/projects/projects.csv` (header=True, explicit schema:
   `project_id`, `client_id`, `budget_eur`, `status`).
2. Ingest `<landing_root>/survey_questions/survey_questions.json` (multiline JSON array
   of 10 question definitions: `question_id`, `dimension`, `scale_min`, `scale_max`,
   `prompt_text`).
3. Append standardized Bronze metadata (`_batch_date`, `_ingested_at`, `_source_file`).
4. Write idempotently to `<lakehouse_root>/bronze/projects` and
   `<lakehouse_root>/bronze/survey_questions` (Delta Lake).

Reference: `docs/STUDENT_ASSIGNMENT.md` (Sections 3.1, 3.3, 4.2.A) and `docs/SANITY_CHECKS.md`.
"""

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from spark_jobs.common.spark_session import (
    get_lakehouse_root,
    get_landing_root,
    get_spark_session,
    join_path,
)

PROJECTS_RAW_SCHEMA = StructType(
    [
        StructField("project_id", StringType(), nullable=True),
        StructField("client_id", StringType(), nullable=True),
        StructField("budget_eur", StringType(), nullable=True),
        StructField("status", StringType(), nullable=True),
    ]
)

SURVEY_QUESTIONS_RAW_SCHEMA = StructType(
    [
        StructField("question_id", StringType(), nullable=True),
        StructField("dimension", StringType(), nullable=True),
        StructField("scale_min", StringType(), nullable=True),
        StructField("scale_max", StringType(), nullable=True),
        StructField("prompt_text", StringType(), nullable=True),
    ]
)


def read_projects(spark: SparkSession, landing_root: str) -> DataFrame:
    """Read raw `projects.csv` (header row, explicit all-string schema)."""
    source_path = join_path(landing_root, "projects", "projects.csv")
    return spark.read.option("header", "true").schema(PROJECTS_RAW_SCHEMA).csv(source_path)


def read_survey_questions(spark: SparkSession, landing_root: str) -> DataFrame:
    """Read raw `survey_questions.json`.
    The file is a single JSON array with many lines, so I used `multiLine`
    """
    source_path = join_path(landing_root, "survey_questions", "survey_questions.json")
    return (
        spark.read.option("multiLine", "true").schema(SURVEY_QUESTIONS_RAW_SCHEMA).json(source_path)
    )


def add_bronze_metadata(df: DataFrame, batch_date: str) -> DataFrame:
    """Append the standard Bronze technical columns."""
    return (
        df.withColumn("_batch_date", F.to_date(F.lit(batch_date)))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
    )


def write_full_load(df: DataFrame, target_path: str) -> None:
    """Overwrite the whole Delta table.

    Both datasets are full loads (one file holding the complete table), so replacing
    the table on every run is idempotent: re-running a batch never duplicates rows.
    """
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(target_path)


def run(
    spark: SparkSession,
    batch_date: str,
    landing_root: str | None = None,
    lakehouse_root: str | None = None,
) -> None:
    """Ingest `projects` and `survey_questions` into Bronze Delta tables."""
    resolved_landing = get_landing_root(landing_root)
    resolved_lakehouse = get_lakehouse_root(lakehouse_root)

    datasets = {
        "projects": read_projects(spark, resolved_landing),
        "survey_questions": read_survey_questions(spark, resolved_landing),
    }

    for name, raw_df in datasets.items():
        target_path = join_path(resolved_lakehouse, "bronze", name)
        write_full_load(add_bronze_metadata(raw_df, batch_date), target_path)
        row_count = spark.read.format("delta").load(target_path).count()
        print(f"Ingested {row_count} rows into bronze/{name} for batch_date={batch_date}")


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
