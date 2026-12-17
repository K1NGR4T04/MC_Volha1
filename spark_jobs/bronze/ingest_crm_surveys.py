"""Bronze ingestion for `crm_events` and `employee_surveys` (JSONL daily batches).

`crm_events` (Business / CRM domain):
- Reads `<landing_root>/crm_events/date=<batch_date>/part-000.jsonl`.
- Zero lossy transformations: the polymorphic `payload` object is kept as its raw
  JSON text and `timestamp` stays the raw ISO-8601 string (parsed in Silver).
- Appends `_batch_date`, `_ingested_at`, `_source_file` and writes to
  `<lakehouse_root>/bronze/crm_events` partitioned by `_batch_date`; re-running a
  `batch_date` replaces only that partition (idempotent).
- Malformed JSON lines are kept as raw text in `_corrupt_record` (no silent data loss);
  Silver quarantines them.
- `crm_events` is a mandatory daily table: a missing or empty drop fails the task
  (assignment 4.3, hard check "non-empty daily partitions"), Bronze stays unchanged.

TODO (Student Deliverable, surveys owner):
- Read `<landing_root>/employee_surveys/date=<batch_date>/part-000.jsonl`
  (note: pulse surveys only drop on survey wave dates, e.g. Days 9-16 for Wave 1;
  handle dates without survey drops gracefully!) and write idempotently to
  `bronze/employee_surveys`.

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

CORRUPT_RECORD_COLUMN = "_corrupt_record"

# `payload` is declared as a string, so Spark keeps the nested object as raw JSON text
# instead of inferring a struct that would differ per `event_type`.
CRM_EVENTS_RAW_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), nullable=True),
        StructField("client_id", StringType(), nullable=True),
        StructField("event_type", StringType(), nullable=True),
        StructField("timestamp", StringType(), nullable=True),
        StructField("payload", StringType(), nullable=True),
        # A malformed JSON line is kept whole here (other columns NULL) instead of being
        # silently turned into an all-NULL row; Silver quarantines it.
        StructField(CORRUPT_RECORD_COLUMN, StringType(), nullable=True),
    ]
)


def _path_exists(spark: SparkSession, path: str) -> bool:
    """Check a path through the Hadoop FileSystem API (works for local and remote URIs)."""
    jvm_path = spark._jvm.org.apache.hadoop.fs.Path(path)
    fs = jvm_path.getFileSystem(spark._jsc.hadoopConfiguration())
    return fs.exists(jvm_path)


def ingest_crm_events(
    spark: SparkSession,
    batch_date: str,
    landing_root: str | None = None,
    lakehouse_root: str | None = None,
) -> DataFrame:
    """Read one daily `crm_events` drop and write it idempotently to `bronze/crm_events`.

    Raises `FileNotFoundError` when the Landing Zone has no drop for `batch_date` and
    `ValueError` when the drop is empty; Bronze is not touched in either case.
    """
    resolved_landing = get_landing_root(landing_root)
    resolved_lakehouse = get_lakehouse_root(lakehouse_root)

    source_path = join_path(resolved_landing, "crm_events", f"date={batch_date}", "part-000.jsonl")
    target_path = join_path(resolved_lakehouse, "bronze", "crm_events")

    if not _path_exists(spark, source_path):
        raise FileNotFoundError(f"No crm_events drop for batch_date={batch_date}: {source_path}")

    raw_df = (
        spark.read.schema(CRM_EVENTS_RAW_SCHEMA)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", CORRUPT_RECORD_COLUMN)
        .json(source_path)
    )
    if raw_df.isEmpty():
        raise ValueError(f"Empty crm_events drop for batch_date={batch_date}: {source_path}")

    bronze_df = (
        raw_df.withColumn("_batch_date", F.to_date(F.lit(batch_date)))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
    )

    (
        bronze_df.write.format("delta")
        .mode("overwrite")
        .partitionBy("_batch_date")
        .option("mergeSchema", "true")
        .option("replaceWhere", f"_batch_date = '{batch_date}'")
        .save(target_path)
    )
    return bronze_df


def run(
    spark: SparkSession,
    batch_date: str,
    landing_root: str | None = None,
    lakehouse_root: str | None = None,
) -> None:
    """Ingest the daily CRM & survey drops into Bronze."""
    crm_df = ingest_crm_events(spark, batch_date, landing_root, lakehouse_root)
    print(f"Ingested {crm_df.count()} rows into bronze/crm_events for batch_date={batch_date}")

    # Spark refuses queries on raw JSON that touch only the corrupt-record column,
    # so count malformed lines from the written Delta partition.
    target_path = join_path(get_lakehouse_root(lakehouse_root), "bronze", "crm_events")
    corrupt_count = (
        spark.read.format("delta")
        .load(target_path)
        .filter(F.col("_batch_date") == F.to_date(F.lit(batch_date)))
        .filter(F.col(CORRUPT_RECORD_COLUMN).isNotNull())
        .count()
    )
    if corrupt_count:
        print(
            f"WARNING: {corrupt_count} malformed crm_events lines kept in {CORRUPT_RECORD_COLUMN}"
        )
    # TODO (surveys owner): ingest `employee_surveys` here.


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Ingest CRM & Survey datasets into Bronze Delta.")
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
