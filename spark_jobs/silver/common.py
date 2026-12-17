"""Shared transformation, quarantine, and idempotent Delta write helpers for Silver jobs."""

from __future__ import annotations

from datetime import date

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType


def validate_batch_date(batch_date: str) -> date:
    """Validate ISO YYYY-MM-DD batch date string."""
    return date.fromisoformat(batch_date)


def clean_str(column_name: str) -> Column:
    """Trim whitespace and convert empty strings into canonical SQL NULL."""
    trimmed = F.trim(F.col(column_name))
    return F.when(F.length(trimmed) == 0, F.lit(None).cast("string")).otherwise(trimmed)


def parse_mixed_date(column_name: str) -> Column:
    """Parse both ISO (`YYYY-MM-DD`) and European (`DD.MM.YYYY`) strings safely into DATE."""
    raw = F.trim(F.col(column_name))
    return (
        F.when(raw.rlike(r"^\d{4}-\d{2}-\d{2}$"), F.to_date(raw, "yyyy-MM-dd"))
        .when(raw.rlike(r"^\d{2}\.\d{2}\.\d{4}$"), F.to_date(raw, "dd.MM.yyyy"))
        .otherwise(F.lit(None).cast("date"))
    )


def write_silver_full_load(df: DataFrame, target_path: str) -> None:
    """Overwrite a conformed Silver dimension or cumulative SCD2/FX table."""
    (df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(target_path))


def write_silver_daily(
    spark: SparkSession,
    df: DataFrame,
    target_path: str,
    batch_date: str,
) -> None:
    """Idempotently replace only `_batch_date = batch_date` in a daily Silver Delta table."""
    validate_batch_date(batch_date)
    if DeltaTable.isDeltaTable(spark, target_path):
        if df.isEmpty():
            DeltaTable.forPath(spark, target_path).delete(f"_batch_date = DATE '{batch_date}'")
        else:
            (
                df.write.format("delta")
                .mode("overwrite")
                .option("replaceWhere", f"_batch_date = DATE '{batch_date}'")
                .partitionBy("_batch_date")
                .save(target_path)
            )
    else:
        (df.write.format("delta").mode("overwrite").partitionBy("_batch_date").save(target_path))


def write_quarantine_daily(
    spark: SparkSession,
    quarantine_df: DataFrame,
    quarantine_path: str,
    batch_date: str,
) -> None:
    """Idempotently replace `_batch_date` partition in `silver_quarantine/<table>`."""
    validate_batch_date(batch_date)
    if DeltaTable.isDeltaTable(spark, quarantine_path):
        DeltaTable.forPath(spark, quarantine_path).delete(f"_batch_date = DATE '{batch_date}'")
        if not quarantine_df.isEmpty():
            (
                quarantine_df.write.format("delta")
                .mode("append")
                .partitionBy("_batch_date")
                .save(quarantine_path)
            )
    else:
        (
            quarantine_df.write.format("delta")
            .mode("overwrite")
            .partitionBy("_batch_date")
            .save(quarantine_path)
        )


def ensure_empty_silver_daily(
    spark: SparkSession,
    target_path: str,
    schema: StructType,
    batch_date: str,
) -> None:
    """Initialize an empty partitioned Delta table or delete stale rows for `batch_date`."""
    validate_batch_date(batch_date)
    if DeltaTable.isDeltaTable(spark, target_path):
        DeltaTable.forPath(spark, target_path).delete(f"_batch_date = DATE '{batch_date}'")
    else:
        empty_df = spark.createDataFrame([], schema=schema)
        (
            empty_df.write.format("delta")
            .mode("overwrite")
            .partitionBy("_batch_date")
            .save(target_path)
        )
