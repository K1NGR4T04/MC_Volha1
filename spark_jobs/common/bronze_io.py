"""Shared Bronze ingestion helpers (metadata columns, idempotent Delta writes)."""

from __future__ import annotations

import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from spark_jobs.common.spark_session import (
    get_lakehouse_root,
    get_landing_root,
    join_path,
)

log = logging.getLogger(__name__)


def all_string_schema(*columns: str) -> StructType:
    return StructType([StructField(c, StringType(), True) for c in columns])


def path_exists(spark: SparkSession, path: str) -> bool:
    hadoop_path = spark._jvm.org.apache.hadoop.fs.Path(path)
    fs = hadoop_path.getFileSystem(spark._jsc.hadoopConfiguration())
    return fs.exists(hadoop_path)


def add_metadata(df: DataFrame, batch_date: str) -> DataFrame:
    return (
        df.withColumn("_batch_date", F.to_date(F.lit(batch_date)))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
    )


def ingest_daily(
    spark: SparkSession,
    *,
    table: str,
    fmt: str,
    ext: str,
    batch_date: str,
    landing_root: str | None = None,
    lakehouse_root: str | None = None,
    schema: StructType | None = None,
    options: dict[str, str] | None = None,
    skip_if_missing: bool = False,
) -> DataFrame | None:
    """Read one daily partition and replace exactly that `_batch_date` in Bronze."""
    landing = get_landing_root(landing_root)
    lakehouse = get_lakehouse_root(lakehouse_root)
    source = join_path(landing, table, f"date={batch_date}", f"part-000.{ext}")
    target = join_path(lakehouse, "bronze", table)

    if not path_exists(spark, source):
        if skip_if_missing:
            log.warning("No %s file for %s; skipping.", table, batch_date)
            print(f"[skip] {table} {batch_date}: no landing file")
            return None
        raise FileNotFoundError(f"Missing landing file for {table}: {source}")

    reader = spark.read.format(fmt).options(**(options or {}))
    if schema is not None:
        reader = reader.schema(schema)
    df = add_metadata(reader.load(source), batch_date)

    (
        df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"_batch_date = DATE'{batch_date}'")
        .partitionBy("_batch_date")
        .save(target)
    )
    print(f"[ok] bronze/{table} batch_date={batch_date}")
    return df


def ingest_full(
    spark: SparkSession,
    *,
    table: str,
    relative_file: str,
    fmt: str,
    batch_date: str,
    landing_root: str | None = None,
    lakehouse_root: str | None = None,
    schema: StructType | None = None,
    options: dict[str, str] | None = None,
) -> DataFrame:
    """Full-load reference table: overwrite the whole Bronze table (idempotent)."""
    source = join_path(get_landing_root(landing_root), table, relative_file)
    target = join_path(get_lakehouse_root(lakehouse_root), "bronze", table)

    reader = spark.read.format(fmt).options(**(options or {}))
    if schema is not None:
        reader = reader.schema(schema)
    df = add_metadata(reader.load(source), batch_date)

    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(target)
    print(f"[ok] bronze/{table} (full load)")
    return df
