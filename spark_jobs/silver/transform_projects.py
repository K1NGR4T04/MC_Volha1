"""Silver transformation & quarantine job for `projects` (full-load reference dimension).

- Trims strings, casts the raw `budget_eur` string to `double`
- Validates the status domain, a positive budget and the `client_id` foreign key
  against `silver_clients` (`left_anti`), routing failures to
  `silver_quarantine/projects` with `dq_reasons: array<string>`
- Deduplicates deterministically by `project_id`
- Persists DQ results to `dq/dq_audit_results` and enforces the hard DQ gate

`silver_projects` is the referential-integrity target for `silver_invoices`
(orphan invoice quarantine), so it must run after `transform_clients` and
before `transform_invoices_expenses`.
"""

from __future__ import annotations

import argparse
import uuid

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from dq.framework import check_not_null, enforce_dq_gate, write_audit_results
from spark_jobs.common.spark_session import (
    get_lakehouse_root,
    get_spark_session,
    join_path,
)

VALID_PROJECT_STATUSES = ("Planned", "Active", "Completed", "OnHold")


def _clean_str(column_name: str) -> Column:
    trimmed = F.trim(F.col(column_name))
    return F.when(F.length(trimmed) == 0, F.lit(None).cast("string")).otherwise(trimmed)


def _write_quarantine(
    spark: SparkSession, quarantine_df: DataFrame, quarantine_path: str, batch_date: str
) -> None:
    """Replace the quarantine partition for `batch_date` (idempotent re-runs)."""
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


def transform_projects(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> tuple[DataFrame, DataFrame]:
    """Build `silver/silver_projects` and `silver_quarantine/projects` from `bronze/projects`."""
    resolved_lakehouse = get_lakehouse_root(lakehouse_root)
    resolved_run_id = run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"

    bronze_path = join_path(resolved_lakehouse, "bronze", "projects")
    clients_path = join_path(resolved_lakehouse, "silver", "silver_clients")
    silver_path = join_path(resolved_lakehouse, "silver", "silver_projects")
    quarantine_path = join_path(resolved_lakehouse, "silver_quarantine", "projects")
    audit_path = join_path(resolved_lakehouse, "dq", "dq_audit_results")

    if not DeltaTable.isDeltaTable(spark, clients_path):
        raise FileNotFoundError(
            f"silver_clients not found at {clients_path}; run transform_clients first."
        )

    bronze_df = spark.read.format("delta").load(bronze_path)
    known_clients_df = (
        spark.read.format("delta")
        .load(clients_path)
        .select(F.col("client_id").alias("_known_client_id"))
        .distinct()
    )

    normalized_df = (
        bronze_df.withColumn("project_id", _clean_str("project_id"))
        .withColumn("client_id", _clean_str("client_id"))
        .withColumn("status", _clean_str("status"))
        .withColumn("budget_eur", F.expr("try_cast(trim(budget_eur) AS DOUBLE)"))
        .withColumn("_batch_date", F.to_date(F.lit(batch_date)))
    )

    # Small dimension (300 clients): broadcast keeps the FK check shuffle-free.
    with_fk_df = normalized_df.join(
        F.broadcast(known_clients_df),
        normalized_df["client_id"] == known_clients_df["_known_client_id"],
        "left",
    )

    reason_exprs = F.array(
        F.when(F.col("project_id").isNull(), F.lit("missing_project_id")),
        F.when(F.col("client_id").isNull(), F.lit("missing_client_id")),
        F.when(
            F.col("client_id").isNotNull() & F.col("_known_client_id").isNull(),
            F.lit("unknown_client_id"),
        ),
        F.when(
            F.col("budget_eur").isNull() | (F.col("budget_eur") <= 0),
            F.lit("invalid_budget_eur"),
        ),
        F.when(
            F.col("status").isNull() | (~F.col("status").isin(*VALID_PROJECT_STATUSES)),
            F.lit("invalid_project_status"),
        ),
    )
    evaluated_df = with_fk_df.withColumn(
        "dq_reasons", F.filter(reason_exprs, lambda reason: reason.isNotNull())
    ).drop("_known_client_id")

    quarantine_df = evaluated_df.filter(F.size("dq_reasons") > 0)

    # Tie-breaker: latest ingestion wins, then the lexicographically smallest source file.
    dedup_window = Window.partitionBy("project_id").orderBy(
        F.col("_ingested_at").desc(),
        F.col("_source_file").asc(),
    )
    valid_df = (
        evaluated_df.filter(F.size("dq_reasons") == 0)
        .drop("dq_reasons")
        .withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .withColumn("_silver_updated_at", F.current_timestamp())
    )

    # Full-load dimension: overwrite the whole Silver table on every run.
    (
        valid_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(silver_path)
    )
    _write_quarantine(spark, quarantine_df, quarantine_path, batch_date)

    dq_results = [
        check_not_null(
            valid_df,
            column_name,
            run_id=resolved_run_id,
            batch_date=batch_date,
            layer="silver",
            table_name="silver_projects",
            severity="ERROR",
        )
        for column_name in ("project_id", "client_id", "budget_eur")
    ]
    write_audit_results(spark, dq_results, audit_path)
    enforce_dq_gate(dq_results)

    return valid_df, quarantine_df


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Transform bronze/projects into silver_projects.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = get_spark_session("silver-transform-projects")
    try:
        valid_df, quarantine_df = transform_projects(
            spark,
            batch_date=args.batch_date,
            lakehouse_root=args.lakehouse_root,
            run_id=args.run_id,
        )
        print(
            f"Silver projects complete for batch_date={args.batch_date}: "
            f"valid={valid_df.count()}, quarantined={quarantine_df.count()}"
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
