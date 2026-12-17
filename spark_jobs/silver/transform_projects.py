"""Silver transformation & quarantine job for the `projects` full-load dimension.

- Trims strings and casts `budget_eur` to `double` (Bronze keeps the raw value)
- Validates `project_id` / `client_id` presence, a positive budget and the status
  domain, routing failures to `silver_quarantine/projects` with `dq_reasons`
- Deduplicates deterministically by `project_id`
- Persists DQ results to `dq/dq_audit_results` and enforces the hard DQ gate

`silver_projects` is the referential-integrity target for `silver_invoices`
(orphan invoice quarantine), so it must run before `transform_invoices_expenses`.
"""

from __future__ import annotations

import argparse
import uuid

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from dq.framework import check_not_null, enforce_dq_gate, write_audit_results
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path
from spark_jobs.silver.common import clean_str, write_quarantine_daily, write_silver_full_load

VALID_PROJECT_STATUSES = ("Planned", "Active", "Completed", "OnHold")


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> tuple[DataFrame, DataFrame]:
    """Build `silver/silver_projects` and `silver_quarantine/projects` from `bronze/projects`."""
    resolved_lakehouse = get_lakehouse_root(lakehouse_root)
    resolved_run_id = run_id or f"manual-silver-projects-{batch_date}-{uuid.uuid4().hex[:8]}"

    bronze_path = join_path(resolved_lakehouse, "bronze", "projects")
    silver_path = join_path(resolved_lakehouse, "silver", "silver_projects")
    quarantine_path = join_path(resolved_lakehouse, "silver_quarantine", "projects")
    audit_path = join_path(resolved_lakehouse, "dq", "dq_audit_results")

    bronze_df = spark.read.format("delta").load(bronze_path)
    normalized_df = (
        bronze_df.withColumn("project_id", clean_str("project_id"))
        .withColumn("client_id", clean_str("client_id"))
        .withColumn("status", clean_str("status"))
        # Bronze may hold `budget_eur` as raw text; unparsable values become NULL -> quarantine.
        .withColumn("budget_eur", F.expr("try_cast(trim(budget_eur) AS DOUBLE)"))
        .withColumn("_batch_date", F.to_date(F.lit(batch_date)))
    )

    reason_exprs = F.array(
        F.when(F.col("project_id").isNull(), F.lit("missing_project_id")),
        F.when(F.col("client_id").isNull(), F.lit("missing_client_id")),
        F.when(
            F.col("budget_eur").isNull() | (F.col("budget_eur") <= 0),
            F.lit("invalid_budget_eur"),
        ),
        F.when(
            F.col("status").isNull() | (~F.col("status").isin(*VALID_PROJECT_STATUSES)),
            F.lit("invalid_project_status"),
        ),
    )
    evaluated_df = normalized_df.withColumn(
        "dq_reasons", F.filter(reason_exprs, lambda reason: reason.isNotNull())
    )
    quarantine_df = evaluated_df.filter(F.size("dq_reasons") > 0)

    # Tie-breaker: latest ingestion wins, then the lexicographically smallest source file.
    dedup_window = Window.partitionBy("project_id").orderBy(
        F.col("_ingested_at").desc(), F.col("_source_file").asc()
    )
    valid_df = (
        evaluated_df.filter(F.size("dq_reasons") == 0)
        .drop("dq_reasons")
        .withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .withColumn("_silver_updated_at", F.current_timestamp())
    )

    write_silver_full_load(valid_df, silver_path)
    write_quarantine_daily(spark, quarantine_df, quarantine_path, batch_date)

    # TODO (DQ owner): add `check_unique_key(valid_df, ["project_id"], ...)` once it is
    # implemented in `dq/checks.py` (SILVER_IMPLEMENTATION_GUIDE Step 1.1).
    dq_results = [
        check_not_null(
            valid_df,
            "project_id",
            run_id=resolved_run_id,
            batch_date=batch_date,
            layer="silver",
            table_name="silver_projects",
        ),
    ]
    write_audit_results(spark, dq_results, audit_path)
    enforce_dq_gate(dq_results)
    return valid_df, quarantine_df


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build silver_projects.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("silver-transform-projects")
    try:
        valid_df, quarantine_df = run(spark, args.batch_date, args.lakehouse_root, args.run_id)
        print(
            f"Silver projects complete for batch_date={args.batch_date}: "
            f"valid={valid_df.count()}, quarantined={quarantine_df.count()}"
        )
    finally:
        spark.stop()
