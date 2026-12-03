"""Unit tests for the `projects` Bronze -> Silver transformation and quarantine."""

from __future__ import annotations

from pathlib import Path

import pytest

from spark_jobs.bronze.ingest_clients import ingest_clients
from spark_jobs.bronze.ingest_reference import add_bronze_metadata, read_projects, write_full_load
from spark_jobs.common.spark_session import join_path
from spark_jobs.silver.transform_clients import transform_clients
from spark_jobs.silver.transform_projects import transform_projects

BATCH_DATE = "2026-01-01"


def _prepare_lakehouse(spark, tmp_path: Path, project_rows: list[str]) -> str:
    """Build `silver_clients` and `bronze/projects` from small CSV fixtures."""
    landing_root = tmp_path / "landing"
    lakehouse_root = str(tmp_path / "lakehouse")

    clients_dir = landing_root / "clients"
    clients_dir.mkdir(parents=True, exist_ok=True)
    (clients_dir / "clients.csv").write_text(
        "client_id,client_name,tier\n"
        "VIP_CORP_001,VIP Corporation,Enterprise\n"
        "CLI_0002,Acme Industries,Gold\n",
        encoding="utf-8",
    )
    ingest_clients(
        spark, batch_date=BATCH_DATE, landing_root=str(landing_root), lakehouse_root=lakehouse_root
    )
    transform_clients(spark, batch_date=BATCH_DATE, lakehouse_root=lakehouse_root)

    projects_dir = landing_root / "projects"
    projects_dir.mkdir(parents=True, exist_ok=True)
    (projects_dir / "projects.csv").write_text(
        "\n".join(["project_id,client_id,budget_eur,status", *project_rows]) + "\n",
        encoding="utf-8",
    )
    write_full_load(
        add_bronze_metadata(read_projects(spark, str(landing_root)), BATCH_DATE),
        join_path(lakehouse_root, "bronze", "projects"),
    )
    return lakehouse_root


def _load(spark, lakehouse_root: str, *parts: str):
    return spark.read.format("delta").load(join_path(lakehouse_root, *parts))


def test_transform_projects_casts_and_trims_valid_rows(spark, tmp_path: Path) -> None:
    lakehouse_root = _prepare_lakehouse(
        spark,
        tmp_path,
        [
            " PRJ_0001 , VIP_CORP_001 , 12200.0 , Active ",
            "PRJ_0002,CLI_0002,105900,Planned",
        ],
    )

    transform_projects(spark, batch_date=BATCH_DATE, lakehouse_root=lakehouse_root)

    silver_df = _load(spark, lakehouse_root, "silver", "silver_projects")
    assert dict(silver_df.dtypes)["budget_eur"] == "double"
    rows = {
        row["project_id"]: (row["client_id"], row["budget_eur"], row["status"])
        for row in silver_df.collect()
    }
    assert rows == {
        "PRJ_0001": ("VIP_CORP_001", 12200.0, "Active"),
        "PRJ_0002": ("CLI_0002", 105900.0, "Planned"),
    }


def test_transform_projects_quarantines_invalid_rows_with_reasons(spark, tmp_path: Path) -> None:
    lakehouse_root = _prepare_lakehouse(
        spark,
        tmp_path,
        [
            "PRJ_0001,VIP_CORP_001,12200.0,Active",
            ",CLI_0002,5000,Active",
            "PRJ_0003,CLI_UNKNOWN,5000,Active",
            "PRJ_0004,CLI_0002,not-a-number,Active",
            "PRJ_0005,CLI_0002,-100,Completed",
            "PRJ_0006,CLI_0002,5000,Cancelled",
            "PRJ_0007,,abc,",
        ],
    )

    valid_df, _ = transform_projects(spark, batch_date=BATCH_DATE, lakehouse_root=lakehouse_root)

    assert [row["project_id"] for row in valid_df.collect()] == ["PRJ_0001"]
    quarantine_df = _load(spark, lakehouse_root, "silver_quarantine", "projects")
    reasons = {row["project_id"]: list(row["dq_reasons"]) for row in quarantine_df.collect()}
    assert reasons == {
        None: ["missing_project_id"],
        "PRJ_0003": ["unknown_client_id"],
        "PRJ_0004": ["invalid_budget_eur"],
        "PRJ_0005": ["invalid_budget_eur"],
        "PRJ_0006": ["invalid_project_status"],
        "PRJ_0007": ["missing_client_id", "invalid_budget_eur", "invalid_project_status"],
    }
    assert quarantine_df.filter("_batch_date IS NULL").count() == 0


def test_transform_projects_deduplicates_and_is_idempotent(spark, tmp_path: Path) -> None:
    lakehouse_root = _prepare_lakehouse(
        spark,
        tmp_path,
        [
            "PRJ_0001,VIP_CORP_001,12200.0,Active",
            "PRJ_0001,VIP_CORP_001,12200.0,Active",
            "PRJ_0002,CLI_0002,5000,Bogus",
        ],
    )

    transform_projects(spark, batch_date=BATCH_DATE, lakehouse_root=lakehouse_root, run_id="r1")
    transform_projects(spark, batch_date=BATCH_DATE, lakehouse_root=lakehouse_root, run_id="r2")

    assert _load(spark, lakehouse_root, "silver", "silver_projects").count() == 1
    assert _load(spark, lakehouse_root, "silver_quarantine", "projects").count() == 1
    audit_df = _load(spark, lakehouse_root, "dq", "dq_audit_results").filter(
        "table_name = 'silver_projects'"
    )
    assert {row["check_name"] for row in audit_df.collect()} == {
        "not_null_project_id",
        "not_null_client_id",
        "not_null_budget_eur",
    }
    assert {row["status"] for row in audit_df.collect()} == {"PASS"}


def test_transform_projects_requires_silver_clients(spark, tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError, match="silver_clients"):
        transform_projects(spark, batch_date=BATCH_DATE, lakehouse_root=str(tmp_path / "empty"))
