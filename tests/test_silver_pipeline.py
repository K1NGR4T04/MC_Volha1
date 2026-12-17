"""Unit tests for Silver transformations and quarantine routing."""

from __future__ import annotations

import json
from pathlib import Path

from spark_jobs.bronze.ingest_reference import add_bronze_metadata, read_projects, write_full_load
from spark_jobs.bronze.ingest_reference import run as ingest_reference
from spark_jobs.common.spark_session import join_path
from spark_jobs.silver.transform_projects import run as transform_projects

BATCH_DATE = "2026-01-01"


def _write_bronze_projects(spark, tmp_path: Path, project_rows: list[str]) -> str:
    """Write `bronze/projects` from a small CSV fixture and return the lakehouse root."""
    landing_root = tmp_path / "landing"
    lakehouse_root = str(tmp_path / "lakehouse")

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
    lakehouse_root = _write_bronze_projects(
        spark,
        tmp_path,
        [
            " PRJ_0001 , VIP_CORP_001 , 12200.0 , Active ",
            "PRJ_0002,CLI_0002,105900,Planned",
        ],
    )

    transform_projects(spark, BATCH_DATE, lakehouse_root)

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
    lakehouse_root = _write_bronze_projects(
        spark,
        tmp_path,
        [
            "PRJ_0001,VIP_CORP_001,12200.0,Active",
            ",CLI_0002,5000,Active",
            "PRJ_0004,CLI_0002,not-a-number,Active",
            "PRJ_0005,CLI_0002,-100,Completed",
            "PRJ_0006,CLI_0002,5000,Cancelled",
            "PRJ_0007,,abc,",
        ],
    )

    valid_df, _ = transform_projects(spark, BATCH_DATE, lakehouse_root)

    assert [row["project_id"] for row in valid_df.collect()] == ["PRJ_0001"]
    quarantine_df = _load(spark, lakehouse_root, "silver_quarantine", "projects")
    reasons = {row["project_id"]: list(row["dq_reasons"]) for row in quarantine_df.collect()}
    assert reasons == {
        None: ["missing_project_id"],
        "PRJ_0004": ["invalid_budget_eur"],
        "PRJ_0005": ["invalid_budget_eur"],
        "PRJ_0006": ["invalid_project_status"],
        "PRJ_0007": ["missing_client_id", "invalid_budget_eur", "invalid_project_status"],
    }
    assert quarantine_df.filter("_batch_date IS NULL").count() == 0


def test_transform_projects_deduplicates_and_is_idempotent(spark, tmp_path: Path) -> None:
    lakehouse_root = _write_bronze_projects(
        spark,
        tmp_path,
        [
            "PRJ_0001,VIP_CORP_001,12200.0,Active",
            "PRJ_0001,VIP_CORP_001,12200.0,Active",
            "PRJ_0002,CLI_0002,5000,Bogus",
        ],
    )

    transform_projects(spark, BATCH_DATE, lakehouse_root, run_id="r1")
    transform_projects(spark, BATCH_DATE, lakehouse_root, run_id="r2")

    assert _load(spark, lakehouse_root, "silver", "silver_projects").count() == 1
    assert _load(spark, lakehouse_root, "silver_quarantine", "projects").count() == 1
    audit_df = _load(spark, lakehouse_root, "dq", "dq_audit_results").filter(
        "table_name = 'silver_projects'"
    )
    assert audit_df.count() == 1
    assert audit_df.first()["status"] == "PASS"


def test_transform_projects_clears_stale_quarantine_on_rerun(spark, tmp_path: Path) -> None:
    lakehouse_root = _write_bronze_projects(
        spark, tmp_path, ["PRJ_0001,CLI_0001,100,Active", "PRJ_0002,CLI_0002,5000,Bogus"]
    )
    transform_projects(spark, BATCH_DATE, lakehouse_root)
    assert _load(spark, lakehouse_root, "silver_quarantine", "projects").count() == 1

    # Upstream fix: the same batch is re-ingested without the invalid row.
    _write_bronze_projects(
        spark, tmp_path, ["PRJ_0001,CLI_0001,100,Active", "PRJ_0002,CLI_0002,5000,Active"]
    )
    transform_projects(spark, BATCH_DATE, lakehouse_root)

    assert _load(spark, lakehouse_root, "silver_quarantine", "projects").count() == 0
    assert _load(spark, lakehouse_root, "silver", "silver_projects").count() == 2


def test_transform_projects_runs_after_reference_ingest_without_clients(
    spark, tmp_path: Path
) -> None:
    """Mirrors the instructor's Silver test: projects must not depend on `silver_clients`."""
    landing = tmp_path / "landing"
    lakehouse = tmp_path / "lakehouse"
    (landing / "projects").mkdir(parents=True)
    (landing / "projects" / "projects.csv").write_text(
        "project_id,client_id,budget_eur,status\nPRJ_1,CLI_1,50000.0,Active\n", encoding="utf-8"
    )
    (landing / "survey_questions").mkdir(parents=True)
    (landing / "survey_questions" / "survey_questions.json").write_text(
        json.dumps(
            [
                {
                    "question_id": "Q01",
                    "dimension": "enps",
                    "scale_min": 0,
                    "scale_max": 10,
                    "prompt_text": "?",
                }
            ]
        ),
        encoding="utf-8",
    )

    ingest_reference(spark, "2026-01-02", str(landing), str(lakehouse))
    valid_df, quarantine_df = transform_projects(spark, "2026-01-02", str(lakehouse))

    assert [row["project_id"] for row in valid_df.collect()] == ["PRJ_1"]
    assert quarantine_df.count() == 0
