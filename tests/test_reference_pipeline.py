"""Unit tests for the Bronze `projects` and `survey_questions` reference ingestion."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

from spark_jobs.bronze.ingest_reference import run
from spark_jobs.common.spark_session import join_path

BRONZE_METADATA_COLUMNS = {"_batch_date", "_ingested_at", "_source_file"}

SURVEY_QUESTIONS = [
    {
        "question_id": "Q01",
        "dimension": "enps",
        "scale_min": 0,
        "scale_max": 10,
        "prompt_text": "How likely are you to recommend our company?",
    },
    {
        "question_id": "Q02",
        "dimension": "work_life_balance",
        "scale_min": 1,
        "scale_max": 5,
        "prompt_text": "My workload allows a healthy work-life balance.",
    },
    {
        "question_id": "Q03",
        "dimension": "compensation_fairness",
        "scale_min": 1,
        "scale_max": 5,
        "prompt_text": "I feel my compensation is fair.",
    },
]


def _write_landing(landing_root: Path, project_rows: list[str]) -> None:
    projects_dir = landing_root / "projects"
    projects_dir.mkdir(parents=True, exist_ok=True)
    content = "\n".join(["project_id,client_id,budget_eur,status", *project_rows]) + "\n"
    (projects_dir / "projects.csv").write_text(content, encoding="utf-8")

    questions_dir = landing_root / "survey_questions"
    questions_dir.mkdir(parents=True, exist_ok=True)
    # indent=2 writes a pretty-printed multi-line JSON array, like the real landing file.
    (questions_dir / "survey_questions.json").write_text(
        json.dumps(SURVEY_QUESTIONS, indent=2), encoding="utf-8"
    )


def _run(spark, landing_root: Path, lakehouse_root: Path, batch_date: str) -> None:
    run(
        spark,
        batch_date=batch_date,
        landing_root=str(landing_root),
        lakehouse_root=str(lakehouse_root),
    )


def test_ingest_reference_metadata_and_idempotency(spark, tmp_path: Path) -> None:
    landing_root = tmp_path / "landing"
    lakehouse_root = tmp_path / "lakehouse"
    _write_landing(
        landing_root,
        [
            "PRJ_0001,CLI_0009,12200.0,Active",
            "PRJ_0002,CLI_0064,105900.0,Planned",
        ],
    )

    # Run twice: a full-load overwrite must not duplicate rows.
    _run(spark, landing_root, lakehouse_root, "2026-01-01")
    _run(spark, landing_root, lakehouse_root, "2026-01-01")

    expected_counts = {"projects": 2, "survey_questions": len(SURVEY_QUESTIONS)}
    for table, expected in expected_counts.items():
        df = spark.read.format("delta").load(join_path(str(lakehouse_root), "bronze", table))

        assert df.count() == expected, table
        assert BRONZE_METADATA_COLUMNS.issubset(set(df.columns)), table
        null_metadata = df.filter(
            "_batch_date IS NULL OR _ingested_at IS NULL OR _source_file IS NULL"
        ).count()
        assert null_metadata == 0, table
        batch_dates = {row["_batch_date"] for row in df.select("_batch_date").distinct().collect()}
        assert batch_dates == {date(2026, 1, 1)}, table


def test_survey_questions_multiline_json_is_parsed(spark, tmp_path: Path) -> None:
    landing_root = tmp_path / "landing"
    lakehouse_root = tmp_path / "lakehouse"
    _write_landing(landing_root, ["PRJ_0001,CLI_0009,12200.0,Active"])

    _run(spark, landing_root, lakehouse_root, "2026-01-01")

    df = spark.read.format("delta").load(
        join_path(str(lakehouse_root), "bronze", "survey_questions")
    )
    rows = {row["question_id"]: row for row in df.collect()}

    # Without multiLine the array would come back as corrupt rows with NULL question_id.
    assert set(rows) == {"Q01", "Q02", "Q03"}
    assert rows["Q01"]["dimension"] == "enps"
    assert (rows["Q01"]["scale_min"], rows["Q01"]["scale_max"]) == ("0", "10")


def test_projects_keeps_raw_values_without_lossy_casts(spark, tmp_path: Path) -> None:
    landing_root = tmp_path / "landing"
    lakehouse_root = tmp_path / "lakehouse"
    # A malformed budget must survive Bronze unchanged; casting to double would turn it into NULL.
    _write_landing(
        landing_root,
        [
            "PRJ_0001,CLI_0009,12200.0,Active",
            "PRJ_0002,CLI_0064,not_a_number,OnHold",
        ],
    )

    _run(spark, landing_root, lakehouse_root, "2026-01-01")

    df = spark.read.format("delta").load(join_path(str(lakehouse_root), "bronze", "projects"))
    budgets = {row["project_id"]: row["budget_eur"] for row in df.collect()}

    assert budgets == {"PRJ_0001": "12200.0", "PRJ_0002": "not_a_number"}
