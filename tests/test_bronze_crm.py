"""Unit tests for Bronze ingestion of the Business / CRM domain (`crm_events`)."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import pytest

from spark_jobs.bronze.ingest_crm_surveys import ingest_crm_events
from spark_jobs.common.spark_session import join_path

METADATA_COLUMNS = {"_batch_date", "_ingested_at", "_source_file"}

CRM_EVENTS_DAY_1 = [
    {
        "event_id": "EVT-20260101-000001",
        "client_id": "CLI_0190",
        "event_type": "support_ticket",
        "timestamp": "2026-01-01T00:00:25Z",
        "payload": {"ticket_id": "TCK-1", "severity": "low", "sla_hours": 24},
    },
    {
        "event_id": "EVT-20260101-000002",
        "client_id": "VIP_CORP_001",
        "event_type": "page_view",
        "timestamp": "2026-01-01T23:59:59Z",
        "payload": {"path": "/dashboard", "duration_sec": 897, "device": "desktop"},
    },
    {
        "event_id": "EVT-20260101-000003",
        "client_id": "VIP_CORP_001",
        "event_type": "api_call",
        "timestamp": "2026-01-01T12:00:00Z",
        "payload": {"endpoint": "/v1/reports", "status_code": 200, "latency_ms": 41.5},
    },
]

CRM_EVENTS_DAY_2 = [
    {
        "event_id": "EVT-20260102-000001",
        "client_id": "CLI_0002",
        "event_type": "contract_renewal",
        "timestamp": "2026-01-02T08:30:00Z",
        "payload": {"contract_id": "CTR-7", "renewal_value_eur": 15000.0, "auto_renew": True},
    },
    {
        "event_id": "EVT-20260102-000002",
        "client_id": "CLI_0003",
        "event_type": "meeting_logged",
        "timestamp": "2026-01-02T10:00:00Z",
        "payload": {"meeting_type": "qbr", "attendees": ["a", "b"], "notes": None},
    },
]


def _write_crm_events_jsonl(landing_root: Path, batch_date: str, events: list[dict]) -> None:
    day_dir = landing_root / "crm_events" / f"date={batch_date}"
    day_dir.mkdir(parents=True, exist_ok=True)
    content = "\n".join(json.dumps(event) for event in events) + "\n"
    (day_dir / "part-000.jsonl").write_text(content, encoding="utf-8")


def _ingest_crm(spark, landing_root: Path, lakehouse_root: Path, batch_date: str):
    return ingest_crm_events(
        spark,
        batch_date=batch_date,
        landing_root=str(landing_root),
        lakehouse_root=str(lakehouse_root),
    )


def test_ingest_crm_events_partitioned_metadata_and_idempotency(spark, tmp_path: Path) -> None:
    landing_root = tmp_path / "landing"
    lakehouse_root = tmp_path / "lakehouse"
    _write_crm_events_jsonl(landing_root, "2026-01-01", CRM_EVENTS_DAY_1)
    _write_crm_events_jsonl(landing_root, "2026-01-02", CRM_EVENTS_DAY_2)

    _ingest_crm(spark, landing_root, lakehouse_root, "2026-01-01")
    _ingest_crm(spark, landing_root, lakehouse_root, "2026-01-02")
    # Re-running day 1 must replace only its own partition.
    _ingest_crm(spark, landing_root, lakehouse_root, "2026-01-01")

    bronze_path = join_path(str(lakehouse_root), "bronze", "crm_events")
    bronze_df = spark.read.format("delta").load(bronze_path)

    assert bronze_df.count() == len(CRM_EVENTS_DAY_1) + len(CRM_EVENTS_DAY_2)
    assert bronze_df.select("event_id").distinct().count() == bronze_df.count()
    rows_per_day = {
        row["_batch_date"]: row["count"]
        for row in bronze_df.groupBy("_batch_date").count().collect()
    }
    assert rows_per_day == {
        date(2026, 1, 1): len(CRM_EVENTS_DAY_1),
        date(2026, 1, 2): len(CRM_EVENTS_DAY_2),
    }
    assert METADATA_COLUMNS.issubset(set(bronze_df.columns))
    assert (
        bronze_df.filter(
            "_batch_date IS NULL OR _ingested_at IS NULL OR _source_file IS NULL"
        ).count()
        == 0
    )
    day_2_files = {
        row["_source_file"]
        for row in bronze_df.filter("_batch_date = '2026-01-02'").select("_source_file").collect()
    }
    assert len(day_2_files) == 1
    assert day_2_files.pop().endswith("crm_events/date=2026-01-02/part-000.jsonl")


def test_ingest_crm_events_keeps_raw_payload_and_timestamp(spark, tmp_path: Path) -> None:
    landing_root = tmp_path / "landing"
    lakehouse_root = tmp_path / "lakehouse"
    _write_crm_events_jsonl(landing_root, "2026-01-01", CRM_EVENTS_DAY_1)
    _write_crm_events_jsonl(landing_root, "2026-01-02", CRM_EVENTS_DAY_2)
    _ingest_crm(spark, landing_root, lakehouse_root, "2026-01-01")
    _ingest_crm(spark, landing_root, lakehouse_root, "2026-01-02")

    bronze_df = spark.read.format("delta").load(
        join_path(str(lakehouse_root), "bronze", "crm_events")
    )
    assert dict(bronze_df.dtypes)["payload"] == "string"
    assert dict(bronze_df.dtypes)["timestamp"] == "string"

    stored = {row["event_id"]: row for row in bronze_df.collect()}
    for event in CRM_EVENTS_DAY_1 + CRM_EVENTS_DAY_2:
        row = stored[event["event_id"]]
        assert json.loads(row["payload"]) == event["payload"]
        assert row["timestamp"] == event["timestamp"]
        assert row["event_type"] == event["event_type"]
        assert row["client_id"] == event["client_id"]


def test_ingest_crm_events_missing_drop_fails_and_leaves_bronze_unchanged(
    spark, tmp_path: Path
) -> None:
    landing_root = tmp_path / "landing"
    lakehouse_root = tmp_path / "lakehouse"
    bronze_path = join_path(str(lakehouse_root), "bronze", "crm_events")

    with pytest.raises(FileNotFoundError, match="batch_date=2026-01-01"):
        _ingest_crm(spark, landing_root, lakehouse_root, "2026-01-01")
    assert not Path(bronze_path).exists()

    _write_crm_events_jsonl(landing_root, "2026-01-01", CRM_EVENTS_DAY_1)
    _ingest_crm(spark, landing_root, lakehouse_root, "2026-01-01")

    with pytest.raises(FileNotFoundError, match="batch_date=2026-01-03"):
        _ingest_crm(spark, landing_root, lakehouse_root, "2026-01-03")
    bronze_df = spark.read.format("delta").load(bronze_path)
    assert bronze_df.count() == len(CRM_EVENTS_DAY_1)


def test_ingest_crm_events_keeps_malformed_lines_in_corrupt_record(spark, tmp_path: Path) -> None:
    landing_root = tmp_path / "landing"
    lakehouse_root = tmp_path / "lakehouse"
    broken_line = '{"event_id":"EVT-BROKEN","client_id":"CLI_0002","payload":{"path":'
    day_dir = landing_root / "crm_events" / "date=2026-01-01"
    day_dir.mkdir(parents=True)
    lines = [json.dumps(event) for event in CRM_EVENTS_DAY_1] + [broken_line]
    (day_dir / "part-000.jsonl").write_text("\n".join(lines) + "\n", encoding="utf-8")

    _ingest_crm(spark, landing_root, lakehouse_root, "2026-01-01")

    bronze_df = spark.read.format("delta").load(
        join_path(str(lakehouse_root), "bronze", "crm_events")
    )
    assert bronze_df.count() == len(CRM_EVENTS_DAY_1) + 1

    corrupt_rows = bronze_df.filter("_corrupt_record IS NOT NULL").collect()
    assert len(corrupt_rows) == 1
    assert corrupt_rows[0]["_corrupt_record"] == broken_line
    # Spark may fill fields parsed before the break (here event_id), so Silver must
    # quarantine on `_corrupt_record IS NOT NULL`, not on NULL columns.
    assert corrupt_rows[0]["_batch_date"] == date(2026, 1, 1)

    valid_rows = bronze_df.filter("_corrupt_record IS NULL")
    assert {row["event_id"] for row in valid_rows.collect()} == {
        event["event_id"] for event in CRM_EVENTS_DAY_1
    }


def test_ingest_crm_events_empty_drop_fails(spark, tmp_path: Path) -> None:
    landing_root = tmp_path / "landing"
    lakehouse_root = tmp_path / "lakehouse"
    day_dir = landing_root / "crm_events" / "date=2026-01-01"
    day_dir.mkdir(parents=True)
    (day_dir / "part-000.jsonl").write_text("", encoding="utf-8")

    with pytest.raises(ValueError, match="Empty crm_events drop"):
        _ingest_crm(spark, landing_root, lakehouse_root, "2026-01-01")
    assert not Path(join_path(str(lakehouse_root), "bronze", "crm_events")).exists()
