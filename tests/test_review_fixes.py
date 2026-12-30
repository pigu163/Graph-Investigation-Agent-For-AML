"""Exercise alert pagination and case ownership against disposable PostgreSQL."""

import os
from datetime import datetime
from pathlib import Path
from unittest.mock import MagicMock
from uuid import uuid4

import psycopg
import pytest
from fastapi import HTTPException
from psycopg import sql
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from graph_investigation_agent_for_aml.streaming.schema import CREATE_TABLE
from graph_investigation_agent_for_aml.web_api import cases, monitoring, service
from graph_investigation_agent_for_aml.web_api.alert_groups import group_alerts


@pytest.fixture
def review_db(monkeypatch):
    dsn = os.getenv("AML_SNAPSHOT_TEST_DSN")
    if not dsn:
        pytest.skip("requires isolated PostgreSQL")
    schema = f"review_test_{uuid4().hex}"
    with psycopg.connect(dsn, autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE SCHEMA {} ").format(sql.Identifier(schema)))
        connect = lambda: psycopg.connect(dsn, row_factory=dict_row, options=f"-c search_path={schema}")
        with connect() as conn:
            conn.execute(CREATE_TABLE)
            conn.execute((Path(__file__).resolve().parents[1] / "flink/schema.sql").read_text())
        for module in (cases, monitoring, service):
            monkeypatch.setattr(module, "db_connect", connect)
        try:
            yield connect
        finally:
            admin.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


def make_signal(account, kind, event, alert_id):
    transaction = {"transaction_id": f"t-{alert_id}", "source_bank": "B", "source_account": account,
                   "destination_bank": "B", "destination_account": "Z"}
    return {"alert_id": alert_id, "source_dataset": "dataset", "bank_id": "B", "account_id": account,
            "currency": "USD", "alert_type": kind, "event_time": event.isoformat(),
            "transaction_id": transaction["transaction_id"], "transaction": transaction,
            "rule_version": "v1"}


def test_alert_page_ranks_all_windows_before_pagination(review_db):
    signals = [make_signal(f"low-{i:03}", "large_transaction", datetime(2026, 1, 2), f"low-{i}")
               for i in range(110)]
    signals += [make_signal("old-high", kind, datetime(2026, 1, 1), f"high-{i}")
                for i, kind in enumerate(("fan_in", "fan_out", "high_turnover"))]
    with review_db() as conn:
        for signal in signals:
            conn.execute("""INSERT INTO risk_alerts (alert_id, source_dataset, transaction_id, event_time, payload, detected_at)
                            VALUES (%s, %s, %s, %s, %s, %s)""",
                         (signal["alert_id"], signal["source_dataset"], signal["transaction_id"],
                          signal["event_time"], Jsonb(signal), signal["event_time"]))
        high = [dict(s, detected_at=s["event_time"] + "+00:00") for s in signals[-3:]]
        group_id = group_alerts(high)[0]["group_id"]
        conn.execute("INSERT INTO investigation_queue (alert_id, party, group_id) VALUES (%s, 'sender', %s)",
                     (signals[-1]["alert_id"], group_id))
    first = monitoring.read_alerts(page=1, page_size=10)
    assert first["total"] == 111 and first["alerts"][0]["account_id"] == "old-high"
    assert first["alerts"][0]["priority"] == "high"
    assert len(first["alerts"][0]["signals"]) == 3
    assert first["alerts"][0]["investigation_status"] == "queued"
    assert monitoring.read_alerts(search="old-high", status="queued")["total"] == 1
    assert monitoring.read_alerts(priority="high", rule="fan_out")["total"] == 1
    assert monitoring.read_alerts(start="2026-01-02T00:00:00", page=12, page_size=10)["total"] == 110
    assert monitoring.read_alerts(page=99)["total"] == 111
    assert not {g["group_id"] for g in first["alerts"]} & {
        g["group_id"] for g in monitoring.read_alerts(page=2, page_size=10)["alerts"]}


def test_case_owner_protects_active_case_and_reveals_interruption(review_db):
    case = {"case_id": str(uuid4())}
    owner = service.reserve_case(case)
    assert cases.get_investigation(case["case_id"])["status"] == "pending"
    owner.close()
    interrupted = cases.get_investigation(case["case_id"])
    assert interrupted["status"] == "failed"
    assert "interrupted" in interrupted["error"].lower()


def test_alert_pages_keep_window_and_policy_boundaries(review_db):
    event = datetime(2026, 1, 1, 10, 5)
    first = make_signal("A", "fan_in", event, "first")
    first.update(window_start="2026-01-01T10:00:00", window_end="2026-01-01T10:15:00",
                 rule_version="demo-settings-first")
    second = make_signal("A", "high_inflow", event, "second")
    second.update(window_start=first["window_start"], window_end=first["window_end"],
                  rule_version="demo-settings-second")
    third = make_signal("A", "high_inflow", event, "third")
    third.update(window_start=first["window_start"], window_end=first["window_end"],
                 rule_version=first["rule_version"])
    with review_db() as conn:
        for signal in (first, second, third):
            conn.execute("""INSERT INTO risk_alerts (alert_id, source_dataset, transaction_id, event_time, payload)
                            VALUES (%s, %s, %s, %s, %s)""",
                         (signal["alert_id"], signal["source_dataset"], signal["transaction_id"],
                          signal["event_time"], Jsonb(signal)))
        conn.execute("INSERT INTO alert_policy_settings VALUES ('concentration', TRUE, 'high')")
    result = monitoring.read_alerts()
    assert result["total"] == 2
    assert result["alerts"][0]["priority"] == "high"
    assert {signal["alert_id"] for signal in result["alerts"][0]["signals"]} == {"first", "third"}
    assert result["alerts"][1]["priority"] == "low"


def test_dispatcher_entry_point_persists_case(review_db, monkeypatch):
    case = {"case_id": str(uuid4())}
    monkeypatch.setattr(service, "execute_investigation", lambda conn, case: {"case": case})
    with review_db() as conn:
        assert service.run_investigation(conn, case)["case"] == case
    with review_db() as conn:
        assert conn.execute("SELECT status FROM investigation_cases WHERE case_id = %s", (case["case_id"],)).fetchone()["status"] == "running"


def test_dispatcher_does_not_reserve_case_without_capacity(monkeypatch):
    owner = MagicMock()
    owner.execute.return_value.fetchone.return_value = {"available": False}
    monkeypatch.setattr(service, "db_connect", lambda: owner)
    with pytest.raises(HTTPException) as error:
        service.run_investigation(None, {"case_id": str(uuid4())})
    assert error.value.status_code == 429
    assert owner.execute.call_count == 1
    owner.close.assert_called_once()
