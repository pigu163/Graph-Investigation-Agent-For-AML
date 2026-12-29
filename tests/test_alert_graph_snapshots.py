"""Exercise alert snapshots against an isolated PostgreSQL test database."""

import os
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from pathlib import Path
from uuid import uuid4

import psycopg
import pytest
from fastapi import HTTPException
from psycopg import sql
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from graph_investigation_agent_for_aml.agent.tools import execute
from graph_investigation_agent_for_aml.graph_analysis.expansion import (
    expand_transaction_graph,
)
from graph_investigation_agent_for_aml.streaming.schema import CREATE_TABLE
from graph_investigation_agent_for_aml.web_api import cases
from graph_investigation_agent_for_aml.web_api.service import archived_trigger


@pytest.fixture
def snapshot_db():
    """Provide connections scoped to a disposable test schema."""
    dsn = os.getenv("AML_SNAPSHOT_TEST_DSN")
    if not dsn:
        pytest.skip("requires isolated PostgreSQL")
    schema = f"snapshot_test_{uuid4().hex}"
    with psycopg.connect(dsn, autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        try:
            yield lambda: psycopg.connect(dsn, row_factory=dict_row, options=f"-c search_path={schema}")
        finally:
            admin.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


def test_snapshot_reuses_two_hop_graph_across_alerts(monkeypatch, snapshot_db):
    """Check fixed event time, parallel edges, concurrent writes, and live Agent evidence."""
    connect = snapshot_db
    monkeypatch.setattr(cases, "db_connect", connect)
    trigger = {
        "source_bank": "1", "source_account": "A", "destination_bank": "1",
        "destination_account": "B", "event_time": "2026/12/29 10:00",
        "amount_paid": "1.23", "amount_received": "1.23",
        "payment_currency": "USD", "receiving_currency": "USD",
    }
    alert = {"source_dataset": "snapshot-test", "transaction_id": "anchor", "transaction": trigger}
    with connect() as conn:
        conn.execute(CREATE_TABLE)
        conn.execute((Path(__file__).resolve().parents[1] / "flink/schema.sql").read_text())
        conn.execute("""
            INSERT INTO transactions (transaction_id, source_dataset, event_time, source_bank, source_account,
                destination_bank, destination_account, amount_paid, amount_received, payment_currency,
                receiving_currency, payment_format, ingested_at, kafka_topic, kafka_partition, kafka_offset, raw_event)
            SELECT id, 'snapshot-test', time::timestamp, '1', src, '1', dst, 1.23, 1.23, 'USD', 'USD',
                'ACH', now(), 'test', 0, row_number() OVER (), '{}'::jsonb
            FROM (VALUES
                ('anchor', '2026-12-29 10:00', 'A', 'B'),
                ('parallel', '2026-12-29 09:55', 'A', 'B'),
                ('left', '2026-12-29 09:54', 'C', 'A'),
                ('right', '2026-12-29 09:53', 'B', 'D'),
                ('second', '2026-12-29 09:52', 'E', 'C'),
                ('third', '2026-12-29 09:51', 'F', 'E'),
                ('future', '2026-12-29 10:01', 'D', 'G')
            ) AS edges(id, time, src, dst)
        """)
        conn.execute("""
            INSERT INTO risk_alerts (alert_id, source_dataset, transaction_id, event_time, payload)
            SELECT id, 'snapshot-test', 'anchor', '2026-12-29 10:00', %s FROM unnest(ARRAY['one', 'two']) AS id
        """, (Jsonb(alert),))
        case = cases.investigation_case(conn, "one", "recipient")
        assert execute(conn, case, "expand_transaction_graph", None).get("snapshot_id") is None

    with ThreadPoolExecutor(max_workers=2) as pool:
        first, second = pool.map(cases.alert_graph_snapshot, ["one", "two"])
    assert first == second
    edges = {row["transaction_id"]: row for row in first["result"]["transactions"]}
    assert set(edges) == {"anchor", "parallel", "left", "right", "second"}
    assert edges["anchor"]["amount_paid"] == "1.23"
    assert cases.alert_graph_snapshot("one") == first
    with pytest.raises(HTTPException) as missing:
        cases.alert_graph_snapshot("unknown")
    assert missing.value.status_code == 404
    with connect() as conn:
        # Emulate an in-window edge becoming visible after the graph was saved.
        conn.execute("UPDATE transactions SET event_time = '2026-12-29 09:50' WHERE transaction_id = 'future'")
        evidence = execute(conn, case, "expand_transaction_graph", None)
        assert evidence["scope"]["target"]["account_id"] == "B"
        assert "future" in {row["transaction_id"] for row in evidence["result"]["transactions"]}
        assert "future" not in edges
        _, anchor = archived_trigger(conn, "one")
        cutoff = anchor["event_time"]
        limited = expand_transaction_graph(
            conn, "snapshot-test", "1", "A", cutoff - timedelta(hours=24),
            cutoff + timedelta(microseconds=1), max_edges=1, anchor=anchor,
        )
        assert limited["scope"]["truncation_reason"] == "max_edges"
        assert [row["transaction_id"] for row in limited["result"]["transactions"]] == ["anchor"]


def test_agent_compares_aligned_account_history(snapshot_db):
    """Check historical overlap, coverage, and both investigation cutoffs."""
    with snapshot_db() as conn:
        conn.execute(CREATE_TABLE)
        conn.execute("""
            INSERT INTO transactions (transaction_id, source_dataset, event_time, source_bank, source_account,
                destination_bank, destination_account, amount_paid, amount_received, payment_currency,
                receiving_currency, payment_format, ingested_at, stored_at, kafka_topic, kafka_partition,
                kafka_offset, raw_event)
            SELECT id, 'history-test', event_time::timestamp, '1', src, '1', dst,
                10, 10, 'USD', 'USD', 'ACH', stored_at::timestamptz, stored_at::timestamptz,
                'test', 0, row_number() OVER (), '{}'::jsonb
            FROM (VALUES
                ('earliest', '2026-12-07 12:00', 'X', 'Y', '2026-12-07 12:01Z'),
                ('older', '2026-12-15 08:00', 'B', 'A', '2026-12-15 08:01Z'),
                ('last-week', '2026-12-22 08:00', 'A', 'B', '2026-12-22 08:01Z'),
                ('repeat', '2026-12-29 08:00', 'A', 'B', '2026-12-29 08:01Z'),
                ('new', '2026-12-29 09:00', 'A', 'C', '2026-12-29 09:01Z'),
                ('stored-late', '2026-12-29 09:00', 'A', 'D', '2026-12-29 10:30Z'),
                ('cutoff', '2026-12-29 10:00', 'A', 'E', '2026-12-29 10:00Z')
            ) AS fixture(id, event_time, src, dst, stored_at)
        """)
        result = execute(conn, {
            "dataset": "history-test", "bank": "1", "account": "A",
            "start": "2026-12-29T07:00:00", "end": "2026-12-29T10:00:00",
            "as_of": "2026-12-29T10:00:00+00:00",
        }, "compare_account_history", None)["result"]

    outbound = next(row for row in result["current"]["activity"] if row["direction"] == "out")
    assert outbound["transaction_count"] == 2
    assert outbound["distinct_counterparty_count"] == 2
    assert outbound["seen_counterparty_count"] == 1
    assert outbound["last_movement"] == "2026-12-29T09:00:00"
    assert [window["bracketed"] for window in result["history"]] == [True, True, True, False]
    assert sum(row["transaction_count"] for row in result["history"][2]["activity"]) == 0
