"""Check that parallel worker connections use the original database snapshot."""

import os
from time import monotonic
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql
from psycopg.rows import dict_row

from graph_investigation_agent_for_aml.agent.snapshot import (
    export_snapshot,
    worker_connection,
)


def test_worker_imports_parent_read_only_snapshot():
    """A worker cannot see rows committed after the parent snapshot began."""
    dsn = os.getenv("AML_SNAPSHOT_TEST_DSN")
    if not dsn:
        pytest.skip("requires isolated PostgreSQL")
    schema = f"batch_snapshot_{uuid4().hex}"
    with psycopg.connect(dsn, autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        try:
            with psycopg.connect(dsn, options=f"-c search_path={schema}") as writer:
                writer.execute("CREATE TABLE items (n int)")
                writer.execute("INSERT INTO items VALUES (1)")
            with psycopg.connect(dsn, row_factory=dict_row, options=f"-c search_path={schema}") as parent:
                parent.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
                assert parent.execute("SELECT count(*) AS n FROM items").fetchone()["n"] == 1
                snapshot_id = export_snapshot(parent)
                with psycopg.connect(dsn, options=f"-c search_path={schema}") as writer:
                    writer.execute("INSERT INTO items VALUES (2)")
                with worker_connection(parent, snapshot_id, deadline=monotonic() + 10) as worker:
                    assert worker.execute("SELECT count(*) AS n FROM items").fetchone()["n"] == 1
                    assert worker.execute("SHOW transaction_read_only").fetchone()["transaction_read_only"] == "on"
        finally:
            admin.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


def test_worker_skips_connection_when_deadline_expires(monkeypatch):
    """An expired queued worker must leave PostgreSQL untouched."""
    def unexpected_connect(**_params):
        pytest.fail("Expired worker attempted to connect")

    class Info:
        password = ""

        def get_parameters(self):
            return {}

    class Parent:
        info = Info()

    monkeypatch.setattr(psycopg, "connect", unexpected_connect)
    with pytest.raises(TimeoutError), worker_connection(Parent(), "unused", deadline=monotonic() - 1):
        pytest.fail("Expired worker opened a connection")
