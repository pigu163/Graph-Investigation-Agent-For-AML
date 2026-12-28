"""Checks for the public interfaces retained by the module split."""

from pathlib import Path

from graph_investigation_agent_for_aml.api import app
from graph_investigation_agent_for_aml.graph_investigation import (
    detect_fan_out,
    trace_fund_flow,
)
from graph_investigation_agent_for_aml.prompts import SYSTEM_PROMPT
from graph_investigation_agent_for_aml.streaming.replay import build_event
from graph_investigation_agent_for_aml.streaming.transactions import transaction_values


def test_api_routes_remain_registered():
    """Check key API endpoints after the module split.

    Alert, investigation, queue and graph routes remain registered with their methods.
    """
    routes = {(route.path, method) for route in app.routes for method in route.methods}
    assert {("/api/alerts", "GET"), ("/api/alerts/stream", "GET"),
            ("/api/investigations", "POST"), ("/api/investigation-queue", "POST"),
            ("/api/investigations/{case_id}/graph", "GET")} <= routes


def test_prompt_and_streaming_event():
    """Check prompt loading and conversion of a replay event.

    The prompt contains its investigator instruction, the transaction ID is stable,
    and the evaluation label is excluded from the stored values.
    """
    assert "evidence-grounded transaction investigator" in SYSTEM_PROMPT
    event = build_event(Path("sample.csv"), 1, ["2024/01/01 00:00", "1", "01", "2", "02",
                        "10", "USD", "10", "USD", "cash", "0"])
    values = transaction_values(event)
    assert values["transaction_id"] == "sample:1"
    assert values["is_laundering"] is None


def test_graph_facade_runs_analysis():
    """Check graph analysis through the public import interface on an empty graph.

    Fan-out is not detected and fund-flow search returns no paths.
    """
    graph = {"query": {"direction": "all"}, "scope": {"target": {"bank_id": "1", "account_id": "01"},
             "truncated": False}, "result": {"nodes": [{"bank_id": "1", "account_id": "01"}],
             "transactions": []}}
    assert detect_fan_out(graph)["result"]["detected"] is False
    assert trace_fund_flow(graph)["result"] == []
