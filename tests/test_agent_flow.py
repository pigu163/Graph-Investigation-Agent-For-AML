"""Small checks for the hypothesis loop and verified transaction selection."""

import time
from unittest.mock import MagicMock

import pytest
from psycopg.errors import QueryCanceled

from graph_investigation_agent_for_aml.agent.agents.investigator import merge_hypotheses
from graph_investigation_agent_for_aml.agent.agents.scripted import scripted_decision
from graph_investigation_agent_for_aml.agent.cli import normalize_model_payload
from graph_investigation_agent_for_aml.agent.evaluation import (
    compare_reports,
    run_baseline,
)
from graph_investigation_agent_for_aml.agent.nodes import execution, planning
from graph_investigation_agent_for_aml.agent.nodes.planning import build_plan_node
from graph_investigation_agent_for_aml.agent.report import build_report, render_report


def test_merge_keeps_a_benign_hypothesis():
    """Check hypothesis merging so legitimate explanations remain available.

    Given only a suspicious hypothesis, a benign hypothesis is added.
    """
    merged = merge_hypotheses([], [{"id": "h1", "kind": "suspicious", "claim": "Rapid movement"}])
    assert any(item["kind"] == "benign" for item in merged)


def test_planner_accepts_hypotheses_and_action():
    """Check planner handling of a valid model decision after baseline tools.

    The selected graph expansion is retained and a benign hypothesis is present.
    """
    def decide(_prompt, _context):
        return {"action": "expand_transaction_graph", "purpose": "Check local paths.", "hypotheses": [
            {"id": "h1", "claim": "Rapid pass-through", "kind": "suspicious"},
        ]}

    node = build_plan_node(decide, time.monotonic() + 5, 8)
    state = {"case": {}, "events": [{"action": "get_account_profile"}, {"action": "get_transactions"}],
             "evidence": [], "graph_data": {}}
    result = node(state)
    assert result["next_action"] == "expand_transaction_graph"
    assert any(item["kind"] == "benign" for item in result["hypotheses"])


@pytest.mark.parametrize("failure", [TimeoutError("provider timeout"), ValueError("invalid response")])
def test_planner_reports_model_failures_after_baseline(failure):
    """Finish with a reportable model error instead of discarding prior evidence."""
    def decide(_prompt, _context):
        raise failure

    node = build_plan_node(decide, time.monotonic() + 5, 8)
    result = node({"case": {}, "events": [{"action": "get_account_profile"},
                                             {"action": "get_transactions"}], "evidence": []})
    assert result == {"next_action": "finish", "stop_reason": f"model_error: {type(failure).__name__}"}


def test_tool_timeout_records_failed_event_after_rollback(monkeypatch):
    """Keep the graph alive when a bounded analytical query times out."""
    class Transaction:
        rolled_back = False

        def __enter__(self):
            return self

        def __exit__(self, exc_type, _exc, _traceback):
            self.rolled_back = exc_type is not None
            return False

    class Connection:
        def __init__(self):
            self.transaction_context = Transaction()

        def transaction(self):
            return self.transaction_context

        def execute(self, _statement):
            return None

    connection = Connection()
    monkeypatch.setattr(execution, "execute", lambda *_args: (_ for _ in ()).throw(QueryCanceled("timeout")))
    node = execution.build_tool_node(connection, time.monotonic() + 5)
    result = node({"case": {}, "next_action": "get_transactions", "events": [], "evidence": []})
    assert result["events"][0]["status"] == "failed"
    assert result["events"][0]["error"] == "statement_timeout"
    assert connection.transaction_context.rolled_back


@pytest.fixture
def tx():
    return {"transaction_id": "T1", "event_time": "2026-01-01T09:01:00", "source_bank": "A",
          "source_account": "A1", "destination_bank": "B", "destination_account": "B1",
          "amount_paid": "100", "payment_currency": "USD", "amount_received": "100",
          "receiving_currency": "USD"}


def test_report_only_selects_transactions_verified_by_graph(tx):
    """Check that a cycle finding can reference a transaction in the graph evidence.

    The verified transaction is selected and the conclusion requests review.
    """
    report = build_report({"case": {}, "stop_reason": "agent_finished", "hypotheses": [], "evidence": [
        {"tool": "expand_transaction_graph", "result": {"transactions": [tx]}},
        {"tool": "detect_cycles", "result": [{"transactions": [tx]}]},
    ]})
    assert report["selected_transaction_ids"] == ["T1"]
    assert report["conclusion"] == "review"


@pytest.mark.parametrize("reason", ["agent_finished", "model_error: JSONDecodeError", "tool_budget_exhausted"])
def test_no_pattern_analysis_is_insufficient(reason):
    """Check reports without pattern evidence across several stop reasons.

    Every case is classified as insufficient data.
    """
    report = build_report({"case": {}, "stop_reason": reason, "evidence": []})
    assert report["conclusion"] == "insufficient_data"


@pytest.mark.parametrize("tool", ["detect_fan_in", "detect_fan_out"])
@pytest.mark.parametrize("detected", [True, False, None])
def test_fan_selection_requires_positive_detection_unless_triggered(tx, tool, detected):
    """Check how fan-in and fan-out detection affect transaction selection.

    Positive detections select the transaction, negative or unknown results do not,
    and a verified triggering transaction remains selected in every case.
    """
    state = {"case": {}, "stop_reason": "agent_finished", "evidence": [
        {"tool": "expand_transaction_graph", "result": {"transactions": [tx]}},
        {"tool": tool, "result": {"transactions": [tx], "detected": detected},
         "scope": {"truncated": detected is None}},
    ]}
    report = build_report(state)
    assert report["selected_transaction_ids"] == (["T1"] if detected else [])
    assert report["conclusion"] == {True: "review", False: "no_additional_signal", None: "insufficient_data"}[detected]
    state["case"]["transaction_id"] = "T1"
    assert build_report(state)["selected_transaction_ids"] == ["T1"]


@pytest.mark.parametrize("status", ["supported", "rejected"])
def test_invalid_pattern_cannot_support_hypothesis(status):
    """Check that malformed cycle evidence cannot justify a hypothesis.

    The report records a validation error, removes the reference and marks it inconclusive.
    """
    report = build_report({"case": {}, "stop_reason": "agent_finished",
                           "hypotheses": [{"claim": "Cycle", "status": status, "evidence_refs": [0]}],
                           "evidence": [{"tool": "detect_cycles", "result": [{"transaction_id": "missing"}]}]})
    assert report["validation_errors"]
    assert report["hypotheses"][0]["evidence_refs"] == []
    assert report["hypotheses"][0]["status"] == "inconclusive"


def test_model_requires_explicit_action():
    """Check model response normalization for missing and alternate action fields.

    Missing action raises ValueError and each accepted field normalizes to finish.
    """
    with pytest.raises(ValueError):
        normalize_model_payload({"hypotheses": []})
    for key in ("action", "next_action", "tool"):
        assert normalize_model_payload({key: "finish"})["action"] == "finish"


@pytest.mark.parametrize("scope,search,expected", [(True, False, "inconclusive"), (False, True, "inconclusive"),
                                                  (False, False, "rejected")])
def test_scripted_empty_rapid_result(scope, search, expected):
    """Check the scripted decision after an empty rapid pass-through search.

    Truncated searches remain inconclusive and a complete empty search is rejected.
    """
    item = {"tool": "detect_rapid_pass_through", "result": [], "scope": {"truncated": scope},
            "search_truncated": search}
    decision = scripted_decision("", {"available_actions": ["finish"], "evidence": [item]})
    assert decision["hypotheses"][0]["status"] == expected


def test_fixed_baseline_reports_pattern_outcomes(monkeypatch):
    """Check the fixed baseline and comparison using controlled tool results.

    Fan-in is reported as observed and rapid onward transfers as not observed.
    """
    def execute(_conn, _case, action, _graph):
        results = {"expand_transaction_graph": {"transactions": []},
                   "detect_fan_in": {"detected": True}, "detect_rapid_pass_through": []}
        return {"tool": action, "result": results.get(action, {})}

    monkeypatch.setattr(execution, "execute", execute)
    report, elapsed = run_baseline(MagicMock(), {}, max_tools=8, timeout_seconds=30)
    comparison = compare_reports(report, report, agent_seconds=elapsed, baseline_seconds=elapsed)
    assert comparison["baseline"]["hypotheses"] == {
        "Concentrated incoming transfers": "indicator_observed",
        "Rapid onward transfers": "indicator_not_observed",
    }


@pytest.mark.parametrize("action", ["finish", "expand_transaction_graph"])
def test_expired_decision_cannot_finish_successfully_or_schedule_tool(monkeypatch, action):
    """Check decisions returned after the investigation deadline.

    Both finish and tool actions stop with time_budget_exhausted.
    """
    clock = MagicMock()
    clock.monotonic.return_value = 0
    monkeypatch.setattr(planning, "time", clock)

    def decide(_prompt, _context):
        clock.monotonic.return_value = 10
        return {"action": action, "purpose": "Check transfers."}

    node = build_plan_node(decide, deadline=10, max_tools=8)
    result = node({"case": {}, "events": [{"action": "get_account_profile"}, {"action": "get_transactions"}]})
    assert result == {"next_action": "finish", "stop_reason": "time_budget_exhausted"}


@pytest.mark.parametrize(("finding", "expected"), [
    ({"tool": "detect_rapid_pass_through", "result": [], "search_truncated": True}, "inconclusive"),
    ({"tool": "detect_cycles", "result": [], "scope": {"truncated": True}}, "inconclusive"),
    ({"tool": "detect_fan_in", "result": {"detected": None}, "scope": {"truncated": True}}, "inconclusive"),
    ({"tool": "detect_rapid_pass_through", "result": []}, "rejected"),
])
def test_model_rejection_requires_complete_search(finding, expected):
    """Check that rejection requires a complete negative pattern search.

    Truncated results become inconclusive, complete empty results remain rejected,
    and the report summary and rendering include the resulting status.
    """
    report = build_report({
        "case": {}, "stop_reason": "agent_finished", "evidence": [finding],
        "hypotheses": [{"claim": "Pattern present", "status": "rejected", "evidence_refs": [0]}],
    })
    assert report["hypotheses"][0]["status"] == expected
    assert f"Pattern present: {expected}" in report["summary"]
    assert f"Pattern present: {expected} (evidence[0])" in render_report(report)


def test_truncated_search_preserves_observed_indicator():
    """Check positive fan-out evidence from a truncated graph.

    An already observed indicator still supports the hypothesis.
    """
    report = build_report({
        "case": {}, "stop_reason": "agent_finished",
        "evidence": [{"tool": "detect_fan_out", "result": {"detected": True}, "scope": {"truncated": True}}],
        "hypotheses": [{"claim": "Fan-out", "status": "supported", "evidence_refs": [0]}],
    })
    assert report["hypotheses"][0]["status"] == "supported"


def test_history_is_available_before_expansion_and_reportable():
    """Let the Agent request historical context and cite it without a graph."""
    def decide(_prompt, context):
        assert "expand_transaction_graph" in context["available_actions"]
        assert "detect_fan_in" not in context["available_actions"]
        return {"action": "compare_account_history", "purpose": "Check for recurring settlement.",
                "hypotheses": [{"id": "h1", "claim": "Recurring settlement", "kind": "benign"}]}

    node = build_plan_node(decide, time.monotonic() + 5, 8)
    state = {"case": {}, "events": [{"action": "get_account_profile"}, {"action": "get_transactions"}]}
    assert node(state)["next_action"] == "compare_account_history"
    history = {"tool": "compare_account_history", "result": {"history": []}}
    report = build_report({**state, "stop_reason": "agent_finished", "evidence": [history],
                           "hypotheses": [{"claim": "History is limited", "kind": "data_limitation",
                                           "status": "supported", "evidence_refs": [0]}]})
    assert report["hypotheses"][0]["evidence_refs"] == [0]
    assert report["evidence"] == [history]
    assert report["selected_transaction_ids"] == []
