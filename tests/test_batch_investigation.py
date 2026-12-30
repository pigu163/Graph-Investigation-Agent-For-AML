"""Behavior checks for isolated, bounded hypothesis batches."""

from threading import Barrier
from time import sleep

import pytest
from conftest import decision_factory
from psycopg.errors import QueryCanceled

from graph_investigation_agent_for_aml.agent.cli import report_exit_code
from graph_investigation_agent_for_aml.agent.nodes import hypothesis


def test_batches_run_parallel_with_isolated_context_and_evidence(isolated_graph):
    """Workers run together, while later batches see only merged prior results."""
    decide, contexts = decision_factory(barrier=Barrier(2))
    result = isolated_graph(decide)
    report = result["report"]
    assert [batch["batch"] for batch in report["batches"]] == [1, 2]
    assert len(report["hypotheses"]) == 3
    assert report_exit_code(report) == 0
    for context in contexts:
        worker_id = context["hypothesis"]["id"]
        assert all(event["hypothesis_id"] == worker_id for event in context["events"])
        assert len(context["hypotheses"]) == 1
        assert len(context["evidence"]) == 2 + len(context["events"])
    for item in report["hypotheses"]:
        for index in item["evidence_refs"]:
            assert report["evidence"][index]["hypothesis_id"] == item["id"]
    assert len(report["findings"]) == 3
    assert len({item["evidence_index"] for item in report["findings"]}) == 3


def test_case_and_hypothesis_budgets_stop_workers(isolated_graph):
    """Concurrent workers cannot overspend either the case or per-worker budget."""
    decide, _ = decision_factory(second_batch=False)
    result = isolated_graph(decide, max_tools=3, max_hypothesis_tools=1)
    report = result["report"]
    assert len(report["events"]) == 3
    assert report_exit_code(report) == 2
    assert any(item["stop_reason"] in {"tool_budget_exhausted", "hypothesis_tool_budget_exhausted"}
               for batch in report["batches"] for item in batch["hypotheses"])


def test_batch_limit_and_deadline_are_partial(isolated_graph):
    """Reaching a configured batch limit or deadline does not report completion."""
    decide, _ = decision_factory()
    report = isolated_graph(decide, max_batches=1)["report"]
    assert report["stop_reason"] == "batch_budget_exhausted"
    assert report_exit_code(report) == 2

    def slow(_prompt, _context):
        sleep(0.03)
        return {"action": "finish", "purpose": "Finished", "hypotheses": []}

    report = isolated_graph(slow, timeout_seconds=0.01)["report"]
    assert report["stop_reason"] == "time_budget_exhausted"
    assert report_exit_code(report) == 2


def test_failed_tool_is_attributed_and_partial(isolated_graph, monkeypatch):
    """An individual timeout remains attached to the correct hypothesis."""
    def fail(_connection, _case, action, _graph):
        if action == "detect_fan_in":
            raise QueryCanceled("timeout")
        return {"tool": action, "result": {"nodes": [], "transactions": []}}

    monkeypatch.setattr(hypothesis, "execute", fail)
    decide, _ = decision_factory(second_batch=False)
    report = isolated_graph(decide)["report"]
    failed = [event for event in report["events"] if event["status"] == "failed"]
    assert len(failed) == 2
    assert {event["hypothesis_id"] for event in failed} == {"b1-h1", "b1-h2"}
    assert len([item for item in report["evidence"] if item["tool"] == "expand_transaction_graph"]) == 2
    assert report_exit_code(report) == 1


@pytest.mark.parametrize("max_calls", [2, 20])
def test_parallel_model_budget_is_atomic(monkeypatch, max_calls):
    """Concurrent provider requests never exceed the shared model limit."""
    import json
    from concurrent.futures import ThreadPoolExecutor
    from io import BytesIO
    from urllib.error import URLError

    from graph_investigation_agent_for_aml.agent.errors import ModelBudgetExceeded
    from graph_investigation_agent_for_aml.agent.model_client import model_decision

    payload = {"choices": [{"message": {"content": '{"action":"finish","purpose":"Done"}'}}],
               "usage": {"prompt_tokens": 3, "completion_tokens": 2}}
    monkeypatch.setattr("urllib.request.urlopen", lambda *_args, **_kwargs: BytesIO(json.dumps(payload).encode()))
    decide = model_decision("test-key", max_calls=max_calls)

    def attempt(_index):
        try:
            return decide("", {"evidence": []})["action"]
        except ModelBudgetExceeded:
            return "limited"
        except URLError:
            pytest.fail("The mocked provider should not use the network")

    with ThreadPoolExecutor(max_workers=8) as pool:
        outcomes = list(pool.map(attempt, range(max_calls + 6)))
    assert outcomes.count("finish") == max_calls
    assert outcomes.count("limited") == 6
    assert decide.calls == max_calls
    assert decide.usage == {"prompt_tokens": 3 * max_calls, "completion_tokens": 2 * max_calls}


def test_missing_hypothesis_update_is_inconclusive(isolated_graph):
    """A model cannot silently leave a finished hypothesis as investigating."""
    def decide(_prompt, context):
        if context["phase"] == "batch":
            if context["batch"] > 1:
                return {"action": "finish", "purpose": "Done"}
            return {"action": "investigate", "purpose": "Test", "hypotheses": [
                {"id": "one", "claim": "A possible explanation", "kind": "suspicious"}]}
        return {"action": "finish", "purpose": "No useful action"}

    report = isolated_graph(decide)["report"]
    assert report["hypotheses"][0]["status"] == "inconclusive"
    assert report["hypotheses"][0]["evidence_refs"] == []




def test_failed_baseline_preserves_prior_evidence(isolated_graph, monkeypatch):
    """A failed second baseline query keeps the completed account profile."""
    from graph_investigation_agent_for_aml.agent.nodes import execution

    def execute(_connection, _case, action, _graph):
        if action == "get_transactions":
            raise ValueError("invalid transaction result")
        return {"tool": action, "result": {}}

    monkeypatch.setattr(execution, "execute", execute)
    report = isolated_graph(lambda *_args: None)["report"]
    assert [item["tool"] for item in report["evidence"]] == ["get_account_profile"]
    assert report["events"][-1]["status"] == "failed"
    assert report_exit_code(report) == 1


def test_case_reports_incomplete_hypothesis_even_if_planner_finishes(isolated_graph):
    """A finished planner cannot make a budget-limited worker look complete."""
    decide, contexts = decision_factory(second_batch=False)
    report = isolated_graph(decide, max_hypothesis_tools=1)["report"]
    assert report["planner_stop_reason"] == "agent_finished"
    assert report["stop_reason"] == "hypothesis_incomplete"
    assert report_exit_code(report) == 2
    assert any(context["tool_limit_reached"] and context["hypothesis_tool_calls_remaining"] == 0 for context in contexts)


def test_model_payload_preserves_cited_assessment_and_batch_limit():
    """Provider normalization preserves evidence explanations and configured N."""
    from graph_investigation_agent_for_aml.agent.model_client import (
        normalize_model_payload,
    )

    result = normalize_model_payload({"action": "investigate", "purpose": "Review", "hypotheses": [
        {"id": str(index), "claim": f"Hypothesis {index}", "kind": "suspicious",
         "assessment": "Interpretation based on cited evidence.", "evidence_refs": [0]}
        for index in range(5)]}, max_hypotheses=4)
    assert len(result["hypotheses"]) == 4
    assert result["hypotheses"][0]["assessment"] == "Interpretation based on cited evidence."
    assert result["hypotheses"][0]["evidence_refs"] == [0]


def test_final_allowed_tool_can_answer_the_original_hypothesis(isolated_graph):
    """Keep the planned claim and accept a cited conclusion at the tool limit."""
    decide, _ = decision_factory(second_batch=False)

    def conclude(prompt, context):
        decision = decide(prompt, context)
        if context["phase"] == "hypothesis" and decision["action"] == "finish":
            decision["hypotheses"][0].update(claim="A different explanation", status="supported")
        return decision

    report = isolated_graph(conclude, max_hypothesis_tools=1, max_tools=4)["report"]
    assert [item["claim"] for item in report["hypotheses"]] == ["First explanation", "Alternative explanation"]
    assert {item["status"] for item in report["hypotheses"]} == {"supported"}
    assert report_exit_code(report) == 0
