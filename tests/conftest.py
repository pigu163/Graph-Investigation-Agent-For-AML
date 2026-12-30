"""Shared isolated graph fixtures for batch investigation tests."""

from contextlib import contextmanager
from threading import Lock

import pytest

from graph_investigation_agent_for_aml.agent import graph, snapshot
from graph_investigation_agent_for_aml.agent.nodes import execution, hypothesis


class Connection:
    """Minimal connection used while the analytical tools are stubbed."""

    def transaction(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def execute(self, _query):
        return None


@pytest.fixture
def isolated_graph(monkeypatch):
    """Replace storage with isolated connections and deterministic results."""
    @contextmanager
    def worker_connection(_connection, _snapshot, *, deadline):
        yield Connection()

    def execute(_connection, _case, action, _graph):
        if action == "expand_transaction_graph":
            result = {"nodes": [], "transactions": []}
        elif action == "detect_fan_in":
            result = {"detected": False}
        else:
            result = {}
        return {"tool": action, "result": result}

    monkeypatch.setattr(snapshot, "export_snapshot", lambda _connection: "snapshot")
    monkeypatch.setattr(snapshot, "worker_connection", worker_connection)
    monkeypatch.setattr(execution, "execute", execute)
    monkeypatch.setattr(hypothesis, "execute", execute)
    return lambda decide, **kwargs: graph.build_graph(Connection(), decide, **kwargs).invoke(
        {"case": {}, "evidence": [], "events": []}, {"recursion_limit": 30})


def decision_factory(*, barrier=None, second_batch=True):
    """Create a scripted planner that records every private worker context."""
    contexts, lock = [], Lock()

    def decide(_prompt, context):
        if context["phase"] == "batch":
            batch = context["batch"]
            if batch == 1:
                claims = ["First explanation", "Alternative explanation"]
            elif batch == 2 and second_batch:
                assert len(context["completed_hypotheses"]) == 2
                claims = ["Follow-up explanation"]
            else:
                return {"action": "finish", "purpose": "No new questions", "hypotheses": []}
            return {"action": "investigate", "purpose": "Explore explanations", "hypotheses": [
                {"id": str(index), "claim": claim, "kind": "benign" if index else "suspicious"}
                for index, claim in enumerate(claims)]}
        with lock:
            contexts.append(context)
        if barrier and context["hypothesis"]["id"] in {"b1-h1", "b1-h2"} and not context["events"]:
            barrier.wait(timeout=5)
        available = context["available_actions"]
        action = next((name for name in ("expand_transaction_graph", "detect_fan_in") if name in available), "finish")
        item = dict(context["hypothesis"])
        item["status"] = "inconclusive" if action == "finish" else "investigating"
        if context["events"]:
            item["evidence_refs"] = [len(context["evidence"]) - 1]
        return {"action": action, "purpose": "Check one question", "hypotheses": [item]}

    return decide, contexts
