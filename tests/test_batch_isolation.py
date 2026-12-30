"""Concurrency and evidence isolation checks for hypothesis workers."""

from threading import Lock
from time import sleep

from conftest import decision_factory

from graph_investigation_agent_for_aml.agent.cli import report_exit_code


def test_concurrency_limit_applies_to_worker_fanout(isolated_graph):
    """A three-hypothesis batch never runs more than two workers at once."""
    active, maximum = 0, 0
    lock = Lock()

    def decide(_prompt, context):
        nonlocal active, maximum
        if context["phase"] == "batch":
            if context["batch"] > 1:
                return {"action": "finish", "purpose": "Done"}
            return {"action": "investigate", "purpose": "Review", "hypotheses": [
                {"id": str(index), "claim": f"Explanation {index}", "kind": "suspicious"}
                for index in range(3)]}
        with lock:
            active += 1
            maximum = max(maximum, active)
        sleep(0.03)
        with lock:
            active -= 1
        return {"action": "finish", "purpose": "No tools needed"}

    report = isolated_graph(decide, max_concurrency=2)["report"]
    assert len(report["hypotheses"]) == 3
    assert maximum == 2


def test_invalid_worker_references_are_not_promoted(isolated_graph):
    """A model cannot support a hypothesis with another worker's evidence index."""
    def decide(_prompt, context):
        if context["phase"] == "batch":
            if context["batch"] > 1:
                return {"action": "finish", "purpose": "Done"}
            return {"action": "investigate", "purpose": "Review", "hypotheses": [
                {"id": "a", "claim": "Explanation A", "kind": "suspicious"},
                {"id": "b", "claim": "Explanation B", "kind": "benign"}]}
        item = dict(context["hypothesis"])
        item.update(status="supported", evidence_refs=[99])
        return {"action": "finish", "purpose": "Review complete", "hypotheses": [item]}

    report = isolated_graph(decide)["report"]
    assert all(item["status"] == "inconclusive" and item["evidence_refs"] == [] for item in report["hypotheses"])


def test_one_model_failure_does_not_cancel_other_hypothesis(isolated_graph):
    """A failing worker leaves the other worker's completed evidence available."""
    scripted, _ = decision_factory(second_batch=False)

    def decide(prompt, context):
        if context.get("hypothesis", {}).get("id") == "b1-h1":
            raise ValueError("invalid model output")
        return scripted(prompt, context)

    report = isolated_graph(decide)["report"]
    outcomes = {item["hypothesis_id"]: item for batch in report["batches"] for item in batch["hypotheses"]}
    assert outcomes["b1-h1"]["stop_reason"] == "model_error: ValueError"
    assert outcomes["b1-h2"]["stop_reason"] == "agent_finished"
    assert outcomes["b1-h2"]["tool_output_refs"]
    assert report_exit_code(report) == 1


def test_workers_do_not_share_mutable_baseline(isolated_graph):
    """Even accidental nested mutations in one worker cannot reach a sibling."""
    from threading import Event

    changed = Event()

    def decide(_prompt, context):
        if context["phase"] == "batch":
            if context["batch"] > 1:
                return {"action": "finish", "purpose": "Done"}
            return {"action": "investigate", "purpose": "Review", "hypotheses": [
                {"id": "a", "claim": "A", "kind": "suspicious"},
                {"id": "b", "claim": "B", "kind": "benign"}]}
        if context["hypothesis"]["id"] == "b1-h1":
            context["case"]["contamination"] = True
            context["evidence"][0]["result"]["contamination"] = True
            changed.set()
        else:
            assert changed.wait(5)
            assert "contamination" not in context["case"]
            assert "contamination" not in context["evidence"][0]["result"]
        return {"action": "finish", "purpose": "No tools needed"}

    report = isolated_graph(decide)["report"]
    assert "contamination" not in report["case"]
    assert "contamination" not in report["evidence"][0]["result"]


def test_unexpected_worker_error_preserves_prior_evidence(isolated_graph):
    """A worker crash keeps its earlier result and does not cancel its sibling."""
    scripted, _ = decision_factory(second_batch=False)

    def decide(prompt, context):
        if context.get("hypothesis", {}).get("id") == "b1-h1" and context["events"]:
            raise RuntimeError("unexpected failure")
        return scripted(prompt, context)

    report = isolated_graph(decide)["report"]
    outcomes = {item["hypothesis_id"]: item for batch in report["batches"] for item in batch["hypotheses"]}
    assert outcomes["b1-h1"]["stop_reason"] == "tool_error: RuntimeError"
    assert outcomes["b1-h1"]["tool_output_refs"]
    assert outcomes["b1-h2"]["stop_reason"] == "agent_finished"
    assert any(event["action"] == "worker_failure" and event["hypothesis_id"] == "b1-h1" for event in report["events"])
    assert report_exit_code(report) == 1


def test_no_proposals_do_not_create_placeholder_hypotheses(isolated_graph):
    """A planner that stops immediately cannot produce fabricated hypotheses."""
    def finish(_prompt, _context):
        return {"action": "finish", "purpose": "No justified hypotheses"}

    report = isolated_graph(finish)["report"]
    assert report["hypotheses"] == []
    assert report["batches"] == []
    assert report["conclusion"] == "insufficient_data"


def test_batch_model_type_error_yields_partial_report(isolated_graph):
    """Malformed planner output retains the completed baseline."""
    def broken(_prompt, _context):
        raise TypeError("model returned a non-object")

    report = isolated_graph(broken)["report"]
    assert report["stop_reason"] == "model_error: TypeError"
    assert [item["tool"] for item in report["evidence"]] == ["get_account_profile", "get_transactions"]
    assert report["hypotheses"] == []
    assert report_exit_code(report) == 1


def test_configured_batch_size_limits_proposals(isolated_graph):
    """The planner accepts a configurable maximum rather than a fixed batch size."""
    def decide(_prompt, context):
        if context["phase"] == "batch":
            if context["batch"] > 1:
                return {"action": "finish", "purpose": "Done"}
            return {"action": "investigate", "purpose": "Review", "hypotheses": [
                {"id": str(index), "claim": f"Explanation {index}", "kind": "suspicious"}
                for index in range(5)]}
        return {"action": "finish", "purpose": "No tools needed"}

    report = isolated_graph(decide, max_hypotheses=4)["report"]
    assert len(report["hypotheses"]) == 4
    assert len(report["batches"][0]["hypotheses"]) == 4


def test_assessment_requires_valid_evidence_references(isolated_graph):
    """Unsupported model explanations cannot survive reference validation."""
    def decide(_prompt, context):
        if context["phase"] == "batch":
            if context["batch"] > 1:
                return {"action": "finish", "purpose": "Done"}
            return {"action": "investigate", "purpose": "Review", "hypotheses": [
                {"id": "a", "claim": "Explanation A", "kind": "suspicious"},
                {"id": "b", "claim": "Explanation B", "kind": "benign"}]}
        item = dict(context["hypothesis"])
        refs = [0] if item["id"] == "b1-h1" else [99]
        item.update(status="supported", evidence_refs=refs, assessment="Interpretation of the cited evidence.")
        return {"action": "finish", "purpose": "Review complete", "hypotheses": [item]}

    hypotheses = isolated_graph(decide)["report"]["hypotheses"]
    assert hypotheses[0]["assessment"] == "Interpretation of the cited evidence."
    assert hypotheses[1]["assessment"] == ""
    assert hypotheses[1]["status"] == "inconclusive"
