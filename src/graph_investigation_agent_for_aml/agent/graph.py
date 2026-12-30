"""Batch-level LangGraph orchestration with isolated hypothesis workers."""

import operator
from copy import deepcopy
from datetime import UTC, datetime
from typing import Annotated, TypedDict

from langgraph.graph import END, START, StateGraph
from langgraph.types import Send
from psycopg import Error as DatabaseError
from psycopg.errors import ConnectionTimeout, QueryCanceled

from . import snapshot
from .agents.batch import BATCH_PROMPT
from .agents.investigator import SYSTEM_PROMPT
from .budget import InvestigationBudget
from .errors import ModelBudgetExceeded
from .models import ModelDecision
from .nodes import build_tool_node
from .nodes.batch_report import merge_reports
from .nodes.hypothesis import build_hypothesis_graph, hypothesis_result
from .state import InvestigationState

__all__ = ["SYSTEM_PROMPT", "ModelBudgetExceeded", "build_graph"]


class BatchState(InvestigationState, total=False):
    """Case state plus completed, independently evaluated hypothesis runs."""

    batch_index: int
    pending: list[dict]
    snapshot_id: str
    worker_results: Annotated[list[dict], operator.add]


class WorkerInput(TypedDict):
    """Inputs sent to one worker; no other current-batch state is included."""

    case: dict
    evidence: list[dict]
    hypothesis: dict
    snapshot_id: str
    batch: int
    ordinal: int


def build_graph(connection, decide, *, max_tools=15, timeout_seconds=120, event_sink=None,
                max_batches=3, max_hypotheses=3, max_hypothesis_tools=3, max_concurrency=2):
    """Build the bounded batch and isolated hypothesis investigation graph.

    Args:
        connection: Open read-only repeatable-read PostgreSQL connection.
        decide: Model adapter for batch planning and hypothesis decisions.
        max_tools: Maximum analytical tool attempts across the case.
        timeout_seconds: Time allowed to start investigation work.
        event_sink: Optional callback for tool progress events.
        max_batches: Maximum number of hypothesis batches.
        max_hypotheses: Maximum hypotheses proposed per batch.
        max_hypothesis_tools: Maximum tool attempts for one hypothesis.
        max_concurrency: Maximum parallel hypothesis workers.

    Returns:
        Compiled LangGraph with a bounded worker concurrency.
    """
    if not (1 <= max_tools <= 100 and 1 <= max_batches <= 10 and 1 <= max_hypotheses <= 10
            and 1 <= max_hypothesis_tools <= 20 and 1 <= max_concurrency <= 10 and timeout_seconds > 0):
        raise ValueError("Invalid investigation budget")
    budget = InvestigationBudget(max_tools, timeout_seconds)
    tool_node = build_tool_node(connection, budget.deadline, event_sink)

    def baseline(state):
        evidence, events = [], []
        for action in ("get_account_profile", "get_transactions"):
            reason = budget.reserve_tool()
            if reason:
                return {"evidence": evidence, "events": events, "stop_reason": reason}
            try:
                output = tool_node({"case": state["case"], "next_action": action,
                                    "purpose": "Establish the account baseline.", "evidence": evidence, "events": events})
            except (DatabaseError, ValueError, TypeError, KeyError) as exc:
                event = {"action": action, "purpose": "Establish the account baseline.", "status": "failed",
                         "error": type(exc).__name__, "time": datetime.now(UTC).isoformat()}
                if event_sink:
                    event_sink(event)
                return {"evidence": evidence, "events": [*events, event], "stop_reason": "tool_error: baseline"}
            events.extend(output["events"])
            evidence.extend(output.get("evidence", []))
            if output["events"][-1]["status"] == "failed":
                return {"evidence": evidence, "events": events, "stop_reason": "tool_error: baseline"}
        return {"evidence": evidence, "events": events, "snapshot_id": snapshot.export_snapshot(connection),
                "batch_index": 0}

    def plan_batch(state):
        reason = budget.stop_reason()
        if reason and not (reason == "tool_budget_exhausted" and state.get("worker_results")):
            return {"pending": [], "stop_reason": reason}
        completed, prior_evidence = [], list(state.get("evidence", []))
        for item in state.get("worker_results", []):
            report = item["report"]
            completed.extend({key: value for key, value in hypothesis.items()
                              if key not in {"evidence_refs", "evidence_index"}}
                             for hypothesis in report["hypotheses"])
            invalid = {error["tool"] for error in report["validation_errors"]}
            prior_evidence.extend({**entry, "batch": item["batch"], "hypothesis_id": item["hypothesis_id"]}
                                  for entry in report["evidence"][len(state["evidence"]):] if entry["tool"] not in invalid)
        context = {"phase": "batch", "case": state["case"], "evidence": prior_evidence,
                   "completed_hypotheses": completed, "previous_hypotheses_are_model_interpretations": True,
                   "batch": state["batch_index"] + 1,
                   "max_hypotheses": max_hypotheses, "available_actions": ["investigate", "finish"],
                   "case_tool_calls_remaining": budget.remaining_tools(), "max_batches": max_batches,
                   "remaining_seconds": budget.remaining_seconds()}
        try:
            decision = ModelDecision.model_validate(decide(BATCH_PROMPT, context))
        except (ModelBudgetExceeded, OSError, ValueError, TypeError) as exc:
            reason = "model_budget_exhausted" if isinstance(exc, ModelBudgetExceeded) else f"model_error: {type(exc).__name__}"
            return {"pending": [], "stop_reason": reason}
        if budget.remaining_seconds() <= 0.001:
            return {"pending": [], "stop_reason": "time_budget_exhausted"}
        if decision.action not in {"investigate", "finish"}:
            return {"pending": [], "stop_reason": "model_error: invalid batch action"}
        if decision.action == "finish":
            return {"pending": [], "stop_reason": "agent_finished"}
        if reason:
            return {"pending": [], "stop_reason": reason}
        seen = {item.get("claim", "").strip().casefold() for item in completed}
        proposed = []
        for item in decision.hypotheses:
            hypothesis = item.model_dump()
            claim = hypothesis["claim"].strip().casefold()
            if claim in seen:
                continue
            seen.add(claim)
            hypothesis["id"] = f"b{state['batch_index'] + 1}-h{len(proposed) + 1}"
            hypothesis["status"], hypothesis["evidence_refs"], hypothesis["assessment"] = "proposed", [], ""
            proposed.append(hypothesis)
            if len(proposed) >= max_hypotheses:
                break
        return {"pending": proposed, "stop_reason": "" if proposed else "agent_finished"}

    def dispatch(state):
        if not state.get("pending"):
            return "report"
        return [Send("investigate", {"case": state["case"], "evidence": state["evidence"],
                                      "hypothesis": hypothesis, "snapshot_id": state["snapshot_id"],
                                      "batch": state["batch_index"] + 1, "ordinal": index})
                for index, hypothesis in enumerate(state["pending"])]

    def investigate(item: WorkerInput):
        state = {"case": deepcopy(item["case"]), "hypothesis": deepcopy(item["hypothesis"]),
                 "evidence": deepcopy(item["evidence"]), "events": [], "graph_data": None}
        try:
            with snapshot.worker_connection(connection, item["snapshot_id"], deadline=budget.deadline) as worker:
                graph = build_hypothesis_graph(worker, decide, budget, max_hypothesis_tools, item["batch"], event_sink)
                # Keep the latest state so an unexpected worker failure preserves earlier evidence.
                for current in graph.stream(state, {"recursion_limit": 2 * max_hypothesis_tools + 5}, stream_mode="values"):
                    state = current
        except (TimeoutError, ConnectionTimeout, QueryCanceled):
            state.update(stop_reason="time_budget_exhausted")
        except Exception as exc:  # noqa: BLE001 - isolate each worker and keep completed sibling investigations
            event = {"action": "worker_failure", "status": "failed", "error": type(exc).__name__,
                     "batch": item["batch"], "hypothesis_id": item["hypothesis"]["id"],
                     "time": datetime.now(UTC).isoformat(), "purpose": ""}
            state.update(stop_reason=f"tool_error: {type(exc).__name__}", events=[*state["events"], event])
        result = hypothesis_result(state, item["batch"])
        result["ordinal"] = item["ordinal"]
        return {"worker_results": [result]}

    def collect(state):
        batch = state["batch_index"] + 1
        return {"batch_index": batch, "stop_reason": "batch_budget_exhausted" if batch >= max_batches else ""}

    def report(state):
        return {"report": merge_reports(state)}

    graph = StateGraph(BatchState)
    graph.add_node("baseline", baseline)
    graph.add_node("plan_batch", plan_batch)
    graph.add_node("investigate", investigate)
    graph.add_node("collect", collect)
    graph.add_node("report", report)
    graph.add_edge(START, "baseline")
    graph.add_conditional_edges("baseline", lambda state: "report" if state.get("stop_reason") else "plan_batch")
    graph.add_conditional_edges("plan_batch", dispatch, ["investigate", "report"])
    graph.add_edge("investigate", "collect")
    graph.add_conditional_edges("collect", lambda state: "report" if state.get("stop_reason") else "plan_batch")
    graph.add_edge("report", END)
    return graph.compile().with_config({"max_concurrency": max_concurrency})
