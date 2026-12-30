"""An isolated LangGraph investigation for one hypothesis."""

import time
from datetime import UTC, datetime
from typing import TypedDict

from langgraph.graph import END, START, StateGraph
from psycopg import Error as DatabaseError
from psycopg.errors import QueryCanceled

from ..agents.batch import WORKER_PROMPT
from ..errors import ModelBudgetExceeded
from ..models import ModelDecision
from ..report import build_report
from ..tools import ACTIONS, GRAPH_ACTIONS, execute


class HypothesisState(TypedDict, total=False):
    """Private inputs and working evidence for a single hypothesis."""

    case: dict
    hypothesis: dict
    evidence: list[dict]
    events: list[dict]
    graph_data: dict | None
    next_action: str
    purpose: str
    stop_reason: str


def build_hypothesis_graph(connection, decide, budget, max_tools, batch, event_sink=None):
    """Build the private plan/tool loop for a hypothesis.

    Args:
        connection: Worker-local connection using the shared case snapshot.
        decide: Model adapter called with this hypothesis's context only.
        budget: Shared case-wide tool and time budget.
        max_tools: Maximum attempted tools for this hypothesis.
        batch: One-based batch index for report and progress events.
        event_sink: Optional callback receiving completed or failed events.

    Returns:
        A compiled graph for one hypothesis.
    """
    def plan(state):
        events = state["events"]
        limit = budget.stop_reason()
        if limit == "time_budget_exhausted":
            return {"next_action": "finish", "stop_reason": limit}
        exhausted = len(events) >= max_tools or limit == "tool_budget_exhausted"
        completed = {event["action"] for event in events}
        available = [name for name in ACTIONS if name not in completed
                     and name not in {"get_account_profile", "get_transactions"}
                     and (name not in GRAPH_ACTIONS or state.get("graph_data") is not None)]
        available = ([] if exhausted else available) + ["finish"]
        context = {"phase": "hypothesis", "case": state["case"], "hypothesis": state["hypothesis"],
                   "hypotheses": [state["hypothesis"]], "evidence": state["evidence"],
                   "events": events, "available_actions": available,
                   "hypothesis_tool_calls_remaining": max(0, max_tools - len(events)),
                   "case_tool_calls_remaining": budget.remaining_tools(), "tool_limit_reached": exhausted,
                   "remaining_seconds": budget.remaining_seconds()}
        try:
            decision = ModelDecision.model_validate(decide(WORKER_PROMPT, context))
        except (ModelBudgetExceeded, OSError, ValueError, TypeError) as exc:
            reason = "model_budget_exhausted" if isinstance(exc, ModelBudgetExceeded) else f"model_error: {type(exc).__name__}"
            return {"next_action": "finish", "stop_reason": reason}
        if time.monotonic() >= budget.deadline:
            return {"next_action": "finish", "stop_reason": "time_budget_exhausted"}
        if decision.action not in available:
            return {"next_action": "finish", "stop_reason": "model_error: invalid action"}
        hypothesis = state["hypothesis"]
        for update in decision.hypotheses:
            if update.id == hypothesis["id"]:
                hypothesis = {**hypothesis, **update.model_dump(include={"status", "evidence_refs", "assessment"})}
                break
        if decision.action == "finish":
            if hypothesis["status"] in {"proposed", "investigating"}:
                hypothesis = {**hypothesis, "status": "inconclusive"}
            reason = "agent_finished"
            if exhausted:
                checked = build_report({**state, "hypotheses": [hypothesis], "stop_reason": reason})
                if checked["hypotheses"][0]["status"] == "inconclusive":
                    reason = limit or "hypothesis_tool_budget_exhausted"
            return {"hypothesis": hypothesis, "next_action": "finish", "stop_reason": reason}
        return {"hypothesis": hypothesis, "next_action": decision.action, "purpose": decision.purpose}

    def run_tool(state):
        reason = budget.reserve_tool()
        if reason:
            return {"next_action": "finish", "stop_reason": reason}
        event = {"action": state["next_action"], "purpose": state["purpose"],
                 "time": datetime.now(UTC).isoformat(), "batch": batch,
                 "hypothesis_id": state["hypothesis"]["id"]}
        remaining_ms = max(1, min(15000, int(budget.remaining_seconds() * 1000)))
        try:
            with connection.transaction():
                connection.execute(f"SET LOCAL statement_timeout = '{remaining_ms}ms'")
                result = execute(connection, state["case"], state["next_action"], state.get("graph_data"))
        except (DatabaseError, ValueError, TypeError, KeyError) as exc:
            error = "statement_timeout" if isinstance(exc, QueryCanceled) else type(exc).__name__
            event.update(status="failed", error=error)
            if event_sink:
                event_sink(event)
            return {"events": [*state["events"], event], "next_action": "finish", "stop_reason": f"tool_error: {error}"}
        event["status"] = "completed"
        if event_sink:
            event_sink(event)
        update = {"events": [*state["events"], event], "evidence": [*state["evidence"], result]}
        if state["next_action"] == "expand_transaction_graph":
            update["graph_data"] = result
        return update

    def route(state):
        return "finish" if state.get("next_action") == "finish" else "plan"

    graph = StateGraph(HypothesisState)
    graph.add_node("plan", plan)
    graph.add_node("tool", run_tool)
    graph.add_edge(START, "plan")
    graph.add_conditional_edges("plan", lambda state: state["next_action"], {"finish": END, **{name: "tool" for name in ACTIONS}})
    graph.add_conditional_edges("tool", route, {"finish": END, "plan": "plan"})
    return graph.compile()


def hypothesis_result(state, batch):
    """Validate one worker's output before exposing it to the parent graph.

    Args:
        state: Completed private worker state.
        batch: One-based batch number.

    Returns:
        The hypothesis, its validated local report, and its stop reason.
    """
    report = build_report({**state, "hypotheses": [state["hypothesis"]]})
    return {"batch": batch, "hypothesis_id": state["hypothesis"]["id"],
            "report": report, "stop_reason": state["stop_reason"]}
