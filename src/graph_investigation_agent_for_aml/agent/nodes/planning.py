"""The bounded planning node that asks the Agent for the next investigation step."""

import time
from collections.abc import Callable

from ..agents.investigator import SYSTEM_PROMPT, merge_hypotheses
from ..errors import ModelBudgetExceeded
from ..models import ModelDecision
from ..tools import ACTIONS, GRAPH_ACTIONS


def build_plan_node(decide: Callable, deadline: float, max_tools: int):
    """Create the node that chooses the next investigation action.

    Args:
        decide: Callable receiving a prompt and evidence context.
        deadline: Absolute deadline from time.monotonic().
        max_tools: Maximum number of recorded tool events.

    Returns:
        A node callable that returns a partial state update.

    Example:
        >>> node = build_plan_node(decide, deadline, max_tools=8)  # doctest: +SKIP
    """
    def plan(state):
        events = state.get("events", [])
        if len(events) >= max_tools:
            return {"next_action": "finish", "stop_reason": "tool_budget_exhausted"}
        if time.monotonic() >= deadline:
            return {"next_action": "finish", "stop_reason": "time_budget_exhausted"}
        completed = {event["action"] for event in events}
        available = [action for action in ACTIONS if action not in completed
                     and (action not in GRAPH_ACTIONS or state.get("graph_data") is not None)]
        available.append("finish")
        # A baseline is required before an Agent can interpret local patterns.
        for baseline in ("get_account_profile", "get_transactions"):
            if baseline not in completed:
                return {"next_action": baseline, "purpose": "Establish the account baseline."}
        context = {
            "case": state["case"],
            "evidence": state.get("evidence", []),
            "events": events,
            "hypotheses": state.get("hypotheses", []),
            "available_actions": available,
            "remaining_seconds": max(0.001, deadline - time.monotonic()),
        }
        try:
            decision = ModelDecision.model_validate(decide(SYSTEM_PROMPT, context))
        except (ModelBudgetExceeded, OSError, ValueError) as exc:
            # Finish through the report node with the evidence already collected.
            reason = (
                "model_budget_exhausted" if isinstance(exc, ModelBudgetExceeded)
                else f"model_error: {type(exc).__name__}"
            )
            return {"next_action": "finish", "stop_reason": reason}
        if decision.action not in available:
            return {"next_action": "finish", "stop_reason": "model_error: invalid action"}
        if time.monotonic() >= deadline:
            return {"next_action": "finish", "stop_reason": "time_budget_exhausted"}
        update = {}
        if decision.hypotheses:
            update["hypotheses"] = merge_hypotheses(state.get("hypotheses", []), decision.hypotheses)
        if decision.action == "finish":
            return {**update, "next_action": "finish", "stop_reason": "agent_finished"}
        return {**update, "next_action": decision.action, "purpose": decision.purpose,
                "next_question": decision.purpose, "decision": decision.model_dump()}

    return plan
