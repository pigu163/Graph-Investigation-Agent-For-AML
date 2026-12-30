"""An explicit LangGraph loop: decide, execute a bounded tool, then decide again."""
import time
from collections.abc import Callable

from langgraph.graph import END, START, StateGraph

from .agents.investigator import SYSTEM_PROMPT
from .errors import ModelBudgetExceeded
from .nodes import build_plan_node, build_tool_node, report_node
from .state import InvestigationState

__all__ = ["SYSTEM_PROMPT", "ModelBudgetExceeded", "build_graph"]


def build_graph(connection, decide: Callable, *, max_tools=8, timeout_seconds=120, event_sink=None):
    """Build the bounded plan, tool, and report workflow.

    Args:
        connection: PostgreSQL connection used by analytical tools.
        decide: Callable receiving the system prompt and current context.
        max_tools: Maximum number of tool events, from 1 to 20.
        timeout_seconds: Time budget measured from graph construction.

    Returns:
        A compiled LangGraph ready to invoke with an investigation state.

    Raises:
        ValueError: If the tool or time budget is invalid.

    Example:
        >>> graph = build_graph(connection, decide, max_tools=8)  # doctest: +SKIP
        >>> result = graph.invoke({"case": case, "events": [], "evidence": []})  # doctest: +SKIP
    """
    if not 1 <= max_tools <= 20 or timeout_seconds <= 0:
        raise ValueError("Invalid investigation budget")
    deadline = time.monotonic() + timeout_seconds

    # Nodes are functions; edges control their order. The conditional edge is
    # the loop: after each tool, ask the model whether to continue or finish.
    builder = StateGraph(InvestigationState)
    builder.add_node("plan", build_plan_node(decide, deadline, max_tools))
    builder.add_node("tool", build_tool_node(connection, deadline, event_sink))
    builder.add_node("report", report_node)
    builder.add_edge(START, "plan")
    builder.add_conditional_edges("plan", lambda s: "report" if s["next_action"] == "finish" else "tool",
                                  {"tool": "tool", "report": "report"})
    builder.add_edge("tool", "plan")
    builder.add_edge("report", END)
    return builder.compile()
