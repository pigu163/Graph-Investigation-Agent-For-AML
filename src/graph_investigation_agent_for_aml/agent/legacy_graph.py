"""Fixed-pipeline comparison retains the original sequential graph."""

import time

from langgraph.graph import END, START, StateGraph

from .nodes import build_plan_node, build_tool_node, report_node
from .state import InvestigationState


def build_legacy_graph(connection, decide, *, max_tools, timeout_seconds):
    """Build the existing sequential workflow for the fixed baseline.

    Args:
        connection: Read-only database connection for tools.
        decide: Fixed action selector.
        max_tools: Tool-call budget.
        timeout_seconds: Time budget.

    Returns:
        Compiled sequential comparison graph.
    """
    deadline = time.monotonic() + timeout_seconds
    graph = StateGraph(InvestigationState)
    graph.add_node("plan", build_plan_node(decide, deadline, max_tools))
    graph.add_node("tool", build_tool_node(connection, deadline))
    graph.add_node("report", report_node)
    graph.add_edge(START, "plan")
    graph.add_conditional_edges("plan", lambda s: "report" if s["next_action"] == "finish" else "tool")
    graph.add_edge("tool", "plan")
    graph.add_edge("report", END)
    return graph.compile()
