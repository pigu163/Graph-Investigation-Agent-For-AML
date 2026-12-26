"""An explicit LangGraph loop: decide, execute a bounded tool, then decide again."""
import time
from collections.abc import Callable

from langgraph.graph import END, START, StateGraph

from .agents.investigator import SYSTEM_PROMPT
from .errors import ModelBudgetExceeded
from .nodes import build_plan_node, build_report_node, build_tool_node
from .state import InvestigationState

__all__ = ["SYSTEM_PROMPT", "ModelBudgetExceeded", "build_graph"]


def build_graph(connection, decide: Callable, *, max_tools=8, timeout_seconds=120):
    """Build one graph for one case. `decide` is the model adapter, not a LangChain agent."""
    if not 1 <= max_tools <= 20 or timeout_seconds <= 0:
        raise ValueError("Invalid investigation budget")
    deadline = time.monotonic() + timeout_seconds

    # Nodes are functions; edges control their order. The conditional edge is
    # the loop: after each tool, ask the model whether to continue or finish.
    builder = StateGraph(InvestigationState)
    builder.add_node("plan", build_plan_node(decide, deadline, max_tools))
    builder.add_node("tool", build_tool_node(connection, deadline))
    builder.add_node("report", build_report_node())
    builder.add_edge(START, "plan")
    builder.add_conditional_edges("plan", lambda s: "report" if s["next_action"] == "finish" else "tool",
                                  {"tool": "tool", "report": "report"})
    builder.add_edge("tool", "plan")
    builder.add_edge("report", END)
    return builder.compile()
