"""The deterministic analytical tool execution node."""

import time
from datetime import UTC, datetime

from ..report import build_report
from ..tools import execute


def build_tool_node(connection, deadline: float):
    """Create the node that executes the selected analytical tool.

    Args:
        connection: PostgreSQL connection used by tools.
        deadline: Absolute deadline from time.monotonic().

    Returns:
        A node callable that records the event and any tool evidence.

    Example:
        >>> node = build_tool_node(connection, deadline)  # doctest: +SKIP
    """
    def run_tool(state):
        action = state["next_action"]
        event = {"action": action, "purpose": state.get("purpose", ""),
                 "time": datetime.now(UTC).isoformat()}
        evidence = list(state.get("evidence", []))
        graph_data = state.get("graph_data")
        try:
            with connection.transaction():
                remaining_ms = max(1, min(15000, int((deadline - time.monotonic()) * 1000)))
                connection.execute(f"SET LOCAL statement_timeout = '{remaining_ms}ms'")
                result = execute(connection, state["case"], action, graph_data)
            event["status"] = "completed"
            evidence.append(result)
            if action == "expand_transaction_graph":
                graph_data = result
        except Exception as exc:  # noqa: BLE001 - keep partial evidence for analyst review.
            event.update(status="failed", error=type(exc).__name__)
        update = {"events": state.get("events", []) + [event], "evidence": evidence, "graph_data": graph_data}
        # Keep deterministic summaries in the final report, out of the planner's hypothesis updates.
        if state.get("hypotheses"):
            report = build_report({**state, **update, "stop_reason": "in_progress"})
            update["hypotheses"] = report["hypotheses"]
        return update

    return run_tool
