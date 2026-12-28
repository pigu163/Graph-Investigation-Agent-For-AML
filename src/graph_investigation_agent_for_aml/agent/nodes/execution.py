"""The deterministic analytical tool execution node."""

import time
from datetime import UTC, datetime

from psycopg.errors import QueryCanceled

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
        graph_data = state.get("graph_data")
        try:
            with connection.transaction():
                remaining_ms = max(1, min(15000, int((deadline - time.monotonic()) * 1000)))
                connection.execute(f"SET LOCAL statement_timeout = '{remaining_ms}ms'")
                result = execute(connection, state["case"], action, graph_data)
        except QueryCanceled:
            # The transaction has rolled back; keep prior evidence and let the report explain the timeout.
            event.update(status="failed", error="statement_timeout")
            return {"events": [event]}
        event["status"] = "completed"
        update = {"events": [event], "evidence": [result]}
        if action == "expand_transaction_graph":
            update["graph_data"] = result
        # Reducers run after this node returns. Validate against the full evidence now.
        if state.get("hypotheses"):
            report = build_report({
                **state, "stop_reason": "in_progress",
                "events": state.get("events", []) + [event],
                "evidence": state.get("evidence", []) + [result],
            })
            update["hypotheses"] = report["hypotheses"]
        return update

    return run_tool
