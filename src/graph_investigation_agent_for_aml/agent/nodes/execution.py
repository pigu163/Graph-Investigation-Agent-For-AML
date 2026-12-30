"""The deterministic analytical tool execution node."""

import time
from datetime import UTC, datetime

from psycopg.errors import QueryCanceled

from ..report import build_report
from ..tools import execute


def build_tool_node(connection, deadline: float, event_sink=None):
    """Create a node that executes one tool and records its evidence."""

    def run_tool(state):
        action = state["next_action"]
        event = {"action": action, "purpose": state.get("purpose", ""),
                 "time": datetime.now(UTC).isoformat()}
        remaining_ms = max(1, min(15000, int((deadline - time.monotonic()) * 1000)))
        try:
            with connection.transaction():
                connection.execute(f"SET LOCAL statement_timeout = '{remaining_ms}ms'")
                result = execute(connection, state["case"], action, state.get("graph_data"))
        except QueryCanceled:
            # The transaction has rolled back; keep prior evidence and let the report explain the timeout.
            failed = {**event, "status": "failed", "error": "statement_timeout"}
            if event_sink:
                event_sink(failed)
            return {"events": [failed]}
        event["status"] = "completed"
        if event_sink:
            event_sink(event)
        update = {"events": [event], "evidence": [result]}
        if action == "expand_transaction_graph":
            update["graph_data"] = result
        # Reducers run after this node returns. Validate against the full evidence now.
        if state.get("hypotheses"):
            update["hypotheses"] = build_report({
                **state, "stop_reason": "in_progress",
                "events": state.get("events", []) + [event],
                "evidence": state.get("evidence", []) + [result],
            })["hypotheses"]
        return update

    return run_tool
