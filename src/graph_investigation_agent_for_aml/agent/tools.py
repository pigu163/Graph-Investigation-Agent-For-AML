"""Scope the existing analytical functions to the current case."""
from datetime import datetime

from graph_investigation_agent_for_aml import graph_investigation as graph_tools
from graph_investigation_agent_for_aml import investigation as queries

QUERY_ACTIONS = {
    "get_account_profile": queries.get_account_profile,
    "get_transactions": queries.get_transactions,
    "get_counterparties": queries.get_counterparties,
    "compare_account_history": queries.compare_account_history,
}

GRAPH_ACTIONS = ("detect_fan_in", "detect_fan_out", "detect_reciprocal_flows",
                 "detect_rapid_pass_through", "detect_cycles", "trace_fund_flow", "compute_graph_features")
ACTIONS = (*QUERY_ACTIONS, "expand_transaction_graph", *GRAPH_ACTIONS)


def execute(connection, case, action, graph_data):
    """Run a registered analytical tool within the case scope.

    Args:
        connection: PostgreSQL connection for transaction queries.
        case: Dataset, account, time window, and optional as_of cutoff.
        action: Name of an action in ACTIONS.
        graph_data: Previously expanded graph, required by graph actions.

    Returns:
        The selected tool's structured evidence dictionary.

    Example:
        >>> evidence = execute(connection, case, "get_transactions", None)  # doctest: +SKIP
    """
    if action in GRAPH_ACTIONS:
        return getattr(graph_tools, action)(graph_data)
    args = (connection, case["dataset"], case["bank"], case["account"],
            datetime.fromisoformat(case["start"]), datetime.fromisoformat(case["end"]))
    as_of = datetime.fromisoformat(case["as_of"]) if case.get("as_of") else None
    if action == "expand_transaction_graph":
        # Use the same database snapshot as the account baseline.
        return graph_tools.expand_transaction_graph(*args, hops=2, max_nodes=200, max_edges=500, as_of=as_of)
    return QUERY_ACTIONS[action](*args, as_of=as_of)
