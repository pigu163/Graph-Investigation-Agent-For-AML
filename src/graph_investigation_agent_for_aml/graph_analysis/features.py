"""Compute local graph features and fan patterns."""

from decimal import Decimal

from .common import (
    MAX_NODES,
    _bounded_int,
    _graph_result,
    _node,
    _require_both_directions,
    _to_graph,
)


def compute_graph_features(graph_data):
    """Return target degrees, transaction counts and per-currency totals."""
    _require_both_directions(graph_data)
    graph, target = _to_graph(graph_data)
    currencies = {}
    for direction, edges in (("in", graph.in_edges(target, keys=True, data=True)),
                             ("out", graph.out_edges(target, keys=True, data=True))):
        for _, _, _, row in edges:
            currency = row["receiving_currency"] if direction == "in" else row["payment_currency"]
            amount = row["amount_received"] if direction == "in" else row["amount_paid"]
            key = (direction, currency)
            currencies[key] = currencies.get(key, Decimal(0)) + Decimal(amount)
    result = {
        "in_transaction_count": graph.in_degree(target),
        "out_transaction_count": graph.out_degree(target),
        "in_neighbor_count": len(set(graph.predecessors(target)) - {target}),
        "out_neighbor_count": len(set(graph.successors(target)) - {target}),
        "mutual_neighbor_count": len((set(graph.predecessors(target)) &
                                      set(graph.successors(target))) - {target}),
        "in_transaction_ids": sorted(key for _, _, key in graph.in_edges(target, keys=True)),
        "out_transaction_ids": sorted(key for _, _, key in graph.out_edges(target, keys=True)),
        "amounts": [{"direction": direction, "currency": currency, "amount": amount}
                    for (direction, currency), amount in sorted(currencies.items())],
    }
    return _graph_result("compute_graph_features", graph_data, result)


def _fan(graph_data, direction, min_counterparties):
    _bounded_int("min_counterparties", min_counterparties, 1, MAX_NODES)
    if graph_data["query"]["direction"] not in ("all", direction):
        raise ValueError(f"graph must include {direction} direction")
    graph, target = _to_graph(graph_data)
    neighbors = set(graph.predecessors(target) if direction == "in" else graph.successors(target)) - {target}
    edges = graph.in_edges(target, keys=True, data=True) if direction == "in" else graph.out_edges(target, keys=True, data=True)
    transactions = [dict(row) for source, destination, _, row in edges if source != destination]
    transactions.sort(key=lambda row: (row["event_time"], row["transaction_id"]))
    tool = "detect_fan_in" if direction == "in" else "detect_fan_out"
    detected = len(neighbors) >= min_counterparties
    return _graph_result(tool, graph_data,
                         {"detected": detected if detected or not graph_data["scope"]["truncated"] else None,
                          "counterparty_count": len(neighbors),
                          "counterparties": [_node(*n) for n in sorted(neighbors)],
                          "transactions": transactions}, min_counterparties=min_counterparties)


def detect_fan_in(graph_data, *, min_counterparties=2):
    """Identify target's distinct external senders in the graph window."""
    return _fan(graph_data, "in", min_counterparties)


def detect_fan_out(graph_data, *, min_counterparties=2):
    """Identify target's distinct external receivers in the graph window."""
    return _fan(graph_data, "out", min_counterparties)
