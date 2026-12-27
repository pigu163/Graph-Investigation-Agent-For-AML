"""Find reciprocal and rapid pass-through transaction pairs."""

from .common import (
    MAX_RESULTS,
    MAX_STATES,
    _bounded_int,
    _compatibility,
    _graph_result,
    _require_both_directions,
    _time,
    _to_graph,
)


def _pair_results(graph_data, kind, max_delay_seconds, max_results, max_states):
    _bounded_int("max_delay_seconds", max_delay_seconds, 0, 31 * 24 * 3600)
    _bounded_int("max_results", max_results, 1, MAX_RESULTS)
    _bounded_int("max_states", max_states, 1, MAX_STATES)
    _require_both_directions(graph_data)
    graph, target = _to_graph(graph_data)
    incoming = [dict(row) for source, _, _, row in graph.in_edges(target, keys=True, data=True)
                if source != target]
    outgoing = [dict(row) for _, destination, _, row in graph.out_edges(target, keys=True, data=True)
                if destination != target]
    incoming.sort(key=lambda row: (_time(row), row["transaction_id"]))
    outgoing.sort(key=lambda row: (_time(row), row["transaction_id"]))
    results = []
    states = 0
    truncated = False
    for first in incoming:
        for second in outgoing:
            states += 1
            if states > max_states:
                truncated = True
                break
            seconds = (_time(second) - _time(first)).total_seconds()
            if kind == "detect_reciprocal_flows":
                if (first["source_bank"], first["source_account"]) != (second["destination_bank"], second["destination_account"]):
                    continue
                if abs(seconds) > max_delay_seconds:
                    continue
            elif seconds < 0 or seconds > max_delay_seconds:
                continue
            if len(results) == max_results:
                truncated = True
                break
            results.append({"incoming": first, "outgoing": second,
                            "time_difference_seconds": seconds,
                            "equal_timestamp_order_unknown": seconds == 0,
                            "amount_comparison": _compatibility(first, second)})
        if truncated:
            break
    return _graph_result(kind, graph_data, results, search_truncated=truncated,
                         max_delay_seconds=max_delay_seconds, max_results=max_results,
                         max_states=max_states, examined_pairs=min(states, max_states))


def detect_reciprocal_flows(graph_data, *, max_delay_seconds=86400,
                            max_results=100, max_states=10000):
    """Find opposite-direction transaction pairs with the same counterparty."""
    return _pair_results(graph_data, "detect_reciprocal_flows", max_delay_seconds,
                         max_results, max_states)


def detect_rapid_pass_through(graph_data, *, max_delay_seconds=3600,
                              max_results=100, max_states=10000):
    """Find incoming/outgoing pairs; matching is an indicator, not attribution."""
    return _pair_results(graph_data, "detect_rapid_pass_through", max_delay_seconds,
                         max_results, max_states)
