"""Search bounded transaction paths and assess their timing."""

from datetime import timedelta
from itertools import pairwise

from .common import (
    MAX_HOPS,
    MAX_RESULTS,
    MAX_STATES,
    _bounded_int,
    _compatibility,
    _graph_result,
    _time,
    _to_graph,
)


def _walk(graph_data, *, cycle, max_hops, max_gap_seconds, max_results, max_states):
    _bounded_int("max_hops", max_hops, 2, MAX_HOPS)
    _bounded_int("max_gap_seconds", max_gap_seconds, 0, 31 * 24 * 3600)
    _bounded_int("max_results", max_results, 1, MAX_RESULTS)
    _bounded_int("max_states", max_states, 1, MAX_STATES)
    if graph_data["query"]["direction"] == "in":
        raise ValueError("graph must include outgoing direction")
    graph, target = _to_graph(graph_data)
    results = []
    states = 0
    truncated = False

    def visit(current, visited, edges):
        nonlocal states, truncated
        candidates = sorted(graph.out_edges(current, keys=True, data=True),
                            key=lambda item: (_time(item[3]), item[2]))
        for _, next_node, _, row in candidates:
            states += 1
            if states > max_states:
                truncated = True
                return
            if next_node == current or (next_node in visited and not (cycle and next_node == target)):
                continue
            if edges and not cycle:
                gap = _time(row) - _time(edges[-1])
                if gap < timedelta(0) or gap > timedelta(seconds=max_gap_seconds):
                    continue
            path = [*edges, dict(row)]
            closes_cycle = cycle and next_node == target and len(path) >= 2
            temporal_status = None
            if closes_cycle:
                # A chronological cycle can start at any account, not necessarily the ego.
                rotations = [path[i:] + path[:i] for i in range(len(path))]
                chronological = [candidate for candidate in rotations if all(
                    _time(a) <= _time(b) for a, b in pairwise(candidate))]
                feasible = next((candidate for candidate in chronological if all(
                    timedelta(0) <= _time(b) - _time(a) <= timedelta(seconds=max_gap_seconds)
                    for a, b in pairwise(candidate))), None)
                if feasible:
                    path = feasible
                    temporal_status = "chronological"
                elif chronological:
                    path = chronological[0]
                    temporal_status = "gap_exceeded"
                else:
                    temporal_status = "not_chronological"
            report = closes_cycle if cycle else len(path) >= 2
            if report:
                if len(results) == max_results:
                    truncated = True
                    return
                results.append({"transactions": path,
                                "temporal_status": temporal_status if cycle else "chronological",
                                "equal_timestamp_order_unknown": len({_time(item) for item in path}) < len(path),
                                "amount_comparisons": [_compatibility(a, b)
                                                       for a, b in pairwise(path)]})
            if len(path) < max_hops and next_node not in visited and not closes_cycle:
                visit(next_node, visited | {next_node}, path)
                if truncated:
                    return

    visit(target, {target}, [])
    tool = "detect_cycles" if cycle else "trace_fund_flow"
    return _graph_result(tool, graph_data, results, search_truncated=truncated,
                         max_hops=max_hops, max_gap_seconds=max_gap_seconds,
                         max_results=max_results, max_states=max_states,
                         examined_edges=min(states, max_states))


def detect_cycles(graph_data, *, max_hops=3, max_gap_seconds=86400,
                  max_results=100, max_states=10000):
    """Find directed cycles containing the target and assess their timing."""
    return _walk(graph_data, cycle=True, max_hops=max_hops, max_gap_seconds=max_gap_seconds,
                 max_results=max_results, max_states=max_states)


def trace_fund_flow(graph_data, *, max_hops=3, max_gap_seconds=86400,
                    max_results=100, max_states=10000):
    """Find chronological simple outgoing paths of at least two transactions."""
    return _walk(graph_data, cycle=False, max_hops=max_hops, max_gap_seconds=max_gap_seconds,
                 max_results=max_results, max_states=max_states)
