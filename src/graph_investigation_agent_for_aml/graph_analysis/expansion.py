"""Fetch bounded transaction neighborhoods from the database."""

import networkx as nx
from psycopg.rows import dict_row

from ..investigation import TRANSACTION_COLUMNS, _params, _response
from .common import MAX_EDGES, MAX_HOPS, MAX_NODES, _bounded_int, _node


def expand_transaction_graph(connection, dataset, bank, account, start, end, *,
                             hops=2, direction="all", max_nodes=500, max_edges=2000, as_of=None):
    """Expand frontier edges up to hops; preserve parallel transactions and bounds.

    Outer-hop nodes are included, but edges between two outer-hop nodes are not
    fetched unless they also touch an earlier frontier. Use a repeatable-read
    transaction if a stable snapshot is needed while ingestion is running.
    """
    params = _params(dataset, bank, account, start, end, direction, as_of=as_of)
    _bounded_int("hops", hops, 1, MAX_HOPS)
    _bounded_int("max_nodes", max_nodes, 1, MAX_NODES)
    _bounded_int("max_edges", max_edges, 1, MAX_EDGES)
    graph = nx.MultiDiGraph()
    target = (bank, account)
    graph.add_node(target)
    frontier = {target}
    seen = set()
    reason = None
    completed_hops = 0

    # Two directional branches make account/time indexes available to the planner.
    statement = f"""
        WITH frontier AS (
            SELECT * FROM unnest(%(banks)s::text[], %(accounts)s::text[]) AS f(bank, account)
        ), candidates AS (
            SELECT {TRANSACTION_COLUMNS} FROM transactions t
            JOIN frontier f ON t.source_bank = f.bank AND t.source_account = f.account
            WHERE t.source_dataset = %(dataset)s AND t.event_time >= %(start)s AND t.event_time < %(end)s
              AND (%(as_of)s::timestamptz IS NULL OR t.stored_at <= %(as_of)s)
              AND %(direction)s IN ('all', 'out') AND NOT (t.transaction_id = ANY(%(seen)s::text[]))
            UNION
            SELECT {TRANSACTION_COLUMNS} FROM transactions t
            JOIN frontier f ON t.destination_bank = f.bank AND t.destination_account = f.account
            WHERE t.source_dataset = %(dataset)s AND t.event_time >= %(start)s AND t.event_time < %(end)s
              AND (%(as_of)s::timestamptz IS NULL OR t.stored_at <= %(as_of)s)
              AND %(direction)s IN ('all', 'in') AND NOT (t.transaction_id = ANY(%(seen)s::text[]))
        )
        SELECT * FROM candidates ORDER BY event_time, transaction_id LIMIT %(limit)s
    """
    for depth in range(hops):
        if not frontier:
            break
        ordered = sorted(frontier)
        with connection.cursor(row_factory=dict_row) as cursor:
            cursor.execute(statement, {**params, "banks": [n[0] for n in ordered],
                                       "accounts": [n[1] for n in ordered],
                                       "seen": sorted(seen),
                                       "limit": max_edges - graph.number_of_edges() + 1})
            rows = cursor.fetchall()
        next_frontier = set()
        for row in rows:
            source = (row["source_bank"], row["source_account"])
            destination = (row["destination_bank"], row["destination_account"])
            if graph.number_of_edges() >= max_edges:
                reason = "max_edges"
                break
            new_nodes = {source, destination} - set(graph.nodes)
            if graph.number_of_nodes() + len(new_nodes) > max_nodes:
                reason = "max_nodes"
                break
            seen.add(row["transaction_id"])
            graph.add_edge(source, destination, key=row["transaction_id"], **row)
            next_frontier.update(new_nodes)
        if reason:
            break
        completed_hops = depth + 1
        frontier = next_frontier

    nodes = [_node(*n) for n in sorted(graph.nodes)]
    edges = [dict(data) for _, _, _, data in sorted(
        graph.edges(keys=True, data=True), key=lambda item: (item[3]["event_time"], item[2]))]
    query = {**params, "hops": hops, "max_nodes": max_nodes, "max_edges": max_edges}
    return _response("expand_transaction_graph", query, {"nodes": nodes, "transactions": edges},
                     scope={"dataset": dataset, "target": _node(*target),
                            "completed_hops": completed_hops, "truncated": reason is not None,
                            "truncation_reason": reason, "node_count": len(nodes),
                            "transaction_count": len(edges), "expansion": "frontier_edges"},
                     limitations=["Outer-hop to outer-hop edges are not necessarily included.",
                                  "Use repeatable-read when concurrent ingestion requires a stable snapshot.",
                                  "Event timestamps retain the source's timezone semantics."])
