"""Fetch bounded transaction neighborhoods from the database."""

from psycopg.rows import dict_row

from ..investigation import TRANSACTION_COLUMNS, _params, _response
from .common import MAX_EDGES, MAX_HOPS, MAX_NODES, _bounded_int, _node


def expand_transaction_graph(connection, dataset, bank, account, start, end, *,
                             hops=2, direction="all", max_nodes=500, max_edges=2000, as_of=None,
                             anchor=None):
    """Expand frontier edges up to hops; preserve parallel transactions and bounds.

    Outer-hop nodes are included, but edges between two outer-hop nodes are not
    fetched unless they also touch an earlier frontier. Use a repeatable-read
    transaction if a stable snapshot is needed while ingestion is running.

    Args:
        connection: PostgreSQL connection for neighborhood queries.
        dataset: Source dataset.
        bank: Target bank ID.
        account: Target account ID.
        start: Inclusive event-time lower bound.
        end: Exclusive event-time upper bound.
        hops: Maximum number of frontier expansions.
        direction: Transaction direction relative to each frontier account.
        max_nodes: Maximum number of nodes.
        max_edges: Maximum number of transaction edges.
        as_of: Optional storage-time cutoff.
        anchor: Validated trigger row to retain and expand from both endpoints.

    Returns:
        Serialized nodes, transactions, and expansion scope.
    """
    params = _params(dataset, bank, account, start, end, direction, as_of=as_of)
    _bounded_int("hops", hops, 1, MAX_HOPS)
    _bounded_int("max_nodes", max_nodes, 1, MAX_NODES)
    _bounded_int("max_edges", max_edges, 1, MAX_EDGES)
    target = (bank, account)
    frontier = {target}
    transactions = {}
    if anchor is not None:
        source = (anchor["source_bank"], anchor["source_account"])
        destination = (anchor["destination_bank"], anchor["destination_account"])
        transaction_id = anchor["transaction_id"]
        frontier.update((source, destination))
        transactions[transaction_id] = anchor
    roots = [_node(*node) for node in sorted(frontier)]
    accounts = set(frontier)
    reason = None
    completed_hops = 0

    # Two directional branches make account/time indexes available to the planner.
    time_order = "DESC" if anchor is not None else "ASC"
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
        SELECT * FROM candidates ORDER BY event_time {time_order}, transaction_id LIMIT %(limit)s
    """
    for _ in range(hops):
        if not frontier:
            break
        ordered = sorted(frontier)
        with connection.cursor(row_factory=dict_row) as cursor:
            cursor.execute(statement, {**params, "banks": [n[0] for n in ordered],
                                       "accounts": [n[1] for n in ordered],
                                       "seen": sorted(transactions),
                                       "limit": max_edges - len(transactions) + 1})
            rows = cursor.fetchall()
        next_frontier = set()
        for row in rows:
            source = (row["source_bank"], row["source_account"])
            destination = (row["destination_bank"], row["destination_account"])
            if len(transactions) >= max_edges:
                reason = "max_edges"
                break
            new_nodes = {source, destination} - accounts
            if len(accounts) + len(new_nodes) > max_nodes:
                reason = "max_nodes"
                break
            transactions[row["transaction_id"]] = row
            accounts.update(new_nodes)
            next_frontier.update(new_nodes)
        if reason:
            break
        completed_hops += 1
        frontier = next_frontier

    nodes = [_node(*node) for node in sorted(accounts)]
    edges = sorted(transactions.values(), key=lambda row: (row["event_time"], row["transaction_id"]))
    query = {**params, "hops": hops, "max_nodes": max_nodes, "max_edges": max_edges}
    return _response("expand_transaction_graph", query, {"nodes": nodes, "transactions": edges},
                     scope={"dataset": dataset, "target": _node(*target),
                            "roots": roots, "completed_hops": completed_hops, "truncated": reason is not None,
                            "truncation_reason": reason, "node_count": len(nodes),
                            "transaction_count": len(edges), "expansion": "frontier_edges"},
                     limitations=["Outer-hop to outer-hop edges are not necessarily included.",
                                  "Use repeatable-read when concurrent ingestion requires a stable snapshot.",
                                  "Event timestamps retain the source's timezone semantics."])
