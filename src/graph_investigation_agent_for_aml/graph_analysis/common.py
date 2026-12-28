"""Shared graph representations and bounded analysis helpers."""

from datetime import datetime
from decimal import Decimal

import networkx as nx

from ..investigation import _response

MAX_HOPS = 5
MAX_NODES = 2000
MAX_EDGES = 10000
MAX_RESULTS = 1000
MAX_STATES = 100000


def _bounded_int(name, value, lower, upper):
    if type(value) is not int or not lower <= value <= upper:
        raise ValueError(f"{name} must be between {lower} and {upper}")


def _node(bank, account):
    return {"bank_id": bank, "account_id": account}


def _graph_result(tool, graph_data, result, *, search_truncated=False, **query):
    scope = graph_data["scope"]
    return _response(tool, {**graph_data["query"], **query}, result,
                     scope=scope, search_truncated=search_truncated,
                     limitations=[
                         "Results are limited to the returned local graph and investigation window.",
                         "Graph connections and temporal proximity do not prove the same funds moved.",
                         "Equal source timestamps do not establish transaction order.",
                     ])


def _to_graph(graph_data, *, direction="all"):
    """Recreate the directed multigraph from the bounded serialized result."""
    if graph_data["query"]["direction"] not in ("all", direction):
        raise ValueError(f"required direction {direction}, got {graph_data['query']['direction']}")
    graph = nx.MultiDiGraph()
    for node in graph_data["result"]["nodes"]:
        graph.add_node((node["bank_id"], node["account_id"]))
    for row in graph_data["result"]["transactions"]:
        source = (row["source_bank"], row["source_account"])
        destination = (row["destination_bank"], row["destination_account"])
        graph.add_edge(source, destination, key=row["transaction_id"], **row)
    target = graph_data["scope"]["target"]
    return graph, (target["bank_id"], target["account_id"])


def _time(row):
    return datetime.fromisoformat(row["event_time"])


def _compatibility(incoming, outgoing):
    compatible = incoming["receiving_currency"] == outgoing["payment_currency"]
    return {"currency_comparable": compatible,
            "incoming_received": incoming["amount_received"],
            "outgoing_paid": outgoing["amount_paid"],
            "incoming_currency": incoming["receiving_currency"],
            "outgoing_currency": outgoing["payment_currency"],
            "outgoing_not_greater_than_incoming": (
                Decimal(outgoing["amount_paid"]) <= Decimal(incoming["amount_received"])
                if compatible else None)}
