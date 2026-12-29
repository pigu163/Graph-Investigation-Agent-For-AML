"""Persist and reuse bounded alert transaction graphs."""

from datetime import timedelta

from psycopg.types.json import Jsonb

from .expansion import expand_transaction_graph

STRATEGY_VERSION = "two-hop-v1"


def read_snapshot(conn, dataset, transaction_id):
    """Read the current strategy's saved graph.

    Args:
        conn: PostgreSQL connection.
        dataset: Source dataset.
        transaction_id: Trigger transaction ID.

    Returns:
        The saved graph and snapshot ID, or None on a cache miss.
    """
    row = conn.execute(
        """SELECT snapshot_id, graph FROM alert_graph_snapshots
           WHERE source_dataset = %s AND transaction_id = %s AND strategy_version = %s""",
        (dataset, transaction_id, STRATEGY_VERSION),
    ).fetchone()
    return {**row["graph"], "snapshot_id": str(row["snapshot_id"])} if row else None


def build_snapshot(conn, transaction):
    """Build a graph centered on the trigger transaction.

    Args:
        conn: PostgreSQL connection with a stable read snapshot.
        transaction: Archived trigger row.

    Returns:
        A serialized graph for the 24 hours ending at the trigger.
    """
    cutoff = transaction["event_time"]
    graph = expand_transaction_graph(
        conn, transaction["source_dataset"], transaction["source_bank"],
        transaction["source_account"], cutoff - timedelta(hours=24),
        cutoff + timedelta(microseconds=1), hops=2, max_nodes=200, max_edges=500,
        anchor=transaction,
    )
    return {**graph, "event_cutoff": cutoff.isoformat(), "strategy_version": STRATEGY_VERSION}


def save_snapshot(conn, dataset, transaction_id, graph):
    """Save the first graph built for a trigger and return the stored result.

    Args:
        conn: PostgreSQL connection using read committed isolation.
        dataset: Source dataset.
        transaction_id: Trigger transaction ID.
        graph: Serialized graph from build_snapshot.

    Returns:
        The persisted graph, including its snapshot ID.
    """
    conn.execute(
        """INSERT INTO alert_graph_snapshots
               (source_dataset, transaction_id, strategy_version, window_start, window_end, graph)
           VALUES (%s, %s, %s, %s, %s, %s)
           ON CONFLICT (source_dataset, transaction_id, strategy_version) DO NOTHING""",
        (dataset, transaction_id, STRATEGY_VERSION, graph["query"]["start"],
         graph["event_cutoff"], Jsonb(graph)),
    )
    # Read the winner even if another request inserted its graph first.
    return read_snapshot(conn, dataset, transaction_id)
