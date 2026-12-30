"""Share the case's PostgreSQL snapshot with independent worker connections."""

from contextlib import contextmanager
from time import monotonic

import psycopg
from psycopg import sql


def export_snapshot(connection):
    """Export the caller's current read-only transaction snapshot.

    Args:
        connection: Open repeatable-read transaction retained through the graph run.

    Returns:
        PostgreSQL's snapshot identifier.
    """
    row = connection.execute("SELECT pg_export_snapshot() AS snapshot").fetchone()
    return row["snapshot"] if isinstance(row, dict) else row[0]


@contextmanager
def worker_connection(connection, snapshot, *, deadline):
    """Open an independent read-only transaction at an exported snapshot.

    Args:
        connection: Original connection providing connection parameters.
        snapshot: Snapshot exported by the original transaction.
        deadline: Case deadline on the monotonic clock.

    Yields:
        A separate PostgreSQL connection using the same database snapshot.
    """
    params = connection.info.get_parameters()
    if connection.info.password:
        params["password"] = connection.info.password
    remaining = deadline - monotonic()
    # libpq has a minimum connect timeout of two seconds.
    if remaining < 2:
        raise TimeoutError("Insufficient time to open a worker connection")
    params["connect_timeout"] = int(remaining)
    with psycopg.connect(**params, row_factory=connection.row_factory) as worker:
        remaining_ms = int((deadline - monotonic()) * 1000)
        if remaining_ms < 1:
            raise TimeoutError("Worker connection reached the case deadline")
        worker.execute(f"SET LOCAL statement_timeout = '{remaining_ms}ms'")
        worker.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        worker.execute(sql.SQL("SET TRANSACTION SNAPSHOT {}").format(sql.Literal(snapshot)))
        yield worker
