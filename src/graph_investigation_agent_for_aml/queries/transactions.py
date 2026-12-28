"""Retrieve transactions and their provenance."""

from psycopg.rows import dict_row

from .common import TRANSACTION_COLUMNS, _page, _params, _response


def get_transactions(connection, dataset, bank, account, start, end, *,
                     direction="all", currency=None, limit=100, offset=0, as_of=None):
    """Return one row per transaction involving the account in [start, end)."""
    params = _params(dataset, bank, account, start, end, direction, currency, as_of)
    page = _page(params, limit, offset)
    statement = f"""
        SELECT {TRANSACTION_COLUMNS},
            CASE WHEN t.source_bank = %(bank)s AND t.source_account = %(account)s
                       AND t.destination_bank = %(bank)s AND t.destination_account = %(account)s
                 THEN 'self'
                 WHEN t.destination_bank = %(bank)s AND t.destination_account = %(account)s
                 THEN 'in' ELSE 'out' END AS direction
        FROM transactions t
        WHERE t.source_dataset = %(dataset)s AND t.event_time >= %(start)s AND t.event_time < %(end)s
          AND (%(as_of)s::timestamptz IS NULL OR t.stored_at <= %(as_of)s)
          AND ((t.destination_bank = %(bank)s AND t.destination_account = %(account)s
                AND (%(direction)s = 'all' OR %(direction)s = 'in')
                AND (%(currency)s::text IS NULL OR t.receiving_currency = %(currency)s))
            OR (t.source_bank = %(bank)s AND t.source_account = %(account)s
                AND (%(direction)s = 'all' OR %(direction)s = 'out')
                AND (%(currency)s::text IS NULL OR t.payment_currency = %(currency)s)))
        ORDER BY t.event_time, t.transaction_id LIMIT %(limit)s OFFSET %(offset)s
    """
    with connection.cursor(row_factory=dict_row) as cursor:
        cursor.execute(statement, page)
        rows = cursor.fetchall()
    return _response("get_transactions", params, rows[:limit],
                     pagination={"limit": limit, "offset": offset, "has_more": len(rows) > limit},
                     limitations=["Event timestamps use the source's timezone semantics.",
                                  "Offset pages can change if transactions are added between queries."])


def get_transaction_details(connection, dataset, transaction_id):
    """Return a source-scoped transaction and its provenance, or None if absent."""
    for name, value in (("dataset", dataset), ("transaction_id", transaction_id)):
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{name} must be a nonempty string")
    query = {"dataset": dataset, "transaction_id": transaction_id}
    with connection.cursor(row_factory=dict_row) as cursor:
        cursor.execute(f"SELECT {TRANSACTION_COLUMNS} FROM transactions t "
                       "WHERE t.source_dataset = %(dataset)s AND t.transaction_id = %(transaction_id)s",
                       query)
        row = cursor.fetchone()
    return _response("get_transaction_details", query, row,
                     limitations=["Event timestamps use the source's timezone semantics."])
