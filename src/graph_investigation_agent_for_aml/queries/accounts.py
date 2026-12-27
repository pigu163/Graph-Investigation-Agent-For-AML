"""Summarize account activity and counterparties."""

from psycopg.rows import dict_row

from .common import EVIDENCE_LIMIT, MOVEMENTS, _page, _params, _response


def get_account_profile(connection, dataset, bank, account, start, end, *, currency=None, as_of=None):
    """Summarize complete-window incoming/outgoing movements by currency."""
    params = _params(dataset, bank, account, start, end, currency=currency, as_of=as_of)
    with connection.cursor(row_factory=dict_row) as cursor:
        # One statement ensures direction and currency totals use the same snapshot.
        cursor.execute(MOVEMENTS + """
            , ranked AS (
                SELECT *, row_number() OVER (PARTITION BY direction, currency
                    ORDER BY event_time, transaction_id) AS evidence_rank FROM movements
            )
            SELECT direction, currency, GROUPING(currency) AS direction_total,
                   count(*) AS transaction_count,
                   CASE WHEN GROUPING(currency) = 0 THEN sum(amount) END AS amount_sum,
                   count(DISTINCT (counterparty_bank, counterparty_account))
                       FILTER (WHERE NOT is_self) AS distinct_counterparty_count,
                   array_agg(transaction_id ORDER BY event_time, transaction_id)
                       FILTER (WHERE evidence_rank <= %(evidence_limit)s) AS transaction_ids
            FROM ranked
            GROUP BY GROUPING SETS ((direction), (direction, currency))
            ORDER BY direction, direction_total DESC, currency
        """, {**params, "evidence_limit": EVIDENCE_LIMIT})
        rows = cursor.fetchall()
    directions = [{"direction": row["direction"],
                   "transaction_count": row["transaction_count"],
                   "distinct_counterparty_count": row["distinct_counterparty_count"]}
                  for row in rows if row["direction_total"]]
    currencies = [row for row in rows if not row.pop("direction_total")]
    for row in currencies:
        row["evidence_truncated"] = row["transaction_count"] > EVIDENCE_LIMIT
    return _response("get_account_profile", params,
                     {"directions": directions, "currencies": currencies},
                     limitations=["Self-transfers count as both in and out but not external counterparties.",
                                  "Amounts are grouped by movement currency; no currency conversion is performed.",
                                  "Sampled transaction IDs are bounded; use get_transactions for full evidence."])


def get_counterparties(connection, dataset, bank, account, start, end, *,
                       direction="all", currency=None, limit=100, offset=0, as_of=None):
    """Summarize external counterparties by direction and movement currency."""
    params = _params(dataset, bank, account, start, end, direction, currency, as_of)
    page = _page(params, limit, offset)
    with connection.cursor(row_factory=dict_row) as cursor:
        cursor.execute(MOVEMENTS + """
            , ranked AS (
                SELECT *, row_number() OVER (
                    PARTITION BY direction, counterparty_bank, counterparty_account, currency
                    ORDER BY event_time, transaction_id) AS evidence_rank
                FROM movements WHERE NOT is_self
            )
            SELECT direction, counterparty_bank, counterparty_account, currency,
                   count(*) AS transaction_count, sum(amount) AS amount_sum,
                   min(event_time) AS first_event_time, max(event_time) AS last_event_time,
                   array_agg(transaction_id ORDER BY event_time, transaction_id)
                       FILTER (WHERE evidence_rank <= %(evidence_limit)s) AS transaction_ids
            FROM ranked
            GROUP BY direction, counterparty_bank, counterparty_account, currency
            ORDER BY direction, counterparty_bank, counterparty_account, currency
            LIMIT %(limit)s OFFSET %(offset)s
        """, {**page, "evidence_limit": EVIDENCE_LIMIT})
        rows = cursor.fetchall()
    for row in rows:
        row["evidence_truncated"] = row["transaction_count"] > EVIDENCE_LIMIT
    return _response("get_counterparties", params, rows[:limit],
                     pagination={"limit": limit, "offset": offset, "has_more": len(rows) > limit},
                     limitations=["Self-transfers are excluded from external counterparties.",
                                  "Sampled transaction IDs are bounded; use get_transactions for full evidence.",
                                  "Offset pages can change if transactions are added between queries."])
