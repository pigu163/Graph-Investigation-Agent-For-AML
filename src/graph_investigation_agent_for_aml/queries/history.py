"""Compare account activity across aligned weekly windows."""

from datetime import timedelta

from psycopg.rows import dict_row

from .common import MOVEMENTS, _params, _response


def compare_account_history(connection, dataset, bank, account, start, end, *, as_of=None):
    """Compare the case window with the corresponding windows four weeks back.

    Args:
        connection: PostgreSQL connection for the current investigation.
        dataset: Transaction dataset identifier.
        bank: Bank identifier for the target account.
        account: Target account identifier.
        start: Inclusive, timezone-naive case start.
        end: Exclusive, timezone-naive case end.
        as_of: Optional timezone-aware cutoff for when transactions were stored.

    Returns:
        Observed transaction statistics by window, direction, and currency,
        including current counterparty overlap and observed dataset time bounds.
    """
    # Keep weekly windows disjoint, including for longer on-demand cases.
    comparison_start = max(start, end - timedelta(weeks=1))
    params = _params(dataset, bank, account, comparison_start - timedelta(weeks=4), end, as_of=as_of)
    with connection.cursor(row_factory=dict_row) as cursor:
        cursor.execute(MOVEMENTS + """
            , windows AS (
                SELECT week, %(comparison_start)s::timestamp - week * interval '7 days' AS start_time,
                       %(end)s::timestamp - week * interval '7 days' AS end_time
                FROM generate_series(0, 4) AS week
            ),
            window_movements AS (
                SELECT w.week, m.*
                FROM windows w JOIN movements m ON m.event_time >= w.start_time AND m.event_time < w.end_time
            ),
            historical_peers AS (
                SELECT DISTINCT direction, currency, counterparty_bank, counterparty_account
                FROM window_movements WHERE week > 0 AND NOT is_self
            ),
            totals AS (
                SELECT m.week, m.direction, m.currency, count(*) AS transaction_count,
                       sum(m.amount) AS amount_sum,
                       min(m.event_time) AS first_movement, max(m.event_time) AS last_movement,
                       count(DISTINCT (m.counterparty_bank, m.counterparty_account))
                           FILTER (WHERE NOT m.is_self) AS distinct_counterparty_count,
                       count(DISTINCT (m.counterparty_bank, m.counterparty_account))
                           FILTER (WHERE NOT m.is_self AND h.direction IS NOT NULL) AS seen_counterparty_count
                FROM window_movements m LEFT JOIN historical_peers h
                    USING (direction, currency, counterparty_bank, counterparty_account)
                GROUP BY m.week, m.direction, m.currency
            ),
            observed_events AS NOT MATERIALIZED (
                SELECT event_time FROM transactions
                WHERE source_dataset = %(dataset)s AND event_time < %(end)s
                  AND (%(as_of)s::timestamptz IS NULL OR stored_at <= %(as_of)s)
            ),
            coverage AS (
                SELECT (SELECT event_time FROM observed_events ORDER BY event_time LIMIT 1) AS first_event,
                       (SELECT event_time FROM observed_events ORDER BY event_time DESC LIMIT 1) AS last_event
            )
            SELECT w.week, w.start_time, w.end_time, c.first_event, c.last_event,
                   CASE WHEN w.week > 0 THEN
                       coalesce(c.first_event <= w.start_time AND c.last_event >= w.end_time, false)
                   END AS bracketed,
                   d.direction, d.currency, coalesce(t.transaction_count, 0) AS transaction_count,
                   coalesce(t.amount_sum, 0) AS amount_sum, t.first_movement, t.last_movement,
                   coalesce(t.distinct_counterparty_count, 0) AS distinct_counterparty_count,
                   CASE WHEN w.week = 0 THEN coalesce(t.seen_counterparty_count, 0) END AS seen_counterparty_count
            FROM windows w CROSS JOIN coverage c
            LEFT JOIN (SELECT DISTINCT direction, currency FROM totals) d ON true
            LEFT JOIN totals t ON (t.week, t.direction, t.currency) = (w.week, d.direction, d.currency)
            ORDER BY w.week, d.direction, d.currency
        """, {**params, "comparison_start": comparison_start})
        rows = cursor.fetchall()

    coverage = {"first_event": rows[0]["first_event"], "last_event": rows[0]["last_event"]}
    windows = {}
    for row in rows:
        row.pop("first_event")
        row.pop("last_event")
        window = windows.setdefault(row.pop("week"), {
            "start": row["start_time"], "end": row["end_time"], "bracketed": row["bracketed"], "activity": [],
        })
        for key in ("start_time", "end_time", "bracketed"):
            row.pop(key)
        if row["direction"] is not None:
            window["activity"].append(row)
    return _response(
        "compare_account_history", {**params, "start": start},
        {"current": windows.pop(0), "history": list(windows.values()), "observed_coverage": coverage},
        limitations=[
            "Only the final seven days of longer cases are compared.",
            ("Dataset events bracketing a historical window establish its observed extent, not ingestion completeness. "
            "An unbracketed historical window may have missing data; zero counts are observed counts."),
            ("Counterparty overlap uses observed movements in the four historical windows, excludes self-transfers, "
            "and is separated by direction and currency."),
        ],
    )
