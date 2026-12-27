"""Bounded, evidence-oriented queries against the stored transaction table.

Pass a psycopg connection explicitly. Event-time inputs use the source's naive
timestamps; results are JSON-compatible and decimal amounts remain exact strings.
"""

from datetime import UTC, datetime
from decimal import Decimal

VERSION = "1.0"
EVIDENCE_LIMIT = 20
MAX_PAGE_SIZE = 1000

# Explicit columns exclude the evaluation label and the label-bearing raw JSON.
TRANSACTION_COLUMNS = """
    t.transaction_id, t.source_dataset, t.source_file, t.source_row,
    t.event_time, t.event_time_kind, t.source_bank, t.source_account,
    t.destination_bank, t.destination_account, t.amount_paid,
    t.payment_currency, t.amount_received, t.receiving_currency,
    t.payment_format, t.ingested_at, t.stored_at,
    t.kafka_topic, t.kafka_partition, t.kafka_offset
"""

# A self-transfer is one transaction but represents one movement in each direction.
MOVEMENTS = """
    WITH movements AS (
        SELECT transaction_id, event_time, 'in' AS direction,
               source_bank AS counterparty_bank, source_account AS counterparty_account,
               receiving_currency AS currency, amount_received AS amount,
               (source_bank = destination_bank AND source_account = destination_account) AS is_self
        FROM transactions
        WHERE source_dataset = %(dataset)s AND event_time >= %(start)s AND event_time < %(end)s
          AND (%(as_of)s::timestamptz IS NULL OR stored_at <= %(as_of)s)
          AND destination_bank = %(bank)s AND destination_account = %(account)s
          AND (%(direction)s = 'all' OR %(direction)s = 'in')
          AND (%(currency)s::text IS NULL OR receiving_currency = %(currency)s)
        UNION ALL
        SELECT transaction_id, event_time, 'out' AS direction,
               destination_bank AS counterparty_bank, destination_account AS counterparty_account,
               payment_currency AS currency, amount_paid AS amount,
               (source_bank = destination_bank AND source_account = destination_account) AS is_self
        FROM transactions
        WHERE source_dataset = %(dataset)s AND event_time >= %(start)s AND event_time < %(end)s
          AND (%(as_of)s::timestamptz IS NULL OR stored_at <= %(as_of)s)
          AND source_bank = %(bank)s AND source_account = %(account)s
          AND (%(direction)s = 'all' OR %(direction)s = 'out')
          AND (%(currency)s::text IS NULL OR payment_currency = %(currency)s)
    )
"""


def _json_value(value):
    if isinstance(value, (datetime, Decimal)):
        return str(value) if isinstance(value, Decimal) else value.isoformat()
    if isinstance(value, dict):
        return {key: _json_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_value(item) for item in value]
    return value


def _params(dataset, bank, account, start, end, direction="all", currency=None, as_of=None):
    for name, value in (("dataset", dataset), ("bank", bank), ("account", account)):
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{name} must be a nonempty string")
    if not isinstance(start, datetime) or not isinstance(end, datetime):
        raise TypeError("start and end must be datetime values")
    if start.utcoffset() is not None or end.utcoffset() is not None:
        raise ValueError("source event timestamps must be timezone-naive")
    if start >= end:
        raise ValueError("start must be earlier than end")
    if direction not in ("in", "out", "all"):
        raise ValueError("direction must be in, out, or all")
    if currency is not None and (not isinstance(currency, str) or not currency.strip()):
        raise ValueError("currency must be a nonempty string or None")
    if as_of is not None and (not isinstance(as_of, datetime) or as_of.utcoffset() is None):
        raise ValueError("as_of must be a timezone-aware datetime or None")
    return {"dataset": dataset, "bank": bank, "account": account, "start": start,
            "end": end, "direction": direction, "currency": currency, "as_of": as_of}


def _page(params, limit, offset):
    if type(limit) is not int or not 1 <= limit <= MAX_PAGE_SIZE:
        raise ValueError(f"limit must be between 1 and {MAX_PAGE_SIZE}")
    if type(offset) is not int or offset < 0:
        raise ValueError("offset must be a nonnegative integer")
    return {**params, "limit": limit + 1, "offset": offset}


def _response(tool, query, result, **extra):
    return _json_value({
        "tool": tool, "tool_version": VERSION,
        "queried_at": datetime.now(UTC), "source": "postgresql.transactions",
        "query": query, "result": result, **extra,
    })
