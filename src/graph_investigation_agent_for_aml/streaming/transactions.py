"""Validate and normalize incoming transaction events."""

from datetime import datetime
from decimal import Decimal

from psycopg.types.json import Jsonb

BUSINESS_FIELDS = (
    "source_dataset", "source_file", "source_row", "event_time_kind", "event_time",
    "source_bank", "source_account", "destination_bank", "destination_account",
    "amount_received", "receiving_currency", "amount_paid", "payment_currency",
    "payment_format",
)


def business_values(values: dict) -> tuple:
    """Exclude ingestion metadata when comparing two validated transactions."""
    return tuple(values[field] for field in BUSINESS_FIELDS)

def transaction_values(event: dict) -> dict:
    """Validate the message and convert JSON values to database values."""
    event = {key: value for key, value in event.items() if key != "is_laundering"}
    values = dict(event)
    for name in (
        "transaction_id", "source_bank", "source_account", "destination_bank",
        "destination_account", "receiving_currency", "payment_currency",
        "payment_format", "source_dataset", "source_file",
    ):
        if not isinstance(event[name], str) or not event[name].strip():
            raise ValueError(f"{name} must be a nonempty string")

    if type(event["source_row"]) is not int or event["source_row"] < 1:
        raise ValueError("source_row must be a positive integer")
    if event["transaction_id"] != f"{event['source_dataset']}:{event['source_row']}":
        raise ValueError("transaction_id must match source_dataset and source_row")
    if event["event_time_kind"] != "local_unknown_timezone":
        raise ValueError("IBM event_time_kind must be local_unknown_timezone")

    for name in ("amount_received", "amount_paid"):
        # Decimal preserves the exact amount instead of using binary floats.
        if not isinstance(event[name], str):
            raise TypeError(f"{name} must be a decimal string")
        amount = Decimal(event[name])
        if not amount.is_finite() or amount < 0:
            raise ValueError(f"{name} must be finite and nonnegative")
        values[name] = amount

    values["is_laundering"] = None
    values["event_time"] = datetime.strptime(event["event_time"], "%Y/%m/%d %H:%M")
    values["ingested_at"] = datetime.fromisoformat(event["ingested_at"])
    if values["ingested_at"].utcoffset() is None:
        raise ValueError("ingested_at must include a timezone")
    values["raw_event"] = Jsonb(event)
    return values
