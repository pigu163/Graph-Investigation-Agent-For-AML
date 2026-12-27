"""Read and map IBM AML CSV events for replay."""

import csv
import json
import sqlite3
import tempfile
from datetime import UTC, datetime
from pathlib import Path

IBM_HEADER = [
    "Timestamp", "From Bank", "Account", "To Bank", "Account",
    "Amount Received", "Receiving Currency", "Amount Paid",
    "Payment Currency", "Payment Format", "Is Laundering",
]


def read_rows(path: Path, limit: int | None, sort_event_time: bool):
    """Keep original row IDs even when replaying a selected prefix in time order."""
    def source_rows():
        with path.open(newline="", encoding="utf-8") as source:
            rows = csv.reader(source)
            header = next(rows, None)
            # Both Account columns must stay beside their matching bank column.
            if header != IBM_HEADER:
                raise ValueError("Expected the IBM AML transaction header in its original order")
            for row_number, row in enumerate(rows, start=1):
                if len(row) != 11:
                    raise ValueError(f"Unexpected column count at CSV row {row_number + 1}")
                datetime.strptime(row[0], "%Y/%m/%d %H:%M")
                yield row_number, row
                if limit is not None and row_number >= limit:
                    break

    if not sort_event_time:
        yield from source_rows()
        return

    # ponytail: disk-backed sorting also supports full CSVs without a huge Python list.
    # The temporary SQLite file is removed when replay finishes or fails normally.
    with tempfile.TemporaryDirectory(prefix="aml-replay-") as directory, \
            sqlite3.connect(Path(directory) / "rows.sqlite") as connection:
        connection.execute("CREATE TABLE rows (source_row INTEGER, event_time TEXT, payload TEXT)")
        connection.executemany(
            "INSERT INTO rows VALUES (?, ?, ?)",
            ((number, row[0], json.dumps(row)) for number, row in source_rows()),
        )
        for number, payload in connection.execute(
            "SELECT source_row, payload FROM rows ORDER BY event_time, source_row"
        ):
            yield number, json.loads(payload)


def build_event(path: Path, row_number: int, row: list[str]) -> dict:
    """Map one IBM row without changing account IDs, amounts or source time."""
    return {
        # IDs are stable for the same filename and original row order.
        "transaction_id": f"{path.stem}:{row_number}",
        "source_dataset": path.stem,
        "source_file": path.name,
        "source_row": row_number,
        # IBM provides a local timestamp but does not specify its timezone.
        "event_time": row[0],
        "event_time_kind": "local_unknown_timezone",
        "source_bank": row[1],
        "source_account": row[2],
        "destination_bank": row[3],
        "destination_account": row[4],
        # Decimal strings keep the exact source amounts.
        "amount_received": row[5],
        "receiving_currency": row[6],
        "amount_paid": row[7],
        "payment_currency": row[8],
        "payment_format": row[9],
        "ingested_at": datetime.now(UTC).isoformat(),
    }
