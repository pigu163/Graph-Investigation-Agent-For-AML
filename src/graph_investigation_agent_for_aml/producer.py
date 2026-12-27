"""Replay IBM AML Small transaction CSV files to Kafka.

Replay from the repository root while Kafka is running:

    docker compose run --rm producer \
      --file /dataset/LI-Small/LI-Small_Trans.csv \
      --topic aml-transactions \
      --bootstrap-servers kafka:29092 \
      --rate 500 \
      --limit 1000
"""

from __future__ import annotations

import argparse
import json
import math
import time
from datetime import datetime
from pathlib import Path

from confluent_kafka import KafkaError, Producer

from .streaming.replay import build_event, read_rows


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--file", required=True, type=Path, help="Path to an IBM AML transaction CSV")
    parser.add_argument("--topic", default="aml-transactions")
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    pacing = parser.add_mutually_exclusive_group()
    pacing.add_argument("--rate", type=float, help="Transactions per second (default: 100)")
    pacing.add_argument("--speed", type=float, help="Replay original event-time gaps at this multiplier")
    pacing.add_argument("--max-speed", action="store_true", help="Send as fast as Kafka accepts events")
    parser.add_argument("--limit", type=int, help="Maximum number of rows to send")
    parser.add_argument("--sort-event-time", action="store_true",
                        help="Sort the selected CSV prefix by event time, preserving original IDs")
    args = parser.parse_args()

    # Reject invalid settings before opening the CSV or connecting to Kafka.
    rate = 100 if args.rate is None else args.rate
    for flag, value in (("--rate", rate), ("--speed", args.speed)):
        if value is not None and (not math.isfinite(value) or value <= 0):
            parser.error(f"{flag} must be finite and greater than zero")
    if args.limit is not None and args.limit <= 0:
        parser.error("--limit must be greater than zero")

    producer = Producer({"bootstrap.servers": args.bootstrap_servers})
    delivered = 0
    failures: list[str] = []
    first_event_time = None
    started = time.monotonic()

    def on_delivery(error: KafkaError | None, message: object) -> None:
        # Kafka calls this when it confirms or rejects a queued message.
        if error is not None:
            failures.append(str(error))

    # Positional columns preserve the CSV's repeated Account headers.
    for row_number, row in read_rows(args.file, args.limit, args.sort_event_time or args.speed is not None):
        if delivered == 0:
            # Sorting may take time; start the rate clock only when rows are ready.
            started = time.monotonic()
        if args.max_speed:
            delay = 0
        elif args.speed is None:
            delay = delivered / rate
        else:
            event_time = datetime.strptime(row[0], "%Y/%m/%d %H:%M")
            if first_event_time is None:
                first_event_time = event_time
            delay = (event_time - first_event_time).total_seconds() / args.speed
        remaining_delay = started + delay - time.monotonic()
        if remaining_delay > 0:
            time.sleep(remaining_delay)
        event = build_event(args.file, row_number, row)
        # Use the transaction ID as the Kafka key for consistent partitioning.
        while True:
            try:
                producer.produce(
                    args.topic,
                    key=event["transaction_id"],
                    value=json.dumps(event).encode("utf-8"),
                    on_delivery=on_delivery,
                )
                break
            except BufferError:
                producer.poll(0.1)
                if failures:
                    raise RuntimeError(f"Kafka delivery failed: {failures[:3]}")
        producer.poll(0)
        delivered += 1

    # Wait for queued messages so the process does not exit before Kafka confirms them.
    remaining = producer.flush(30)
    if remaining or failures:
        raise RuntimeError(f"Kafka delivery failed: {remaining} messages pending; {failures[:3]}")
    print(f"Delivered {delivered} transactions to {args.topic}")


if __name__ == "__main__":
    main()
