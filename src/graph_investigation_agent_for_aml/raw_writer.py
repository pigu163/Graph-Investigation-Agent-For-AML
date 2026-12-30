"""Read Kafka transactions and save them to PostgreSQL.

Start from the repository root:
    docker compose up -d --build raw-writer

Inspect saved transactions:
    docker compose exec postgres psql -U aml_user -d aml_db \
      -c "SELECT count(*) FROM transactions;"
"""

import json
import logging
import os
import signal
import time
from datetime import UTC, datetime

import psycopg
from confluent_kafka import Consumer, KafkaException
from psycopg.types.json import Jsonb

from .streaming.schema import (
    ADD_SOURCE_COLUMNS,
    CREATE_CONFLICT_TABLE,
    CREATE_TABLE,
    INSERT_TRANSACTION,
)
from .streaming.transactions import BUSINESS_FIELDS, business_values, transaction_values

logger = logging.getLogger(__name__)


def commit_offset(consumer, message, running=lambda: True) -> bool:
    """Commit one Kafka message without polling away the next message.

    PostgreSQL is written before this boundary. Retrying the same offset is
    safe because the transaction primary key makes a replay idempotent.
    """
    attempts = 0
    while running() and attempts < 3:
        attempts += 1
        try:
            partitions = consumer.commit(message=message, asynchronous=False)
        except KafkaException as exc:
            logger.warning("Kafka offset commit failed at %s/%s/%s; retrying: %s",
                           message.topic(), message.partition(), message.offset(), exc)
            time.sleep(1)
            continue
        errors = [partition.error for partition in partitions if partition.error]
        if not errors:
            return True
        logger.warning("Kafka offset commit failed at %s/%s/%s; retrying: %s",
                       message.topic(), message.partition(), message.offset(), errors[0])
        time.sleep(1)
    return False


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    topic = os.getenv("KAFKA_TOPIC", "aml-transactions")
    group_id = os.getenv("KAFKA_GROUP_ID", "aml-raw-writer-v1")
    consumer = Consumer({
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        "group.id": group_id,
        # A new consumer group also reads messages already present in Kafka.
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
    })
    running = True
    processed = inserted = 0
    last_heartbeat = 0.0

    def stop(signum: int, frame: object) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    message = None
    try:
        # Psycopg reads PGHOST, PGDATABASE, PGUSER and PGPASSWORD from the environment.
        with psycopg.connect(autocommit=True, connect_timeout=10) as connection:
            connection.execute(CREATE_TABLE)
            connection.execute(ADD_SOURCE_COLUMNS)
            connection.execute("""CREATE INDEX IF NOT EXISTS idx_transactions_dataset_time
                                  ON transactions (source_dataset, event_time)""")
            connection.execute("""CREATE INDEX IF NOT EXISTS idx_transactions_sender_history
                                  ON transactions (source_dataset, source_bank, source_account, payment_currency, event_time)""")
            connection.execute(CREATE_CONFLICT_TABLE)
            connection.execute("""CREATE TABLE IF NOT EXISTS stream_consumer_status (
                service_name TEXT PRIMARY KEY,
                topic TEXT NOT NULL,
                consumer_group TEXT NOT NULL,
                last_seen_at TIMESTAMPTZ NOT NULL,
                last_archived_at TIMESTAMPTZ,
                last_transaction_id TEXT,
                last_kafka_partition INTEGER,
                last_kafka_offset BIGINT
            )""")

            def heartbeat(message=None, archived=False):
                nonlocal last_heartbeat
                now = time.monotonic()
                if now - last_heartbeat < 5:
                    return
                connection.execute("""INSERT INTO stream_consumer_status
                    (service_name, topic, consumer_group, last_seen_at,
                     last_archived_at, last_transaction_id, last_kafka_partition, last_kafka_offset)
                    VALUES ('raw-writer', %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (service_name) DO UPDATE SET
                      topic = EXCLUDED.topic, consumer_group = EXCLUDED.consumer_group,
                      last_seen_at = EXCLUDED.last_seen_at,
                      last_archived_at = COALESCE(EXCLUDED.last_archived_at,
                                                  stream_consumer_status.last_archived_at),
                      last_transaction_id = COALESCE(EXCLUDED.last_transaction_id,
                                                     stream_consumer_status.last_transaction_id),
                      last_kafka_partition = COALESCE(EXCLUDED.last_kafka_partition,
                                                      stream_consumer_status.last_kafka_partition),
                      last_kafka_offset = COALESCE(EXCLUDED.last_kafka_offset,
                                                   stream_consumer_status.last_kafka_offset)""",
                                 (topic, group_id, datetime.now(UTC),
                                  datetime.now(UTC) if archived else None,
                                  values["transaction_id"] if message is not None else None,
                                  message.partition() if message is not None else None,
                                  message.offset() if message is not None else None))
                last_heartbeat = now

            consumer.subscribe([topic])
            logger.info("Reading %s into PostgreSQL transactions", topic)
            while running:
                message = consumer.poll(1)
                if message is None:
                    heartbeat()
                    continue
                if message.error():
                    raise KafkaException(message.error())

                event = json.loads(message.value())
                if not isinstance(event, dict):
                    raise TypeError("The Kafka message must be a JSON object")
                values = transaction_values(event)
                values.update(
                    kafka_topic=message.topic(),
                    kafka_partition=message.partition(),
                    kafka_offset=message.offset(),
                )
                with connection.transaction():
                    result = connection.execute(INSERT_TRANSACTION, values)
                    if result.rowcount == 0:
                        row = connection.execute(
                            "SELECT " + ", ".join(BUSINESS_FIELDS) + ", raw_event "
                            "FROM transactions WHERE transaction_id = %s",
                            (values["transaction_id"],),
                        ).fetchone()
                        if row is None:
                            raise RuntimeError("Duplicate transaction disappeared during comparison")
                        if row[:-1] != business_values(values):
                            connection.execute(
                                """INSERT INTO transaction_conflicts
                                   (kafka_topic, kafka_partition, kafka_offset, transaction_id,
                                    original_event, conflicting_event)
                                   VALUES (%s, %s, %s, %s, %s, %s)
                                   ON CONFLICT DO NOTHING""",
                                (message.topic(), message.partition(), message.offset(),
                                 values["transaction_id"], Jsonb(row[-1]), values["raw_event"]),
                            )
                            logger.warning("Conflicting transaction ID %s at %s/%s/%s",
                                           values["transaction_id"], message.topic(),
                                           message.partition(), message.offset())
                inserted += result.rowcount
                heartbeat(message, archived=True)

                # Confirm Kafka progress only after PostgreSQL has committed.
                # A crash between these steps may replay a row; the primary key deduplicates it.
                if not commit_offset(consumer, message, lambda: running):
                    logger.error("Offset commit failed; restarting consumer will replay the pending transaction")
                    break
                message = None
                processed += 1
                if processed % 1000 == 0:
                    logger.info("Processed %s messages; inserted %s rows", processed, inserted)
    finally:
        if message is not None:
            logger.error("Failed at %s partition %s offset %s", message.topic(), message.partition(), message.offset())
        consumer.close()
        logger.info("Stopped: processed %s messages; inserted %s rows", processed, inserted)


if __name__ == "__main__":
    main()
