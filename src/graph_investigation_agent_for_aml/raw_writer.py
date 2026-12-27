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

def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    topic = os.getenv("KAFKA_TOPIC", "aml-transactions")
    consumer = Consumer({
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        "group.id": os.getenv("KAFKA_GROUP_ID", "aml-raw-writer-v1"),
        # A new consumer group also reads messages already present in Kafka.
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
    })
    running = True
    processed = inserted = 0

    def stop(signum: int, frame: object) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    try:
        # Psycopg reads PGHOST, PGDATABASE, PGUSER and PGPASSWORD from the environment.
        with psycopg.connect(autocommit=True, connect_timeout=10) as connection:
            connection.execute(CREATE_TABLE)
            connection.execute(ADD_SOURCE_COLUMNS)
            connection.execute("""CREATE INDEX IF NOT EXISTS idx_transactions_sender_history
                                  ON transactions (source_dataset, source_bank, source_account, payment_currency, event_time)""")
            connection.execute(CREATE_CONFLICT_TABLE)
            consumer.subscribe([topic])
            logger.info("Reading %s into PostgreSQL transactions", topic)
            while running:
                message = consumer.poll(1)
                if message is None:
                    continue
                if message.error():
                    raise KafkaException(message.error())

                try:
                    event = json.loads(message.value())
                    if not isinstance(event, dict):
                        raise TypeError("The Kafka message must be a JSON object")
                    values = transaction_values(event)
                    values.update(
                        kafka_topic=message.topic(),
                        kafka_partition=message.partition(),
                        kafka_offset=message.offset(),
                    )
                    # ponytail: one transaction per message; batch if throughput needs it.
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

                    # Confirm Kafka progress only after PostgreSQL has committed.
                    # A crash between these steps may replay a row; the primary key deduplicates it.
                    for partition in consumer.commit(message=message, asynchronous=False):
                        if partition.error:
                            raise KafkaException(partition.error)
                except Exception:
                    # Stop on bad data or failed writes; never silently skip the message.
                    logger.exception(
                        "Failed at %s partition %s offset %s",
                        message.topic(), message.partition(), message.offset(),
                    )
                    raise

                processed += 1
                if processed % 1000 == 0:
                    logger.info("Processed %s messages; inserted %s rows", processed, inserted)
    finally:
        consumer.close()
        logger.info("Stopped: processed %s messages; inserted %s rows", processed, inserted)


if __name__ == "__main__":
    main()
