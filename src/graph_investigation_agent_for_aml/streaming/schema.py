"""SQL for raw transaction persistence."""

# Source event timestamps have no timezone. Keep them as supplied by the dataset.
CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS transactions (
    transaction_id TEXT PRIMARY KEY,
    source_dataset TEXT,
    source_file TEXT,
    source_row BIGINT,
    event_time_kind TEXT,
    event_time TIMESTAMP NOT NULL,
    source_bank TEXT NOT NULL,
    source_account TEXT NOT NULL,
    destination_bank TEXT NOT NULL,
    destination_account TEXT NOT NULL,
    amount_received NUMERIC NOT NULL CHECK (amount_received >= 0),
    receiving_currency TEXT NOT NULL,
    amount_paid NUMERIC NOT NULL CHECK (amount_paid >= 0),
    payment_currency TEXT NOT NULL,
    payment_format TEXT NOT NULL,
    is_laundering SMALLINT CHECK (is_laundering IN (0, 1)),
    ingested_at TIMESTAMPTZ NOT NULL,
    kafka_topic TEXT NOT NULL,
    kafka_partition INTEGER NOT NULL,
    kafka_offset BIGINT NOT NULL,
    raw_event JSONB NOT NULL,
    stored_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
)
"""

# Existing rows keep their original JSON; new messages fill these columns.
ADD_SOURCE_COLUMNS = """
ALTER TABLE transactions ADD COLUMN IF NOT EXISTS source_dataset TEXT;
ALTER TABLE transactions ADD COLUMN IF NOT EXISTS source_file TEXT;
ALTER TABLE transactions ADD COLUMN IF NOT EXISTS source_row BIGINT;
ALTER TABLE transactions ADD COLUMN IF NOT EXISTS event_time_kind TEXT;
ALTER TABLE transactions ALTER COLUMN is_laundering DROP NOT NULL;
"""

# Retain the first conflicting message at each Kafka position for investigation.
CREATE_CONFLICT_TABLE = """
CREATE TABLE IF NOT EXISTS transaction_conflicts (
    kafka_topic TEXT NOT NULL,
    kafka_partition INTEGER NOT NULL,
    kafka_offset BIGINT NOT NULL,
    transaction_id TEXT NOT NULL,
    original_event JSONB NOT NULL,
    conflicting_event JSONB NOT NULL,
    detected_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (kafka_topic, kafka_partition, kafka_offset)
)
"""

# Fixed, parameterized SQL keeps event values separate from SQL instructions.
# Duplicate replays keep the first stored record and its original provenance.
INSERT_TRANSACTION = """
INSERT INTO transactions (
    transaction_id, event_time, source_bank, source_account,
    destination_bank, destination_account, amount_received,
    receiving_currency, amount_paid, payment_currency, payment_format,
    is_laundering, ingested_at, kafka_topic, kafka_partition, kafka_offset,
    raw_event, source_dataset, source_file, source_row, event_time_kind
) VALUES (
    %(transaction_id)s, %(event_time)s, %(source_bank)s, %(source_account)s,
    %(destination_bank)s, %(destination_account)s, %(amount_received)s,
    %(receiving_currency)s, %(amount_paid)s, %(payment_currency)s,
    %(payment_format)s, %(is_laundering)s, %(ingested_at)s,
    %(kafka_topic)s, %(kafka_partition)s, %(kafka_offset)s, %(raw_event)s,
    %(source_dataset)s, %(source_file)s, %(source_row)s, %(event_time_kind)s
)
ON CONFLICT (transaction_id) DO NOTHING
"""
