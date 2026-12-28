/*
Purpose: Calculate hourly account features from a finite Kafka snapshot.
Input: JSON transactions from aml-transactions.
Output: PostgreSQL account_window_features, version hourly-v2.
submit.sh replaces the runtime and bounded-mode placeholders before execution.
This SQL path calculates features only; the Java streaming job emits alerts.
*/
SET 'execution.runtime-mode' = '__RUNTIME_MODE__';
SET 'execution.attached' = 'false';
SET 'pipeline.name' = 'aml-account-features-v1';
SET 'parallelism.default' = '1';
SET 'execution.checkpointing.interval' = '10 s';
SET 'execution.checkpointing.dir' = 'file:///opt/flink/state/checkpoints';

/*
Read transaction fields from Kafka and convert the source time to event_ts.
The watermark trails event time by one minute. The source timestamp has no
timezone in the IBM dataset, so its interpretation must be agreed separately.
*/
CREATE TABLE kafka_transactions (
    transaction_id STRING,
    source_dataset STRING,
    event_time STRING,
    source_bank STRING,
    source_account STRING,
    destination_bank STRING,
    destination_account STRING,
    amount_received DECIMAL(28, 8),
    receiving_currency STRING,
    amount_paid DECIMAL(28, 8),
    payment_currency STRING,
    event_ts AS TO_TIMESTAMP(event_time, 'yyyy/MM/dd HH:mm'),
    WATERMARK FOR event_ts AS event_ts - INTERVAL '1' MINUTE
) WITH (
    'connector' = 'kafka',
    'topic' = 'aml-transactions',
    'properties.bootstrap.servers' = 'kafka:29092',
    'properties.group.id' = 'aml-flink-features-v1',
    'scan.startup.mode' = 'earliest-offset',
    'scan.bounded.mode' = '__BOUNDED_MODE__',
    'format' = 'json',
    'json.fail-on-missing-field' = 'true',
    'json.ignore-parse-errors' = 'false'
);

/*
Keep one row per transaction_id in each one-hour event-time window.
window_time carries the first window's event time into the next aggregation.
This is window-scoped deduplication; a replay outside that scope needs a
controlled rebuild, and conflicting duplicate contents are not compared here.
*/
CREATE VIEW unique_transactions AS
SELECT * FROM (
    SELECT *, ROW_NUMBER() OVER (
        PARTITION BY window_start, window_end, transaction_id
        ORDER BY event_ts ASC
    ) AS row_num
    FROM TABLE(TUMBLE(TABLE kafka_transactions, DESCRIPTOR(event_ts), INTERVAL '1' HOUR))
) WHERE row_num = 1;

/*
Expand each transaction into a payer observation and a receiver observation.
The payer uses amount_paid and payment_currency; the receiver uses
amount_received and receiving_currency. Self-transfers count in both directions,
but NULL counterparties exclude them from distinct sender/receiver counts.
*/
CREATE VIEW account_movements AS
SELECT source_dataset,
       source_bank AS bank_id, source_account AS account_id,
       payment_currency AS currency, window_time AS movement_time,
       CAST(0 AS BIGINT) AS in_count, CAST(1 AS BIGINT) AS out_count,
       CAST(0 AS DECIMAL(28, 8)) AS in_amount, amount_paid AS out_amount,
       CAST(NULL AS STRING) AS sender,
       CASE WHEN source_bank <> destination_bank OR source_account <> destination_account
            THEN CONCAT(destination_bank, ':', destination_account) END AS receiver
FROM unique_transactions
UNION ALL
SELECT source_dataset, destination_bank, destination_account,
       receiving_currency, window_time,
       CAST(1 AS BIGINT), CAST(0 AS BIGINT),
       amount_received, CAST(0 AS DECIMAL(28, 8)),
       CASE WHEN source_bank <> destination_bank OR source_account <> destination_account
            THEN CONCAT(source_bank, ':', source_account) END,
       CAST(NULL AS STRING)
FROM unique_transactions;

/*
Write feature rows to PostgreSQL through JDBC. The key identifies a dataset,
account, currency, time window and feature version. Flink does not enforce the
declared key; PostgreSQL provides the corresponding primary key.
*/
CREATE TABLE feature_sink (
    source_dataset STRING,
    bank_id STRING,
    account_id STRING,
    currency STRING,
    window_start TIMESTAMP(3),
    window_end TIMESTAMP(3),
    feature_version STRING,
    in_tx_count BIGINT,
    out_tx_count BIGINT,
    in_amount_sum DECIMAL(38, 8),
    out_amount_sum DECIMAL(38, 8),
    net_inflow DECIMAL(38, 8),
    fan_in BIGINT,
    fan_out BIGINT,
    in_amount_avg DECIMAL(38, 8),
    in_amount_min DECIMAL(38, 8),
    in_amount_max DECIMAL(38, 8),
    out_amount_avg DECIMAL(38, 8),
    out_amount_min DECIMAL(38, 8),
    out_amount_max DECIMAL(38, 8),
    PRIMARY KEY (source_dataset, bank_id, account_id, currency,
                 window_start, window_end, feature_version) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://postgres:5432/aml_db',
    'table-name' = 'account_window_features',
    'username' = 'aml_user',
    'password' = 'aml_local_dev',
    'sink.buffer-flush.max-rows' = '100',
    'sink.buffer-flush.interval' = '1 s',
    'sink.max-retries' = '3'
);

/*
Aggregate movements by account, currency and one-hour event-time window.
Counts and sums describe incoming and outgoing transactions; net inflow is
incoming minus outgoing, not the account balance. Fan-in and fan-out count
distinct external counterparties. Average, minimum and maximum are NULL when
there are no transactions in that direction. Amounts in different currencies
are never combined.
*/
INSERT INTO feature_sink
SELECT source_dataset, bank_id, account_id, currency, window_start, window_end,
       'hourly-v2', SUM(in_count), SUM(out_count), SUM(in_amount), SUM(out_amount),
       SUM(in_amount - out_amount), COUNT(DISTINCT sender), COUNT(DISTINCT receiver),
       AVG(CASE WHEN in_count = 1 THEN in_amount END),
       MIN(CASE WHEN in_count = 1 THEN in_amount END), MAX(CASE WHEN in_count = 1 THEN in_amount END),
       AVG(CASE WHEN out_count = 1 THEN out_amount END),
       MIN(CASE WHEN out_count = 1 THEN out_amount END), MAX(CASE WHEN out_count = 1 THEN out_amount END)
FROM TABLE(TUMBLE(TABLE account_movements, DESCRIPTOR(movement_time), INTERVAL '1' HOUR))
GROUP BY source_dataset, bank_id, account_id, currency, window_start, window_end;
