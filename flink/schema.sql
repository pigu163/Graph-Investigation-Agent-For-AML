/*
Purpose: Create PostgreSQL tables for streaming features, alerts and cases.
Run this schema before starting the streaming jobs or API.
Business event times use TIMESTAMP because the source timezone is unspecified;
processing and audit timestamps use TIMESTAMPTZ.
*/
/*
Store one account's hourly features per dataset, currency and feature version.
The primary key supports idempotent upserts. Net inflow is incoming minus
outgoing for the window; it is not the account's balance.
*/
CREATE TABLE IF NOT EXISTS account_window_features (
    source_dataset TEXT NOT NULL,
    bank_id TEXT NOT NULL,
    account_id TEXT NOT NULL,
    currency TEXT NOT NULL,
    window_start TIMESTAMP NOT NULL,
    window_end TIMESTAMP NOT NULL,
    feature_version TEXT NOT NULL,
    in_tx_count BIGINT NOT NULL,
    out_tx_count BIGINT NOT NULL,
    in_amount_sum NUMERIC(38, 8) NOT NULL,
    out_amount_sum NUMERIC(38, 8) NOT NULL,
    net_inflow NUMERIC(38, 8) NOT NULL,
    fan_in BIGINT NOT NULL,
    fan_out BIGINT NOT NULL,
    PRIMARY KEY (source_dataset, bank_id, account_id, currency,
                 window_start, window_end, feature_version)
);

/*
Add directional amount statistics to existing installations. Rows created
before these statistics existed retain NULL instead of an invented value.
*/
ALTER TABLE account_window_features
    ADD COLUMN IF NOT EXISTS in_amount_avg NUMERIC(38, 8),
    ADD COLUMN IF NOT EXISTS in_amount_min NUMERIC(38, 8),
    ADD COLUMN IF NOT EXISTS in_amount_max NUMERIC(38, 8),
    ADD COLUMN IF NOT EXISTS out_amount_avg NUMERIC(38, 8),
    ADD COLUMN IF NOT EXISTS out_amount_min NUMERIC(38, 8),
    ADD COLUMN IF NOT EXISTS out_amount_max NUMERIC(38, 8);

/*
Record account movements that arrived too late for the streaming feature window.
Each row retains the original event for inspection or a controlled rebuild.
*/
CREATE TABLE IF NOT EXISTS late_transaction_movements (
    transaction_id TEXT NOT NULL,
    source_dataset TEXT NOT NULL,
    bank_id TEXT NOT NULL,
    account_id TEXT NOT NULL,
    currency TEXT NOT NULL,
    direction TEXT NOT NULL CHECK (direction IN ('in', 'out')),
    event_time TIMESTAMP NOT NULL,
    raw_event JSONB NOT NULL,
    detected_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (transaction_id, source_dataset, bank_id, account_id, currency, direction)
);

/*
Record a repeated transaction ID whose business fields differ from the first
event seen by Flink. Fingerprints and the conflicting event support inspection.
*/
CREATE TABLE IF NOT EXISTS flink_transaction_conflicts (
    transaction_id TEXT NOT NULL,
    original_fingerprint TEXT NOT NULL,
    conflicting_fingerprint TEXT NOT NULL,
    conflicting_event JSONB NOT NULL,
    detected_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (transaction_id, original_fingerprint, conflicting_fingerprint)
);

/*
Store each rule alert under a stable alert_id. The payload contains the rule,
observed value, threshold and triggering transaction. detected_at records when
the alert was stored, which can differ from the transaction's event_time.
*/
CREATE TABLE IF NOT EXISTS risk_alerts (
    alert_id TEXT PRIMARY KEY,
    source_dataset TEXT NOT NULL,
    transaction_id TEXT NOT NULL,
    event_time TIMESTAMP NOT NULL,
    payload JSONB NOT NULL,
    detected_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
-- Support recent-alert queries ordered by detection time and alert ID.
CREATE INDEX IF NOT EXISTS idx_risk_alerts_detected ON risk_alerts (detected_at DESC, alert_id);

-- Keep one immutable graph per trigger transaction and expansion strategy.
CREATE TABLE IF NOT EXISTS alert_graph_snapshots (
    snapshot_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_dataset TEXT NOT NULL,
    transaction_id TEXT NOT NULL,
    strategy_version TEXT NOT NULL,
    window_start TIMESTAMP NOT NULL,
    window_end TIMESTAMP NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    graph JSONB NOT NULL,
    UNIQUE (source_dataset, transaction_id, strategy_version)
);

/*
Store an investigation case, its current status, report and any error or
analyst disposition. created_at and updated_at track case persistence.
*/
CREATE TABLE IF NOT EXISTS investigation_cases (
    case_id UUID PRIMARY KEY,
    case_data JSONB NOT NULL,
    status TEXT NOT NULL,
    report JSONB,
    error TEXT,
    disposition JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

/*
Optionally store a model score and the feature values used for a transaction.
feature_cutoff records the time boundary used for feature generation; the key
keeps one score per transaction and model version.
*/
CREATE TABLE IF NOT EXISTS transaction_scores (
    source_dataset TEXT NOT NULL,
    transaction_id TEXT NOT NULL,
    model_version TEXT NOT NULL,
    feature_cutoff TIMESTAMP NOT NULL,
    score DOUBLE PRECISION NOT NULL,
    features JSONB,
    scored_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (source_dataset, transaction_id, model_version)
);
-- Add feature provenance to databases created before that column existed.
ALTER TABLE transaction_scores ADD COLUMN IF NOT EXISTS features JSONB;

/*
Queue analyst-requested investigations for an alert and its sender or recipient.
Priority and available_at control dispatch order and retry eligibility; status,
case_id and error retain the outcome of processing.
*/
CREATE TABLE IF NOT EXISTS investigation_queue (
    alert_id TEXT NOT NULL REFERENCES risk_alerts(alert_id),
    party TEXT NOT NULL CHECK (party IN ('sender', 'recipient')),
    priority INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'queued',
    case_id UUID,
    error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    available_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (alert_id, party)
);
-- Add retry scheduling to databases created before available_at existed.
ALTER TABLE investigation_queue ADD COLUMN IF NOT EXISTS available_at TIMESTAMPTZ NOT NULL DEFAULT now();

-- A grouped account window can be queued once even when its anchor changes.
ALTER TABLE investigation_queue ADD COLUMN IF NOT EXISTS group_id TEXT;
ALTER TABLE investigation_queue ADD COLUMN IF NOT EXISTS window_hours INTEGER NOT NULL DEFAULT 24;
CREATE UNIQUE INDEX IF NOT EXISTS idx_investigation_queue_group ON investigation_queue (group_id);

-- Analyst-configured defaults for fixed alert priority templates.
CREATE TABLE IF NOT EXISTS alert_policy_settings (
    policy_id TEXT PRIMARY KEY,
    enabled BOOLEAN NOT NULL,
    priority TEXT NOT NULL CHECK (priority IN ('low', 'medium', 'high'))
);

-- Saved rule settings are applied when the next live Flink job is submitted.
CREATE TABLE IF NOT EXISTS stream_alert_settings (
    id BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (id),
    settings JSONB NOT NULL
);

-- Keep the archive consumer's last successful poll and database write visible to monitoring.
CREATE TABLE IF NOT EXISTS stream_consumer_status (
    service_name TEXT PRIMARY KEY,
    topic TEXT NOT NULL,
    consumer_group TEXT NOT NULL,
    last_seen_at TIMESTAMPTZ NOT NULL,
    last_archived_at TIMESTAMPTZ,
    last_transaction_id TEXT,
    last_kafka_partition INTEGER,
    last_kafka_offset BIGINT
);
