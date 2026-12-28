/*
Purpose: Add optional indexes for account and event-time investigation queries.
Input: The existing PostgreSQL transactions table.
The first index supports payer lookups; the second supports receiver lookups.
Use when measured queries need them: indexes consume storage and add write cost.
*/
CREATE INDEX IF NOT EXISTS idx_transactions_source_time
    ON transactions (source_dataset, source_bank, source_account, event_time);

CREATE INDEX IF NOT EXISTS idx_transactions_destination_time
    ON transactions (source_dataset, destination_bank, destination_account, event_time);
