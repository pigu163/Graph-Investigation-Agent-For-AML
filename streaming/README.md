# Streaming operations

The local pipeline replays IBM AML CSV rows into Kafka. Raw Writer archives transactions in PostgreSQL; Flink computes hourly account features and emits rule alerts. The frontend displays persisted alerts and lets an analyst investigate the sender or recipient. Analysts launch or queue investigations explicitly. When enabled, the XGBoost scorer automatically ranks archived transactions that triggered a rule alert.

## Start and replay

Place the CSV at `dataset/LI-Small/LI-Small_Trans.csv` and start Docker Desktop. From the repository root:

```bash
docker compose up -d --build --wait raw-writer kafka-ui flink-jobmanager flink-taskmanager api frontend
docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U aml_user -d aml_db < flink/schema.sql
docker compose run --rm flink-submit
docker compose run --rm producer \
  --file /dataset/LI-Small/LI-Small_Trans.csv \
  --bootstrap-servers kafka:29092 --sort-event-time --rate 500 --limit 5000
```

Open [monitoring](http://localhost:3000), [Kafka UI](http://localhost:8080), or [Flink UI](http://localhost:8081). Submit only one live job. `--limit` selects the first source rows before sorting; IDs preserve the original row numbers. Full-file sorting uses temporary disk space. IBM event timestamps have no timezone, and same-minute events do not have a known order.

Alerts are stored in `risk_alerts`. The UI displays the trigger transaction and enables an investigation after Raw Writer archives it. Each manually initiated alert investigation covers the preceding 24 hours, allows up to 20 model calls, and saves its case and synchronous report. Set `DS_key` in the root `.env` to enable real-model investigations. The CLI `--scripted` mode is available for local pipeline checks without model-provider egress. Optionally set the same `AML_API_TOKEN` for the API and server-side frontend proxy; this local arrangement is not multi-user authentication.

Default rules are illustrative: ten distinct senders, ten distinct receivers, or 100000 US Dollar paid. Configure these before submitting the job, and change the rule version when changing a rule:

```text
AML_FAN_IN_THRESHOLD=10
AML_FAN_OUT_THRESHOLD=10
AML_ALERT_WINDOW_MINUTES=60
AML_LARGE_AMOUNT_THRESHOLD=100000
AML_LARGE_AMOUNT_CURRENCY=US Dollar
AML_ALERT_RULE_VERSION=demo-v1
AML_COUNT_THRESHOLD=0
AML_WINDOW_AMOUNT_THRESHOLD=0
AML_NET_INFLOW_THRESHOLD=0
AML_WINDOW_AMOUNT_CURRENCY=US Dollar
AML_TURNOVER_MIN_AMOUNT=0
AML_TURNOVER_MAX_NET_PERCENT=10
```

A zero threshold disables the new count, window amount or net-inflow rule. Set positive thresholds appropriate for the dataset before use. The amount and net-inflow rules apply only to the configured currency. Incoming and outgoing count and amount rules fire separately. Gather-scatter candidate fires when both fan thresholds are reached in the same account, currency and alert window. It does not establish that incoming transfers preceded outgoing transfers. Each rule fires at most once per account, currency and alert window, and its observed value is captured at crossing. High turnover is disabled when its minimum is zero. When enabled, both incoming and outgoing amounts must reach the configured minimum and absolute net inflow must be at most the configured percentage of incoming amount. Net inflow can decrease later in the window. Self-transfers count in the amounts and counts, while distinct counterparties exclude them.

Fan alerts fire at threshold crossing; their count is not continuously updated and the displayed transaction is the crossing event. The API streams up to 100 prioritized account-window groups, polling roughly once per second per client. Resubmitting a fresh job reads retained Kafka history and may regenerate historical alerts.

Both replay modes preserve the event timestamps sent to Flink.

| Producer options | Replay behavior |
| --- | --- |
| `--sort-event-time --rate 500` | Sort the selected rows by event time and send them at 500 transactions per second. |
| `--speed 3600` | Sort by event time and replay historical gaps at 3,600× speed. One historical hour takes one wall-clock second. Rows in the same source minute have no simulated gap. |

Omit `--limit` to replay the whole file.

## Hourly features

Flink computes a separate set of **hourly event-time aggregates** by dataset, account and currency:

| Streaming feature | How it is calculated |
| --- | --- |
| Incoming / outgoing count and amount | Count incoming / outgoing movements and sum their received / paid amounts in the corresponding currency. Self-transfers contribute in both directions. |
| Net inflow | Incoming amount minus outgoing amount for the same account, currency and window. |
| Average / minimum / maximum amount | Calculated separately for incoming and outgoing transactions. The average uses eight decimal places. When a direction has no transactions, all three values are NULL. |
| Fan-in / fan-out | Count distinct external senders / receivers in the window, excluding self-transfers. |

Apply `flink/schema.sql` before submitting the updated job. New feature rows use version `hourly-v2`; existing `hourly-v1` rows remain unchanged and do not contain the new statistics.

## Event time and recovery

Account feature windows are one hour; alert windows default to one hour and can be configured. The live job uses a one-minute watermark and five minutes of allowed lateness. Eligible late events update results; later movements are recorded in `late_transaction_movements` and do not automatically rebuild windows. A short replay may not advance the watermark enough to close a window. Raw Writer keeps the first transaction per ID, and both processing paths record conflicting duplicates. Flink's first-seen state grows with unique IDs; window state also grows with distinct counterparties.

Checkpoints are stored in `volume/flink/`. The local cluster has no JobManager high availability: after a full cluster restart, submit a fresh job. Complete retained Kafka history is required to reconstruct state. Idempotent writes do not establish end-to-end exactly-once delivery.

For a finite Kafka snapshot with unordered historical input, submit the bounded SQL job instead:

```bash
docker compose run --rm flink-submit latest-offset
```

It finishes after processing the captured offsets. See [Flink](../flink/README.md) for the components and job modes.

## Inspect and stop

```bash
docker compose exec postgres psql -U aml_user -d aml_db \
  -c "SELECT count(*) FROM transactions; SELECT count(*) FROM account_window_features; SELECT count(*) FROM risk_alerts;"
docker compose logs --tail 50 raw-writer
docker compose stop
```

Stopping preserves containers and data under `volume/`. To delete this project's transaction data, alerts, features, scores, investigation cases and queue entries, Kafka progress and Flink state, stop producers first and run `python scripts/reset_streaming.py --yes`; add `--stop` to leave services stopped. This reset is destructive. It preserves the source CSVs and database schema. Submit a new Flink job explicitly when resuming.

## Alert priorities

The alert page groups saved rule crossings by dataset, bank, account, currency, event-time window and saved settings revision. Fixed templates classify concentration, distribution, concentration with distribution, and high-turnover concentration with distribution. The highest enabled matching template determines the displayed priority; single signals default to low. These are experimental investigation priorities, not confirmed crime. The same-hour combination does not establish transaction order or common funds.

The page lets an analyst enable templates and change their priority. These changes reclassify displayed groups using the saved rule alerts. The threshold and alert-window form saves settings for the next submitted live Flink job and does not restart a running job. When no settings have been saved, the job uses its environment variables. Saved settings take precedence after submission. Run `flink/schema.sql` when upgrading an existing database. The alert window may differ from the separate one-hour account feature window. The latest matching event anchors a manual Agent investigation, while the evidence list retains all grouped signals. Queue priority follows the selected group's current priority.
