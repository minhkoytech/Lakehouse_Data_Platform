-- Fraud alerts from the Flink job wallet-fraud-alerts (topic wallet.fraud.alerts, JSON).
-- Same pattern as 01-wallet.sql: Kafka engine -> materialized view -> ReplacingMergeTree.
-- alert_id is deterministic, so a replayed alert collapses into the original.

CREATE TABLE IF NOT EXISTS wallet.fraud_alerts
(
    alert_id        String,
    rule            LowCardinality(String),
    wallet_id       Int64,
    txn_count       UInt32,
    total_amount    Decimal(18, 0),
    first_txn_id    String,
    first_event_at  DateTime64(3, 'UTC'),
    last_event_at   DateTime64(3, 'UTC'),
    detected_at     DateTime64(3, 'UTC'),
    ingested_at     DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(first_event_at)
ORDER BY alert_id;

CREATE TABLE IF NOT EXISTS wallet.fraud_alerts_queue
(
    alert_id        String,
    rule            String,
    wallet_id       Int64,
    txn_count       UInt32,
    total_amount    Decimal(18, 0),
    first_txn_id    String,
    first_event_at  DateTime64(3, 'UTC'),
    last_event_at   DateTime64(3, 'UTC'),
    detected_at     DateTime64(3, 'UTC')
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'redpanda:9092',
    kafka_topic_list = 'wallet.fraud.alerts',
    kafka_group_name = 'clickhouse-wallet-fraud',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1,
    kafka_handle_error_mode = 'stream',
    kafka_flush_interval_ms = 1000;

CREATE MATERIALIZED VIEW IF NOT EXISTS wallet.fraud_alerts_mv TO wallet.fraud_alerts AS
SELECT
    alert_id, rule, wallet_id, txn_count, total_amount, first_txn_id,
    first_event_at, last_event_at, detected_at,
    now64(3) AS ingested_at
FROM wallet.fraud_alerts_queue
WHERE length(_error) = 0;

-- Unparseable alerts land next to unparseable transactions (the topic column tells them apart).
CREATE MATERIALIZED VIEW IF NOT EXISTS wallet.fraud_alerts_errors_mv TO wallet.transactions_errors AS
SELECT
    _topic AS topic, _partition AS partition, _offset AS offset,
    _raw_message AS raw_message, _error AS error
FROM wallet.fraud_alerts_queue
WHERE length(_error) > 0;
