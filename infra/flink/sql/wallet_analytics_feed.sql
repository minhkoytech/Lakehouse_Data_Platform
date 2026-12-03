-- E-wallet analytics feed: completed transactions from the CDC topic, as flat JSON for
-- ClickHouse (topic wallet.analytics.transactions, keyed by txn_id).
--
-- A transaction enters the CDC stream as 'pending' and is updated to 'succeeded' or 'failed'
-- in the same database transaction. Only that final state is useful for analytics, so the job
-- keeps rows whose status is final. The sink is upsert-kafka: one key per transaction, so a
-- replayed event becomes another copy of the same key, which ClickHouse's ReplacingMergeTree
-- collapses.
--
-- Its own consumer group, starting from the earliest offset: the feed carries the full
-- history, independently of the Iceberg job.

SET 'pipeline.name' = 'wallet-analytics-feed';
SET 'table.local-time-zone' = 'UTC';
SET 'execution.checkpointing.interval' = '30s';

CREATE TEMPORARY TABLE src_transactions (
    txn_id STRING, idempotency_key STRING, txn_type STRING, from_wallet_id BIGINT,
    to_wallet_id BIGINT, merchant_id BIGINT, refund_of STRING, amount DECIMAL(18, 0),
    status STRING, failure_reason STRING, created_at STRING, updated_at STRING, channel STRING,
    PRIMARY KEY (txn_id) NOT ENFORCED
) WITH (
    'connector' = 'kafka', 'topic' = 'wallet.public.transactions',
    'properties.bootstrap.servers' = 'redpanda:9092', 'properties.group.id' = 'flink-wallet-analytics',
    'scan.startup.mode' = 'group-offsets', 'properties.auto.offset.reset' = 'earliest',
    'format' = 'debezium-avro-confluent', 'debezium-avro-confluent.url' = 'http://redpanda:8081'
);

CREATE TEMPORARY TABLE feed_transactions (
    txn_id          STRING,
    txn_type        STRING,
    status          STRING,
    failure_reason  STRING,
    amount          DECIMAL(18, 0),
    from_wallet_id  BIGINT,
    to_wallet_id    BIGINT,
    merchant_id     BIGINT,
    channel         STRING,
    created_at      STRING,
    PRIMARY KEY (txn_id) NOT ENFORCED
) WITH (
    'connector' = 'upsert-kafka',
    'topic' = 'wallet.analytics.transactions',
    'properties.bootstrap.servers' = 'redpanda:9092',
    'key.format' = 'json',
    'value.format' = 'json',
    -- 366000, not 3.66E+5: ClickHouse parses it straight into Decimal(18, 0).
    'value.json.encode.decimal-as-plain-number' = 'true'
);

INSERT INTO feed_transactions
SELECT
    txn_id, txn_type, status, failure_reason, amount, from_wallet_id, to_wallet_id,
    merchant_id, channel,
    -- Debezium's ISO-8601 UTC string, as 'YYYY-MM-DD hh:mm:ss.ffffff' for DateTime64.
    REPLACE(REPLACE(created_at, 'T', ' '), 'Z', '')
FROM src_transactions
WHERE status IN ('succeeded', 'failed');
