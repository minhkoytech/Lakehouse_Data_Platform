-- Real-time e-wallet analytics in ClickHouse (runs once, when the data volume is created).
--
-- wallet.analytics.transactions (Kafka, JSON from the Flink feed job)
--   -> wallet.transactions_queue (Kafka engine: a consumer, not storage)
--   -> wallet.transactions_mv     (materialized view, fires on every consumed block)
--   -> wallet.transactions        (ReplacingMergeTree: the actual table)
-- Messages that do not parse go to wallet.transactions_errors instead of being lost.

CREATE DATABASE IF NOT EXISTS wallet;

-- One row per completed transaction. Upstream delivery is at-least-once, so a transaction
-- can arrive twice; rows with the same sorting key collapse in background merges, and
-- queries that need exact numbers read the table with FINAL.
CREATE TABLE IF NOT EXISTS wallet.transactions
(
    txn_id          String,
    txn_type        LowCardinality(String),
    status          LowCardinality(String),
    failure_reason  LowCardinality(Nullable(String)),
    amount          Decimal(18, 0),
    from_wallet_id  Nullable(Int64),
    to_wallet_id    Nullable(Int64),
    merchant_id     Nullable(Int64),
    channel         LowCardinality(Nullable(String)),
    created_at      DateTime64(6, 'UTC'),
    -- When ClickHouse stored the row: created_at -> ingested_at is the end-to-end latency
    -- (Postgres commit, Debezium, Kafka, Flink, Kafka, ClickHouse).
    ingested_at     DateTime64(3, 'UTC'),
    kafka_offset    UInt64
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMMDD(created_at)
ORDER BY (created_at, txn_id);

CREATE TABLE IF NOT EXISTS wallet.transactions_queue
(
    txn_id          String,
    txn_type        String,
    status          String,
    failure_reason  Nullable(String),
    amount          Decimal(18, 0),
    from_wallet_id  Nullable(Int64),
    to_wallet_id    Nullable(Int64),
    merchant_id     Nullable(Int64),
    channel         Nullable(String),
    created_at      DateTime64(6, 'UTC')
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'redpanda:9092',
    kafka_topic_list = 'wallet.analytics.transactions',
    kafka_group_name = 'clickhouse-wallet',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1,
    -- Unparseable messages fill _error/_raw_message instead of stopping the consumer.
    kafka_handle_error_mode = 'stream',
    -- Flush consumed rows every second (default 7.5 s) for a live dashboard.
    kafka_flush_interval_ms = 1000;

CREATE MATERIALIZED VIEW IF NOT EXISTS wallet.transactions_mv TO wallet.transactions AS
SELECT
    txn_id, txn_type, status, failure_reason, amount, from_wallet_id, to_wallet_id,
    merchant_id, channel, created_at,
    now64(3) AS ingested_at,
    _offset AS kafka_offset
FROM wallet.transactions_queue
WHERE length(_error) = 0;

CREATE TABLE IF NOT EXISTS wallet.transactions_errors
(
    topic       String,
    partition   UInt64,
    offset      UInt64,
    raw_message String,
    error       String,
    seen_at     DateTime DEFAULT now()
)
ENGINE = MergeTree
ORDER BY seen_at;

CREATE MATERIALIZED VIEW IF NOT EXISTS wallet.transactions_errors_mv TO wallet.transactions_errors AS
SELECT
    _topic AS topic, _partition AS partition, _offset AS offset,
    _raw_message AS raw_message, _error AS error
FROM wallet.transactions_queue
WHERE length(_error) > 0;
