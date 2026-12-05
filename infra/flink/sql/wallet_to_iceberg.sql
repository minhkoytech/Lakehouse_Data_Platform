-- E-wallet CDC: Debezium topics (Avro) -> Iceberg tables lake.wallet.*, as one Flink job.
--
-- Exactly-once into Iceberg: Kafka offsets are part of Flink's checkpoint, and the Iceberg
-- sink commits on that same checkpoint. Debezium itself is at-least-once (a crashed Connect
-- worker replays events); the tables are written in upsert mode, keyed by the primary key, so
-- a replayed event overwrites the same row instead of adding a duplicate.
--
-- PII: full names never leave the source database; phone numbers arrive masked plus a salted
-- SHA-256 (the salt is substituted by submit.sh from the PII_SALT environment variable).

SET 'pipeline.name' = 'wallet-cdc-to-iceberg';
SET 'table.local-time-zone' = 'UTC';
SET 'execution.checkpointing.interval' = '30s';

CREATE CATALOG lake WITH (
    'type' = 'iceberg',
    'catalog-type' = 'rest',
    'uri' = 'http://iceberg-rest:8181',
    'warehouse' = 's3://warehouse/',
    'io-impl' = 'org.apache.iceberg.aws.s3.S3FileIO',
    's3.endpoint' = 'http://object-store:9000',
    's3.path-style-access' = 'true'
);

CREATE DATABASE IF NOT EXISTS lake.wallet;

-- ---------------------------------------------------------------- Iceberg targets
-- format-version 2 + primary key + write.upsert.enabled: every insert or update of a key
-- replaces the previous row (equality delete + insert); a delete removes it.
-- Every commit writes a new metadata.json; keep the last 20 and delete older ones on commit,
-- or a table gains 2,880 of them a day. (Tables created before this setting got it with
-- Trino: ALTER TABLE ... SET PROPERTIES delete_after_commit_enabled = true,
-- max_previous_versions = 20.)

CREATE TABLE IF NOT EXISTS lake.wallet.users (
    user_id      BIGINT NOT NULL,
    phone_masked STRING,
    phone_hash   STRING,
    kyc_level    INT,
    created_at   TIMESTAMP_LTZ(6),
    updated_at   TIMESTAMP_LTZ(6),
    PRIMARY KEY (user_id) NOT ENFORCED
) WITH (
    'format-version' = '2', 'write.upsert.enabled' = 'true',
    'write.metadata.delete-after-commit.enabled' = 'true',
    'write.metadata.previous-versions-max' = '20'
);

CREATE TABLE IF NOT EXISTS lake.wallet.wallets (
    wallet_id    BIGINT NOT NULL,
    user_id      BIGINT,
    currency     STRING,
    balance      DECIMAL(18, 0),
    status       STRING,
    created_at   TIMESTAMP_LTZ(6),
    updated_at   TIMESTAMP_LTZ(6),
    PRIMARY KEY (wallet_id) NOT ENFORCED
) WITH (
    'format-version' = '2', 'write.upsert.enabled' = 'true',
    'write.metadata.delete-after-commit.enabled' = 'true',
    'write.metadata.previous-versions-max' = '20'
);

CREATE TABLE IF NOT EXISTS lake.wallet.merchants (
    merchant_id  BIGINT NOT NULL,
    name         STRING,
    category     STRING,
    created_at   TIMESTAMP_LTZ(6),
    PRIMARY KEY (merchant_id) NOT ENFORCED
) WITH (
    'format-version' = '2', 'write.upsert.enabled' = 'true',
    'write.metadata.delete-after-commit.enabled' = 'true',
    'write.metadata.previous-versions-max' = '20'
);

CREATE TABLE IF NOT EXISTS lake.wallet.transactions (
    txn_id          STRING NOT NULL,
    idempotency_key STRING,
    txn_type        STRING,
    from_wallet_id  BIGINT,
    to_wallet_id    BIGINT,
    merchant_id     BIGINT,
    refund_of       STRING,
    amount          DECIMAL(18, 0),
    status          STRING,
    failure_reason  STRING,
    channel         STRING,
    created_at      TIMESTAMP_LTZ(6),
    updated_at      TIMESTAMP_LTZ(6),
    PRIMARY KEY (txn_id) NOT ENFORCED
) WITH (
    'format-version' = '2', 'write.upsert.enabled' = 'true',
    'write.metadata.delete-after-commit.enabled' = 'true',
    'write.metadata.previous-versions-max' = '20'
);

CREATE TABLE IF NOT EXISTS lake.wallet.ledger_entries (
    entry_id     BIGINT NOT NULL,
    txn_id       STRING,
    account      STRING,
    wallet_id    BIGINT,
    amount       DECIMAL(18, 0),
    created_at   TIMESTAMP_LTZ(6),
    PRIMARY KEY (entry_id) NOT ENFORCED
) WITH (
    'format-version' = '2', 'write.upsert.enabled' = 'true',
    'write.metadata.delete-after-commit.enabled' = 'true',
    'write.metadata.previous-versions-max' = '20'
);

-- ---------------------------------------------------------------- Kafka sources
-- One table per Debezium topic. TIMESTAMPTZ columns arrive as ISO-8601 strings
-- (io.debezium.time.ZonedTimestamp, e.g. 2026-12-03T05:32:01.123839Z) and are converted below.
-- group-offsets: after a full restart the job resumes from the offsets of its last checkpoint.

CREATE TEMPORARY TABLE src_users (
    user_id BIGINT, phone STRING, full_name STRING, kyc_level SMALLINT,
    created_at STRING, updated_at STRING,
    PRIMARY KEY (user_id) NOT ENFORCED
) WITH (
    'connector' = 'kafka', 'topic' = 'wallet.public.users',
    'properties.bootstrap.servers' = 'redpanda:9092', 'properties.group.id' = 'flink-wallet-iceberg',
    'scan.startup.mode' = 'group-offsets', 'properties.auto.offset.reset' = 'earliest',
    'format' = 'debezium-avro-confluent', 'debezium-avro-confluent.url' = 'http://redpanda:8081'
);

CREATE TEMPORARY TABLE src_wallets (
    wallet_id BIGINT, user_id BIGINT, currency STRING, balance DECIMAL(18, 0), status STRING,
    created_at STRING, updated_at STRING,
    PRIMARY KEY (wallet_id) NOT ENFORCED
) WITH (
    'connector' = 'kafka', 'topic' = 'wallet.public.wallets',
    'properties.bootstrap.servers' = 'redpanda:9092', 'properties.group.id' = 'flink-wallet-iceberg',
    'scan.startup.mode' = 'group-offsets', 'properties.auto.offset.reset' = 'earliest',
    'format' = 'debezium-avro-confluent', 'debezium-avro-confluent.url' = 'http://redpanda:8081'
);

CREATE TEMPORARY TABLE src_merchants (
    merchant_id BIGINT, name STRING, category STRING, created_at STRING,
    PRIMARY KEY (merchant_id) NOT ENFORCED
) WITH (
    'connector' = 'kafka', 'topic' = 'wallet.public.merchants',
    'properties.bootstrap.servers' = 'redpanda:9092', 'properties.group.id' = 'flink-wallet-iceberg',
    'scan.startup.mode' = 'group-offsets', 'properties.auto.offset.reset' = 'earliest',
    'format' = 'debezium-avro-confluent', 'debezium-avro-confluent.url' = 'http://redpanda:8081'
);

CREATE TEMPORARY TABLE src_transactions (
    txn_id STRING, idempotency_key STRING, txn_type STRING, from_wallet_id BIGINT,
    to_wallet_id BIGINT, merchant_id BIGINT, refund_of STRING, amount DECIMAL(18, 0),
    status STRING, failure_reason STRING, created_at STRING, updated_at STRING, channel STRING,
    PRIMARY KEY (txn_id) NOT ENFORCED
) WITH (
    'connector' = 'kafka', 'topic' = 'wallet.public.transactions',
    'properties.bootstrap.servers' = 'redpanda:9092', 'properties.group.id' = 'flink-wallet-iceberg',
    'scan.startup.mode' = 'group-offsets', 'properties.auto.offset.reset' = 'earliest',
    'format' = 'debezium-avro-confluent', 'debezium-avro-confluent.url' = 'http://redpanda:8081'
);

CREATE TEMPORARY TABLE src_ledger_entries (
    entry_id BIGINT, txn_id STRING, account STRING, wallet_id BIGINT, amount DECIMAL(18, 0),
    created_at STRING,
    PRIMARY KEY (entry_id) NOT ENFORCED
) WITH (
    'connector' = 'kafka', 'topic' = 'wallet.public.ledger_entries',
    'properties.bootstrap.servers' = 'redpanda:9092', 'properties.group.id' = 'flink-wallet-iceberg',
    'scan.startup.mode' = 'group-offsets', 'properties.auto.offset.reset' = 'earliest',
    'format' = 'debezium-avro-confluent', 'debezium-avro-confluent.url' = 'http://redpanda:8081'
);

-- ---------------------------------------------------------------- the job
EXECUTE STATEMENT SET
BEGIN

INSERT INTO lake.wallet.users
SELECT
    user_id,
    CONCAT(SUBSTR(phone, 1, 2), '******', SUBSTR(phone, 9, 2)),
    SHA256(CONCAT('__PII_SALT__', phone)),
    CAST(kyc_level AS INT),
    CAST(CAST(REPLACE(REPLACE(created_at, 'T', ' '), 'Z', '') AS TIMESTAMP(6)) AS TIMESTAMP_LTZ(6)),
    CAST(CAST(REPLACE(REPLACE(updated_at, 'T', ' '), 'Z', '') AS TIMESTAMP(6)) AS TIMESTAMP_LTZ(6))
FROM src_users;

INSERT INTO lake.wallet.wallets
SELECT
    wallet_id, user_id, currency, balance, status,
    CAST(CAST(REPLACE(REPLACE(created_at, 'T', ' '), 'Z', '') AS TIMESTAMP(6)) AS TIMESTAMP_LTZ(6)),
    CAST(CAST(REPLACE(REPLACE(updated_at, 'T', ' '), 'Z', '') AS TIMESTAMP(6)) AS TIMESTAMP_LTZ(6))
FROM src_wallets;

INSERT INTO lake.wallet.merchants
SELECT
    merchant_id, name, category,
    CAST(CAST(REPLACE(REPLACE(created_at, 'T', ' '), 'Z', '') AS TIMESTAMP(6)) AS TIMESTAMP_LTZ(6))
FROM src_merchants;

INSERT INTO lake.wallet.transactions
SELECT
    txn_id, idempotency_key, txn_type, from_wallet_id, to_wallet_id, merchant_id, refund_of,
    amount, status, failure_reason, channel,
    CAST(CAST(REPLACE(REPLACE(created_at, 'T', ' '), 'Z', '') AS TIMESTAMP(6)) AS TIMESTAMP_LTZ(6)),
    CAST(CAST(REPLACE(REPLACE(updated_at, 'T', ' '), 'Z', '') AS TIMESTAMP(6)) AS TIMESTAMP_LTZ(6))
FROM src_transactions;

INSERT INTO lake.wallet.ledger_entries
SELECT
    entry_id, txn_id, account, wallet_id, amount,
    CAST(CAST(REPLACE(REPLACE(created_at, 'T', ' '), 'Z', '') AS TIMESTAMP(6)) AS TIMESTAMP_LTZ(6))
FROM src_ledger_entries;

END;
