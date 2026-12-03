-- Real-time fraud rules over completed wallet transactions, as complex event processing
-- (MATCH_RECOGNIZE) on event time. Alerts go to Kafka topic wallet.fraud.alerts (JSON), which
-- ClickHouse consumes.
--
--   velocity_p2p     5 outgoing P2P transfers from one wallet within 1 minute
--   topup_drain      a top-up of at least 3 million VND, then an outgoing P2P of at least 80%
--                    of it within 3 minutes (a mule account cashing out)
--   failed_attempts  3 failed debits of at least 10 million VND from one wallet within 1 minute
--                    (someone probing how much a taken-over wallet will let out)
--
-- failed_attempts first counted failed debits of any amount. Over 133,000 normal transactions
-- it raised 10 alerts on 9 wallets, none of them fraud: users of a near-empty wallet retrying a
-- payment. The amount floor keeps the rule on attempts no ordinary payment comes near.
--
-- Input is the analytics feed (one row per completed transaction, append-only), not the CDC
-- changelog: MATCH_RECOGNIZE needs an append-only stream with an event-time attribute.
-- alert_id is derived from the rule, the wallet and the first transaction of the match, so a
-- replayed alert keeps its id and ClickHouse collapses the copies.

SET 'pipeline.name' = 'wallet-fraud-alerts';
SET 'table.local-time-zone' = 'UTC';
SET 'execution.checkpointing.interval' = '30s';
-- A partition without traffic must not hold the watermark (and every alert) back.
SET 'table.exec.source.idle-timeout' = '30 s';

CREATE TEMPORARY TABLE feed (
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
    event_time AS CAST(created_at AS TIMESTAMP(3)),
    -- Transactions reach the feed in commit order; 5 s covers the little reordering there is.
    WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'wallet.analytics.transactions',
    'properties.bootstrap.servers' = 'redpanda:9092',
    'properties.group.id' = 'flink-wallet-fraud',
    'scan.startup.mode' = 'group-offsets',
    'properties.auto.offset.reset' = 'earliest',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true'
);

CREATE TEMPORARY TABLE fraud_alerts (
    alert_id        STRING,
    rule            STRING,
    wallet_id       BIGINT,
    txn_count       BIGINT,
    total_amount    DECIMAL(18, 0),
    first_txn_id    STRING,
    first_event_at  STRING,
    last_event_at   STRING,
    detected_at     STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'wallet.fraud.alerts',
    'properties.bootstrap.servers' = 'redpanda:9092',
    'format' = 'json',
    'json.encode.decimal-as-plain-number' = 'true'
);

-- Each transaction as seen from the wallets it touches: money out of the sender, into the
-- receiver. The rules are per wallet.
CREATE TEMPORARY VIEW wallet_activity AS
SELECT from_wallet_id AS wallet_id, 'out' AS direction, txn_id, txn_type, status, amount, event_time
FROM feed WHERE from_wallet_id IS NOT NULL
UNION ALL
SELECT to_wallet_id AS wallet_id, 'in' AS direction, txn_id, txn_type, status, amount, event_time
FROM feed WHERE to_wallet_id IS NOT NULL;

CREATE TEMPORARY VIEW p2p_out AS
SELECT * FROM wallet_activity
WHERE direction = 'out' AND txn_type = 'p2p' AND status = 'succeeded';

CREATE TEMPORARY VIEW failed_out AS
SELECT * FROM wallet_activity
WHERE direction = 'out' AND status = 'failed';

CREATE TEMPORARY VIEW rule_matches AS
SELECT 'velocity_p2p' AS rule, wallet_id, txn_count, total_amount, first_txn_id,
       first_event_at, last_event_at
FROM p2p_out
MATCH_RECOGNIZE (
    PARTITION BY wallet_id
    ORDER BY event_time
    MEASURES
        COUNT(P.txn_id) AS txn_count,
        SUM(P.amount) AS total_amount,
        FIRST(P.txn_id) AS first_txn_id,
        FIRST(P.event_time) AS first_event_at,
        LAST(P.event_time) AS last_event_at
    ONE ROW PER MATCH
    AFTER MATCH SKIP PAST LAST ROW
    PATTERN (P{5}) WITHIN INTERVAL '1' MINUTE
    DEFINE P AS P.amount > 0
)
UNION ALL
SELECT 'failed_attempts' AS rule, wallet_id, txn_count, total_amount, first_txn_id,
       first_event_at, last_event_at
FROM failed_out
MATCH_RECOGNIZE (
    PARTITION BY wallet_id
    ORDER BY event_time
    MEASURES
        COUNT(F.txn_id) AS txn_count,
        SUM(F.amount) AS total_amount,
        FIRST(F.txn_id) AS first_txn_id,
        FIRST(F.event_time) AS first_event_at,
        LAST(F.event_time) AS last_event_at
    ONE ROW PER MATCH
    AFTER MATCH SKIP PAST LAST ROW
    PATTERN (F{3}) WITHIN INTERVAL '1' MINUTE
    DEFINE F AS F.amount >= 10000000
)
UNION ALL
SELECT 'topup_drain' AS rule, wallet_id, txn_count, total_amount, first_txn_id,
       first_event_at, last_event_at
FROM wallet_activity
MATCH_RECOGNIZE (
    PARTITION BY wallet_id
    ORDER BY event_time
    MEASURES
        CAST(2 AS BIGINT) AS txn_count,
        D.amount AS total_amount,
        T.txn_id AS first_txn_id,
        T.event_time AS first_event_at,
        D.event_time AS last_event_at
    ONE ROW PER MATCH
    AFTER MATCH SKIP PAST LAST ROW
    -- Any other activity (X) may happen between the top-up and the drain.
    PATTERN (T X*? D) WITHIN INTERVAL '3' MINUTE
    DEFINE
        T AS T.direction = 'in' AND T.txn_type = 'topup' AND T.status = 'succeeded'
             AND T.amount >= 3000000,
        D AS D.direction = 'out' AND D.txn_type = 'p2p' AND D.status = 'succeeded'
             AND D.amount >= 0.8 * T.amount
);

INSERT INTO fraud_alerts
SELECT
    SHA256(CONCAT(rule, ':', CAST(wallet_id AS STRING), ':', first_txn_id)),
    rule,
    wallet_id,
    txn_count,
    CAST(total_amount AS DECIMAL(18, 0)),
    first_txn_id,
    CAST(first_event_at AS STRING),
    CAST(last_event_at AS STRING),
    CAST(CURRENT_TIMESTAMP AS STRING)
FROM rule_matches;
