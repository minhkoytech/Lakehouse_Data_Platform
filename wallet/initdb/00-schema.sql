-- E-wallet OLTP schema (runs once, when the wallet-db volume is first created).
-- Money is VND in whole units: NUMERIC(18, 0), never floating point.

CREATE TABLE users (
    user_id     BIGSERIAL PRIMARY KEY,
    phone       VARCHAR(15) NOT NULL UNIQUE,  -- PII: masked before it reaches the lakehouse
    full_name   VARCHAR(100) NOT NULL,        -- PII
    kyc_level   SMALLINT NOT NULL DEFAULT 1 CHECK (kyc_level BETWEEN 1 AND 3),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE wallets (
    wallet_id   BIGSERIAL PRIMARY KEY,
    user_id     BIGINT NOT NULL REFERENCES users (user_id),
    currency    CHAR(3) NOT NULL DEFAULT 'VND',
    balance     NUMERIC(18, 0) NOT NULL DEFAULT 0 CHECK (balance >= 0),
    status      VARCHAR(10) NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'frozen')),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE merchants (
    merchant_id BIGSERIAL PRIMARY KEY,
    name        VARCHAR(100) NOT NULL,
    category    VARCHAR(30) NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE transactions (
    txn_id          UUID PRIMARY KEY,
    -- The client sends the same key when it retries; the unique index turns a retry into a
    -- no-op instead of a second payment.
    idempotency_key VARCHAR(64) NOT NULL UNIQUE,
    txn_type        VARCHAR(10) NOT NULL CHECK (txn_type IN ('topup', 'p2p', 'payment', 'refund')),
    from_wallet_id  BIGINT REFERENCES wallets (wallet_id),
    to_wallet_id    BIGINT REFERENCES wallets (wallet_id),
    merchant_id     BIGINT REFERENCES merchants (merchant_id),
    refund_of       UUID REFERENCES transactions (txn_id),
    amount          NUMERIC(18, 0) NOT NULL CHECK (amount > 0),
    status          VARCHAR(10) NOT NULL CHECK (status IN ('pending', 'succeeded', 'failed')),
    failure_reason  VARCHAR(50),
    -- Added under traffic by the schema evolution drill, then read by the Flink jobs and
    -- ClickHouse; declared here so a new database matches contracts/wallet_transactions.
    channel         VARCHAR(10),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Double-entry ledger: every succeeded transaction writes entries that sum to zero.
-- Positive amount = money into the account, negative = money out.
CREATE TABLE ledger_entries (
    entry_id    BIGSERIAL PRIMARY KEY,
    txn_id      UUID NOT NULL REFERENCES transactions (txn_id),
    account     VARCHAR(40) NOT NULL,  -- wallet:<id>, merchant:<id> or external:bank
    wallet_id   BIGINT REFERENCES wallets (wallet_id),
    amount      NUMERIC(18, 0) NOT NULL CHECK (amount <> 0),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX ledger_entries_txn_idx ON ledger_entries (txn_id);
CREATE INDEX ledger_entries_wallet_idx ON ledger_entries (wallet_id);
CREATE INDEX transactions_created_idx ON transactions (created_at);

-- CDC: updates and deletes carry the full previous row (e.g. balance before and after), not
-- only the key. Flink's Debezium format needs this "before" image to turn an update into a
-- retraction plus a new row; it fails on update events without it.
ALTER TABLE users REPLICA IDENTITY FULL;
ALTER TABLE wallets REPLICA IDENTITY FULL;
ALTER TABLE merchants REPLICA IDENTITY FULL;
ALTER TABLE transactions REPLICA IDENTITY FULL;
ALTER TABLE ledger_entries REPLICA IDENTITY FULL;

-- Created here by the table owner, so the Debezium user needs no CREATE privilege
-- (publication.autocreate.mode=disabled in the connector).
CREATE PUBLICATION wallet_cdc FOR TABLE users, wallets, merchants, transactions, ledger_entries;
