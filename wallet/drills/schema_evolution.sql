-- Drill: a DBA adds a column while traffic is flowing.
-- Expected: Debezium picks the change up with the next event on the table, registers a new
-- schema version for wallet.public.transactions-value (an optional field with a null
-- default, so BACKWARD compatible), and the connector keeps running.
ALTER TABLE transactions ADD COLUMN IF NOT EXISTS channel VARCHAR(10);
