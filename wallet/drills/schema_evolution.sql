-- Drill: a DBA adds a column while traffic is flowing.
-- Expected: Debezium picks the change up with the next event on the table, registers a new
-- schema version for wallet.public.transactions-value (an optional field with a null
-- default, so BACKWARD compatible), and the connector keeps running.
--
-- The first run of this drill added `channel`, which the pipeline has carried since (it is
-- in 00-schema.sql now). device_type is the next optional column; the Flink jobs ignore it
-- until their SQL selects it, and the contract allows columns it does not list.
ALTER TABLE transactions ADD COLUMN IF NOT EXISTS device_type VARCHAR(10);
