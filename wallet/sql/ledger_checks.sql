-- Invariants of the wallet database. Every query must return 0 rows.

-- 1. Each succeeded transaction's ledger entries sum to zero (double entry).
SELECT txn_id, sum(amount) AS imbalance
FROM ledger_entries
GROUP BY txn_id
HAVING sum(amount) <> 0;

-- 2. Every wallet balance equals the sum of its ledger entries.
SELECT w.wallet_id, w.balance, coalesce(l.total, 0) AS ledger_total
FROM wallets AS w
LEFT JOIN (SELECT wallet_id, sum(amount) AS total FROM ledger_entries GROUP BY wallet_id) AS l
    ON l.wallet_id = w.wallet_id
WHERE w.balance <> coalesce(l.total, 0);

-- 3. Ledger entries exist for succeeded transactions only.
SELECT t.txn_id, t.status, count(l.entry_id) AS entries
FROM transactions AS t
LEFT JOIN ledger_entries AS l ON l.txn_id = t.txn_id
GROUP BY t.txn_id, t.status
HAVING (t.status = 'succeeded') <> (count(l.entry_id) > 0);
