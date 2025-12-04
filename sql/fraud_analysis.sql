SELECT type, total_txn, fraud_txn, ROUND(fraud_rate*100,2) AS fraud_rate_pct
FROM fraud_stats
ORDER BY fraud_rate_pct DESC;
