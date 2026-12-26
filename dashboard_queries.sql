-- Databricks dashboard: create a new Dashboard, add each query as a dataset, then add a visual.
-- Page 1: Population
SELECT customer_type, risk_rating, COUNT(*) AS customers, SUM(CAST(review_overdue AS INT)) AS overdue
FROM workspace.cdd.gold_population GROUP BY ALL ORDER BY ALL;

-- Page 2: Data quality
SELECT check, failing_records, total_records, fail_rate FROM workspace.cdd.gold_dq_summary;

-- Page 3: MDR gaps by type of gap
SELECT gap, COUNT(*) AS customers
FROM workspace.cdd.gold_mdr_gaps LATERAL VIEW explode(split(mdr_gaps, ', ')) AS gap
WHERE mdr_gap_count > 0 GROUP BY gap ORDER BY customers DESC;

-- Page 4: Transaction flags
SELECT SUM(flag_structuring) AS structuring_customers,
       SUM(CASE WHEN high_risk_country_txns > 0 THEN 1 ELSE 0 END) AS high_risk_country_customers,
       SUM(CASE WHEN large_txns > 0 THEN 1 ELSE 0 END) AS large_txn_customers
FROM workspace.cdd.gold_txn_flags;

-- Page 5: Review priority (the remediation team's work queue)
SELECT priority_tier, COUNT(*) AS customers FROM workspace.cdd.gold_customer_review_priority GROUP BY ALL ORDER BY ALL;
SELECT customer_id, name, customer_type, risk_rating, priority_score, mdr_gaps, flag_structuring, high_risk_country_txns
FROM workspace.cdd.gold_customer_review_priority WHERE priority_tier = '1 - Urgent' ORDER BY priority_score DESC;
