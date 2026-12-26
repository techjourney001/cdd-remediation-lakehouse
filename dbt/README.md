# dbt: gold layer for the CDD remediation pipeline

The PySpark notebooks build bronze and silver. dbt builds the gold layer in SQL, with tests.

```
source (silver tables) → staging (views) → intermediate (views) → marts (tables)
                         stg_customers       int_population        mart_customer_review_priority
                         stg_beneficial_...  int_mdr_gaps          mart_dq_summary
                         stg_transactions    int_txn_flags
```

## Tests
- **Generic tests:** unique, not_null, accepted_values, relationships
- **assert_parity_with_notebook_gold:** the dbt review queue matches the PySpark notebook tier by tier
- **assert_duplicate_rate_below_5_percent:** data quality gate on duplicate customers

## Run
    dbt debug
    dbt run
    dbt test
    dbt docs generate
    dbt docs serve
