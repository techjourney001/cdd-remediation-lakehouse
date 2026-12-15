# Simulated data generators

Standard-library Python only (no installs needed). Fixed random seed, so every run gives the same data.

    cd data_generators
    python run_all.py

CSV files are written to `../data/<project>/`. Each dataset contains deliberate problems
(duplicates, missing values, messy IDs, mismatches) so the pipelines have something real to fix.

| Script | Project | Files |
|---|---|---|
| gen_01_contract_reconciliation.py | 1. Contract reconciliation (Databricks) | contracts, system_payments, fx_rates |
| gen_03_teradata_migration.py | 3. Teradata → Snowflake | campaigns, ad_performance_daily, legacy_results |
| gen_04_cdd_remediation.py | 4. CDD remediation (Fabric / Power BI) | customers, beneficial_owners, transactions |
| gen_06_energy_data_quality.py | 6. Data quality agent | accounts, invoices, meter_readings, dq_rules_plain_english |

All names, companies and figures are fictional.
