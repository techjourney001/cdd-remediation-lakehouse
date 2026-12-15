# CDD Remediation (simulated) – Databricks

A rebuild, with simulated data, of a Customer Due Diligence remediation project I worked on at KPMG
for a major UK bank (2023). All data is fictional.

## Business problem
A bank must hold complete, up-to-date information on every customer. Over time, records go out of date,
fields go missing and reviews fall overdue. The remediation team needs to know **who is in scope, what is
missing, and where the money-laundering risk is**, so they can prioritise reviews.

## Architecture
```
CSV files (simulated) ──► Volume /Volumes/workspace/cdd/raw
        │
        ▼
 BRONZE  raw tables, all text, audit columns             (01_ingest_and_clean)
        ▼
 SILVER  typed, blanks → NULL, standardised addresses,    (01_ingest_and_clean)
         duplicates detected and linked
        ▼
 GOLD    population · data quality · MDR gaps ·           (02_cdd_analysis)
         transaction flags · review priority
         entity links (simplified Quantexa-style network) (03_entity_links)
        ▼
 Databricks dashboard (dashboard_queries.sql)  /  Power BI

 Orchestration: Airflow DAG triggers the Databricks Job on a schedule,
 then runs data quality gates (see airflow/README.md)
```

## The four analyses
1. **Population** – which customers are overdue for review, given their risk rating (High 12, Medium 24, Low 36 months).
2. **Data quality** – completeness of key fields and duplicate records.
3. **MDR** – each customer checked against minimum data requirements; gaps listed per customer.
4. **Transactions** – structuring-like payments, high-risk country payments, unusually large payments.

Output: `gold_customer_review_priority`, an explainable score and tier per customer – the remediation team's work queue.

## How to run (Databricks Free Edition)
1. Workspace → Import → upload the three notebooks in `notebooks/`.
2. Open `01_ingest_and_clean`, run the **first cell** (creates schema `cdd` and volume `raw`).
3. Catalog → workspace → cdd → Volumes → raw → **Upload** `customers.csv`, `beneficial_owners.csv`, `transactions.csv`.
4. Run all of notebook 01, then 02, then 03.
5. Compare with `EXPECTED_RESULTS.md`.
6. New → Dashboard → add the queries in `dashboard_queries.sql`.
7. Optional: schedule and orchestrate with Airflow – see `airflow/README.md`.

## Interview story (STAR)
- **Situation:** CDD remediation programme for a major UK bank; records needed review to meet regulatory requirements and identify money-laundering risk.
- **Task:** extract, process and analyse customer and transaction data so the team knew who needed review, what was missing and where the risks were.
- **Action:** population, data quality, MDR and transaction analysis in SQL and Python; then a Quantexa proof of concept linking customers, companies and transactions into a network.
- **Result:** a clear picture of the population, data gaps and higher-risk customers, so reviews could be prioritised.

## Next: AI agent version
An agent that reads a customer's gold record and drafts a short case note: what's missing, which flags fired, and what the analyst should check first.

## Lessons learned
Problems hit while building this project and how they were fixed: [docs/LESSONS_LEARNED.md](docs/LESSONS_LEARNED.md)
