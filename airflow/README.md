# Orchestrating the CDD pipeline with Airflow

Databricks does the processing; Airflow schedules it, triggers it and runs data quality gates afterwards.

```
Airflow (local, Astro CLI)                       Databricks
┌──────────────────────────┐   REST API   ┌──────────────────────────────────┐
│ run_cdd_job ─────────────┼─────────────►│ Job "cdd_remediation"            │
│     │                    │              │  01_ingest_and_clean → 02 → 03   │
│     ├─► check_output_rows│── SQL ──────►│ gold_customer_review_priority    │
│     └─► check_duplicates │── SQL ──────►│ silver_customers                 │
└──────────────────────────┘              └──────────────────────────────────┘
```

## 1. The Databricks Job (in Databricks)
The job `cdd_remediation` is created by the CD workflow (Databricks Asset Bundles, prod target).
Open Jobs & Pipelines → `cdd_remediation` and copy its **Job ID** from Job details.

## 2. Get connection details (in Databricks)
- **Workspace URL**: the address in your browser, e.g. `https://xxxx.cloud.databricks.com`.
- **Personal access token**: Settings → Developer → Access tokens → Generate new token. Treat it like a password; never commit it to GitHub.
- **SQL warehouse HTTP path**: SQL Warehouses → your serverless warehouse → Connection details → HTTP path.

## 3. Run Airflow locally (on your PC)
Needs **Docker Desktop**. The easiest way is the Astro CLI:

    winget install -e --id Astronomer.Astro
    mkdir airflow-local && cd airflow-local
    astro dev init
    # copy dags/cdd_remediation_dag.py into ./dags
    # add the line from requirements.txt into ./requirements.txt
    astro dev start

Docker Desktop must be open with **Engine running**. Airflow opens at http://localhost:8080.

## 4. Configure Airflow (in the Airflow UI)
- Admin → Connections → `databricks_default`: Connection type **Databricks**, Host = workspace URL, Password = token,
  Extra = `{"http_path": "/sql/1.0/warehouses/<id>"}`.
- Admin → Variables: `cdd_job_id` = your Job ID.

## 5. Run it
Unpause the DAG and click **Trigger** (unpausing also starts a run for the latest scheduled time). Take screenshots of the Graph view (all tasks green) for `evidence/`.

## If something doesn't work
- If Free Edition doesn't allow tokens or API access, keep the scheduling in **Databricks Jobs** itself
  (add a schedule to the job) and keep this DAG in the repo as the design for a full workspace.
- `assert_true` failing means the data quality gate did its job: check the message in the task log.
