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

## 1. Create the Databricks Job (in Databricks)
1. Jobs & Pipelines → Create → Job, name it `cdd_remediation`.
2. Add three notebook tasks in order, each depending on the previous one:
   `ingest_and_clean` (01) → `cdd_analysis` (02) → `entity_links` (03). Compute: serverless.
3. Run it once from the UI to check it works. Copy the **Job ID** from the job page.

## 2. Get connection details (in Databricks)
- **Workspace URL**: the address in your browser, e.g. `https://xxxx.cloud.databricks.com`.
- **Personal access token**: Settings → Developer → Access tokens → Generate new token. Treat it like a password; never commit it to GitHub.
- **SQL warehouse name**: SQL Warehouses → the name of your serverless warehouse.

## 3. Run Airflow locally (on your PC)
Needs **Docker Desktop**. The easiest way is the Astro CLI:

    winget install -e --id Astronomer.Astro
    mkdir airflow-local && cd airflow-local
    astro dev init
    # copy dags/cdd_remediation_dag.py into ./dags
    # add the line from requirements.txt into ./requirements.txt
    astro dev start

Airflow opens at http://localhost:8080 (user `admin`, password `admin`).

## 4. Configure Airflow (in the Airflow UI)
- Admin → Connections → `databricks_default`: Connection type **Databricks**, Host = workspace URL, Password = token.
- Admin → Variables: `cdd_job_id` = your Job ID; `cdd_sql_warehouse` = your SQL warehouse name.

## 5. Run it
Turn the DAG on and click **Trigger DAG**. Take screenshots of the Graph view (all tasks green) for `evidence/`.

## If something doesn't work
- If Free Edition doesn't allow tokens or API access, keep the scheduling in **Databricks Jobs** itself
  (add a schedule to the job) and keep this DAG in the repo as the design for a full workspace.
- `assert_true` failing means the data quality gate did its job: check the message in the task log.
