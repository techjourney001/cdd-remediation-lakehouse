# Airflow orchestration

Databricks does the processing; Airflow triggers the Databricks job, waits for it, then runs two SQL data quality gates.

```
Airflow (Astro CLI, Docker)                      Databricks
┌──────────────────────────┐   REST API   ┌──────────────────────────────────┐
│ run_cdd_job ─────────────┼─────────────►│ Job "cdd_remediation"            │
│     │                    │              │  01 → 02 → 03 → 04_governance    │
│     ├─► check_output_rows│── SQL ──────►│ gold_customer_review_priority    │
│     └─► check_duplicates │── SQL ──────►│ silver_customers                 │
└──────────────────────────┘              └──────────────────────────────────┘
```

| Task | Operator | Purpose |
|---|---|---|
| `run_cdd_job` | `DatabricksRunNowOperator` | Runs the bundle-deployed job and waits for it to finish |
| `check_output_rows` | `DatabricksSqlOperator` | Fails if the review queue is empty |
| `check_duplicates` | `DatabricksSqlOperator` | Fails if the duplicate rate is 5% or more |

## Configuration

| Item | Value |
|---|---|
| Connection `databricks_default` | Type Databricks; host = workspace URL; password = access token; extra = `{"http_path": "/sql/1.0/warehouses/<warehouse-id>"}` |
| Variable `cdd_job_id` | ID of the `cdd_remediation` job |
| Provider | `apache-airflow-providers-databricks` (see `requirements.txt`) |
| Schedule | Weekdays at 06:00 (`0 6 * * 1-5`), `catchup=False`, 1 retry after 5 minutes |

The access token is stored only in the Airflow connection, never in the DAG or the repo.

## Design notes

- The SQL checks use `assert_true`, so a failed gate fails the task with a clear message in the task log.
- The warehouse comes from the connection's `http_path`, because `sql_endpoint_name` is not a templated field.
- Unpausing a scheduled DAG also creates a run for the latest schedule time; the Databricks job queues overlapping runs.
