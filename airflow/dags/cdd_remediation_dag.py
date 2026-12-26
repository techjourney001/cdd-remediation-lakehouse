"""
Airflow DAG: CDD remediation pipeline on Databricks.

Flow:
  run_cdd_job        -> triggers the Databricks Job "cdd_remediation" (notebooks 01 -> 01b -> 02 -> 03 -> 04)
  check_output_rows  -> data quality gate: the gold review queue must not be empty
  check_duplicates   -> data quality gate: duplicate rate must stay below a threshold

Configuration (see airflow/README.md):
  - Airflow connection "databricks_default": host = workspace URL, password = personal access token,
    extra = {"http_path": "<SQL warehouse HTTP path>"} (used by the two SQL checks)
  - Airflow variable: cdd_job_id (the Databricks Job ID)
"""
from datetime import datetime, timedelta

from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator
from airflow.providers.databricks.operators.databricks_sql import DatabricksSqlOperator

from airflow import DAG

default_args = {
    "owner": "di",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="cdd_remediation",
    description="CDD remediation: bronze -> silver -> gold on Databricks, then data quality checks",
    start_date=datetime(2026, 12, 1),
    schedule=None,                   # run on demand: the Databricks job has its own weekday schedule
    catchup=False,
    default_args=default_args,
    tags=["cdd", "databricks", "portfolio"],
) as dag:

    run_cdd_job = DatabricksRunNowOperator(
        task_id="run_cdd_job",
        databricks_conn_id="databricks_default",
        job_id="{{ var.value.cdd_job_id }}",
    )

    check_output_rows = DatabricksSqlOperator(
        task_id="check_output_rows",
        databricks_conn_id="databricks_default",
        sql="""
            SELECT assert_true(COUNT(*) > 0, 'Review queue is empty')
            FROM workspace.cdd.gold_customer_review_priority
        """,
    )

    check_duplicates = DatabricksSqlOperator(
        task_id="check_duplicates",
        databricks_conn_id="databricks_default",
        sql="""
            SELECT assert_true(AVG(CAST(is_duplicate AS INT)) < 0.05,
                               'Duplicate rate is 5% or more: investigate the source extract')
            FROM workspace.cdd.silver_customers
        """,
    )

    run_cdd_job >> [check_output_rows, check_duplicates]
