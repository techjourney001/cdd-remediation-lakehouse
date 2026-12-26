# Databricks notebook source
# MAGIC %md
# MAGIC # CDD Remediation – 01b Quality gate (silver → gold)
# MAGIC Checks the silver tables before the gold tables are built. If a rule fails, the job stops here:
# MAGIC the gold tables keep the results of the last good run, and the job sends its failure email.

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath("../src"))          # the tested code in src/cdd

from cdd import quality

# The job passes these in (databricks.yml): dev writes to cdd_dev, prod to cdd
dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "cdd_dev")
CATALOG, SCHEMA = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
spark.sql(f"USE {CATALOG}.{SCHEMA}")

# COMMAND ----------

checks = quality.run_checks(spark.table("silver_customers"), spark.table("silver_beneficial_owners"),
                            spark.table("silver_transactions"))
for check in checks:
    print(f"{'ok  ' if check.passed else 'FAIL'}  {check.rule}: {check.failing} (allowed {check.allowed})")

failed = [check.rule for check in checks if not check.passed]
if failed:
    raise ValueError(f"Quality gate failed: {failed}. The gold tables were not updated.")
