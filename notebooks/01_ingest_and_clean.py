# Databricks notebook source
# MAGIC %md
# MAGIC # CDD Remediation – 01 Ingest and clean (bronze → silver)
# MAGIC **Scenario:** CDD remediation for a UK bank (simulated data). This notebook loads the raw files (bronze),
# MAGIC then cleans and standardises them (silver): types, blanks, address standardisation and duplicate detection.
# MAGIC
# MAGIC Only new files are processed: Auto Loader remembers the files it has read, and the silver tables are updated with `MERGE`.
# MAGIC
# MAGIC **Before running:** run the first code cell, then upload `customers.csv`, `beneficial_owners.csv` and
# MAGIC `transactions.csv` into the volume it creates (Catalog → workspace → `cdd_dev` or `cdd` → Volumes → raw → Upload).
# MAGIC Dev and prod each have their own schema, volumes and files. Later extracts have their date in the name, such as
# MAGIC `customers_2025-01-06.csv`, and contain only new and changed records.

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath("../src"))          # the tested code in src/cdd

from cdd import incremental, transforms

# The job passes these in (databricks.yml): dev writes to cdd_dev, prod to cdd
dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "cdd_dev")
CATALOG, SCHEMA = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")

VOL = f"/Volumes/{CATALOG}/{SCHEMA}/raw"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.raw")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.checkpoints")
spark.sql(f"USE {CATALOG}.{SCHEMA}")
print(f"Upload the CSV files to {VOL}, then run the rest of the notebook.")


def save(df, table):
    df.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(table)

# COMMAND ----------

# MAGIC %md ## Bronze: append the new files (all columns as text) + audit columns
# MAGIC To reload everything from the raw files, delete the contents of the `checkpoints` volume and run again.

# COMMAND ----------

for name in incremental.RAW_COLUMNS:
    incremental.ingest(spark, name, VOL, f"/Volumes/{CATALOG}/{SCHEMA}/checkpoints")

new_rows = {name: incremental.pending(spark, name) for name in incremental.RAW_COLUMNS}
new_files = {name: incremental.file_names(rows) for name, rows in new_rows.items()}
print("New files:", new_files)

# COMMAND ----------

# MAGIC %md ## Silver: customers
# MAGIC - Blank strings → NULL, dates cast
# MAGIC - `silver_customers_history` keeps every version of a customer: `valid_from`, `valid_to`, `is_current` (SCD type 2)
# MAGIC - `silver_customers` is the current version, with the address standardised (upper case, RD → ROAD, ST → STREET, single spaces)
# MAGIC - Duplicate customers detected (same type, name, date of birth / reg no and address) and linked to the record kept

# COMMAND ----------

incremental.merge_customers(spark, transforms.type_customers(new_rows["customers"]))
incremental.mark_loaded(spark, "customers", new_files["customers"])

save(transforms.link_duplicates(incremental.current_customers(spark)), "silver_customers")
display(spark.table("silver_customers").groupBy("customer_type", "is_duplicate").count())

# COMMAND ----------

# MAGIC %md ## Silver: beneficial owners and transactions
# MAGIC - Owners: the list in each company's latest extract
# MAGIC - Transactions: inserted once per `transaction_id`, even if a file sends them again

# COMMAND ----------

save(transforms.clean_beneficial_owners(spark.table("bronze_beneficial_owners")), "silver_beneficial_owners")
incremental.mark_loaded(spark, "beneficial_owners", new_files["beneficial_owners"])

incremental.merge_transactions(spark, transforms.clean_transactions(new_rows["transactions"]))
incremental.mark_loaded(spark, "transactions", new_files["transactions"])

for t in ["silver_customers", "silver_customers_history", "silver_beneficial_owners", "silver_transactions"]:
    print(t, spark.table(t).count())
