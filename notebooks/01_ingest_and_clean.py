# Databricks notebook source
# MAGIC %md
# MAGIC # CDD Remediation – 01 Ingest and clean (bronze → silver)
# MAGIC **Scenario:** CDD remediation for a UK bank (simulated data). This notebook loads the raw files (bronze),
# MAGIC then cleans and standardises them (silver): types, blanks, address standardisation and duplicate detection.
# MAGIC
# MAGIC **Before running:** run the first code cell, then upload `customers.csv`, `beneficial_owners.csv` and
# MAGIC `transactions.csv` into the volume it creates (Catalog → workspace → `cdd_dev` or `cdd` → Volumes → raw → Upload).
# MAGIC Dev and prod each have their own schema, volume and files.

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath("../src"))          # the tested code in src/cdd

from pyspark.sql import functions as F

from cdd import transforms

# The job passes these in (databricks.yml): dev writes to cdd_dev, prod to cdd
dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "cdd_dev")
CATALOG, SCHEMA = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")

VOL = f"/Volumes/{CATALOG}/{SCHEMA}/raw"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.raw")
spark.sql(f"USE {CATALOG}.{SCHEMA}")
print(f"Upload the CSV files to {VOL}, then run the rest of the notebook.")


def save(df, table):
    df.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(table)

# COMMAND ----------

# MAGIC %md ## Bronze: load raw files as-is (all columns as text) + audit columns

# COMMAND ----------

for t in ["customers", "beneficial_owners", "transactions"]:
    raw = spark.read.option("header", True).csv(f"{VOL}/{t}.csv")
    save(raw.withColumn("_source_file", F.lit(f"{t}.csv")).withColumn("_ingested_at", F.current_timestamp()),
         f"bronze_{t}")
    print(t, spark.table(f"bronze_{t}").count())

# COMMAND ----------

# MAGIC %md ## Silver: customers
# MAGIC - Blank strings → NULL, dates cast
# MAGIC - Address standardised (upper case, RD → ROAD, ST → STREET, single spaces) and an `address_key` for matching
# MAGIC - Duplicate customers detected (same type, name, date of birth / reg no and address) and linked to the record kept

# COMMAND ----------

save(transforms.clean_customers(spark.table("bronze_customers")), "silver_customers")
display(spark.table("silver_customers").groupBy("customer_type", "is_duplicate").count())

# COMMAND ----------

# MAGIC %md ## Silver: beneficial owners and transactions

# COMMAND ----------

save(transforms.clean_beneficial_owners(spark.table("bronze_beneficial_owners")), "silver_beneficial_owners")
save(transforms.clean_transactions(spark.table("bronze_transactions")), "silver_transactions")

for t in ["silver_customers", "silver_beneficial_owners", "silver_transactions"]:
    print(t, spark.table(t).count())
