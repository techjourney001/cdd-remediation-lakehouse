# Databricks notebook source
# MAGIC %md
# MAGIC # CDD Remediation – 01 Ingest and clean (bronze → silver)
# MAGIC **Scenario:** CDD remediation for a UK bank (simulated data). This notebook loads the raw files (bronze),
# MAGIC then cleans and standardises them (silver): types, blanks, address standardisation and duplicate detection.
# MAGIC
# MAGIC **Before running:** run the first code cell, then upload `customers.csv`, `beneficial_owners.csv` and
# MAGIC `transactions.csv` into the volume it creates (Catalog → workspace → cdd → Volumes → raw → Upload).

# COMMAND ----------

from pyspark.sql import functions as F, Window

CATALOG, SCHEMA = "workspace", "cdd"
VOL = f"/Volumes/{CATALOG}/{SCHEMA}/raw"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.raw")
spark.sql(f"USE {CATALOG}.{SCHEMA}")
print(f"Upload the CSV files to {VOL}, then run the rest of the notebook.")

# COMMAND ----------

# MAGIC %md ## Bronze: load raw files as-is (all columns as text) + audit columns

# COMMAND ----------

for t in ["customers", "beneficial_owners", "transactions"]:
    (spark.read.option("header", True).csv(f"{VOL}/{t}.csv")
        .withColumn("_source_file", F.lit(f"{t}.csv"))
        .withColumn("_ingested_at", F.current_timestamp())
        .write.mode("overwrite").option("overwriteSchema", True).saveAsTable(f"bronze_{t}"))
    print(t, spark.table(f"bronze_{t}").count())

# COMMAND ----------

# MAGIC %md ## Silver: customers
# MAGIC - Blank strings → NULL, dates cast
# MAGIC - Address standardised (upper case, RD → ROAD, ST → STREET, single spaces) and an `address_key` for matching
# MAGIC - Duplicate customers detected (same type, name, date of birth / reg no and address) and linked to the record kept

# COMMAND ----------

def blank_to_null(c):
    return F.when(F.trim(F.col(c)) == "", None).otherwise(F.trim(F.col(c)))

c = spark.table("bronze_customers")
for col in ["date_of_birth", "company_reg_no", "postcode", "address_line1"]:
    c = c.withColumn(col, blank_to_null(col))

addr = F.upper(F.col("address_line1"))
addr = F.regexp_replace(addr, r"\bRD\b", "ROAD")
addr = F.regexp_replace(addr, r"\bST\b", "STREET")
addr = F.regexp_replace(addr, r"\s+", " ")

c = (c.withColumn("date_of_birth", F.to_date("date_of_birth"))
      .withColumn("last_review_date", F.to_date("last_review_date"))
      .withColumn("address_std", addr)
      .withColumn("postcode_std", F.upper(F.regexp_replace("postcode", r"\s+", "")))
      .withColumn("address_key", F.concat_ws("|", "address_std", F.coalesce("postcode_std", F.lit("")))))

dup_key = F.concat_ws("|", "customer_type", F.upper("name"),
                      F.coalesce(F.col("date_of_birth").cast("string"), F.lit("")),
                      F.coalesce("company_reg_no", F.lit("")), "address_key")
w = Window.partitionBy("dup_key").orderBy("customer_id")
c = (c.withColumn("dup_key", dup_key)
      .withColumn("kept_customer_id", F.first("customer_id").over(w))
      .withColumn("is_duplicate", F.col("customer_id") != F.col("kept_customer_id"))
      .drop("dup_key", "_source_file", "_ingested_at"))
c.write.mode("overwrite").option("overwriteSchema", True).saveAsTable("silver_customers")
display(c.groupBy("customer_type", "is_duplicate").count())

# COMMAND ----------

# MAGIC %md ## Silver: beneficial owners and transactions

# COMMAND ----------

(spark.table("bronze_beneficial_owners")
    .withColumn("ownership_pct", F.col("ownership_pct").cast("int"))
    .drop("_source_file", "_ingested_at")
    .write.mode("overwrite").option("overwriteSchema", True).saveAsTable("silver_beneficial_owners"))

(spark.table("bronze_transactions")
    .withColumn("txn_date", F.to_date("txn_date"))
    .withColumn("amount_gbp", F.col("amount_gbp").cast("decimal(18,2)"))
    .drop("_source_file", "_ingested_at")
    .write.mode("overwrite").option("overwriteSchema", True).saveAsTable("silver_transactions"))

for t in ["silver_customers", "silver_beneficial_owners", "silver_transactions"]:
    print(t, spark.table(t).count())
