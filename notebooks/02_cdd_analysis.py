# Databricks notebook source
# MAGIC %md
# MAGIC # CDD Remediation – 02 The four analyses (silver → gold)
# MAGIC 1. **Population analysis** – who is in scope (review overdue by risk rating)
# MAGIC 2. **Data quality analysis** – completeness and duplicates
# MAGIC 3. **MDR analysis** – minimum data requirements gaps per customer
# MAGIC 4. **Transaction analysis** – unusual activity flags
# MAGIC
# MAGIC Output: `gold_customer_review_priority`, one row per customer with a priority tier for the remediation team.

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
spark.sql(f"USE {CATALOG}.{SCHEMA}")


def save(df, table):
    df.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(table)


customers = spark.table("silver_customers")
unique = transforms.unique_customers(customers)

# COMMAND ----------

# MAGIC %md ## 1. Population analysis

# COMMAND ----------

save(transforms.population(unique), "gold_population")
display(spark.table("gold_population").groupBy("customer_type", "risk_rating").agg(
    F.count("*").alias("customers"),
    F.sum(F.col("review_overdue").cast("int")).alias("overdue")).orderBy("customer_type", "risk_rating"))

# COMMAND ----------

# MAGIC %md ## 2. Data quality analysis

# COMMAND ----------

save(transforms.data_quality(customers), "gold_dq_summary")
display(spark.table("gold_dq_summary"))

# COMMAND ----------

# MAGIC %md ## 3. MDR analysis (minimum data requirements)
# MAGIC Individuals: name, date of birth, address, postcode. Companies: name, registration number, address, postcode, at least one beneficial owner.

# COMMAND ----------

save(transforms.mdr_gaps(unique, spark.table("silver_beneficial_owners")), "gold_mdr_gaps")
display(spark.table("gold_mdr_gaps").groupBy("customer_type").agg(F.count("*").alias("customers"),
        F.sum((F.col("mdr_gap_count") > 0).cast("int")).alias("with_mdr_gaps")))

# COMMAND ----------

# MAGIC %md ## 4. Transaction analysis
# MAGIC - **Structuring-like:** 4 or more incoming payments between £9,000 and £9,999.99 within 7 days
# MAGIC - **High-risk country:** any payment involving a high-risk counterparty country
# MAGIC - **Large vs normal:** a payment over £10,000 and over 5× the customer's average

# COMMAND ----------

save(transforms.transaction_flags(spark.table("silver_transactions")), "gold_txn_flags")
display(spark.table("gold_txn_flags").agg(F.sum("flag_structuring").alias("customers_structuring"),
                      F.sum((F.col("high_risk_country_txns") > 0).cast("int")).alias("customers_high_risk_country"),
                      F.sum((F.col("large_txns") > 0).cast("int")).alias("customers_large_txns")))

# COMMAND ----------

# MAGIC %md ## Gold: review priority per customer
# MAGIC Simple, explainable scoring so analysts can see *why* a customer is prioritised.

# COMMAND ----------

save(transforms.review_priority(spark.table("gold_population"), spark.table("gold_mdr_gaps"),
                                spark.table("gold_txn_flags")), "gold_customer_review_priority")
display(spark.table("gold_customer_review_priority").groupBy("priority_tier").count().orderBy("priority_tier"))
