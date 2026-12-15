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

from pyspark.sql import functions as F, Window
spark.sql("USE workspace.cdd")
AS_OF = "2024-12-31"                       # review date for the exercise
REVIEW_MONTHS = {"High": 12, "Medium": 24, "Low": 36}   # assumed refresh cycle per risk rating
HIGH_RISK = ["Country A", "Country B", "Country C"]     # placeholders in the simulated data

cust = spark.table("silver_customers").filter(~F.col("is_duplicate"))
owners = spark.table("silver_beneficial_owners")
txn = spark.table("silver_transactions")

# COMMAND ----------

# MAGIC %md ## 1. Population analysis

# COMMAND ----------

months = F.when(F.col("risk_rating") == "High", REVIEW_MONTHS["High"]) \
          .when(F.col("risk_rating") == "Medium", REVIEW_MONTHS["Medium"]).otherwise(REVIEW_MONTHS["Low"])
pop = (cust.withColumn("review_due_date", F.add_months("last_review_date", months))
           .withColumn("review_overdue", F.col("review_due_date") < F.lit(AS_OF).cast("date")))
pop.write.mode("overwrite").option("overwriteSchema", True).saveAsTable("gold_population")
display(pop.groupBy("customer_type", "risk_rating").agg(
    F.count("*").alias("customers"),
    F.sum(F.col("review_overdue").cast("int")).alias("overdue")).orderBy("customer_type", "risk_rating"))

# COMMAND ----------

# MAGIC %md ## 2. Data quality analysis

# COMMAND ----------

all_cust = spark.table("silver_customers")
ind, com = all_cust.filter("customer_type = 'Individual'"), all_cust.filter("customer_type = 'Company'")
dq = spark.createDataFrame([
    ("Missing date of birth (individuals)", ind.filter("date_of_birth IS NULL").count(), ind.count()),
    ("Missing registration number (companies)", com.filter("company_reg_no IS NULL").count(), com.count()),
    ("Missing postcode", all_cust.filter("postcode IS NULL").count(), all_cust.count()),
    ("Duplicate customer records", all_cust.filter("is_duplicate").count(), all_cust.count()),
], ["check", "failing_records", "total_records"]).withColumn(
    "fail_rate", F.round(F.col("failing_records") / F.col("total_records"), 4))
dq.write.mode("overwrite").option("overwriteSchema", True).saveAsTable("gold_dq_summary")
display(dq)

# COMMAND ----------

# MAGIC %md ## 3. MDR analysis (minimum data requirements)
# MAGIC Individuals: name, date of birth, address, postcode. Companies: name, registration number, address, postcode, at least one beneficial owner.

# COMMAND ----------

owner_cnt = owners.groupBy("customer_id").agg(F.count("*").alias("owner_count"))
mdr = (cust.join(owner_cnt, "customer_id", "left").fillna({"owner_count": 0})
    .withColumn("gaps", F.array_compact(F.array(
        F.when(F.col("name").isNull(), F.lit("name")),
        F.when(F.col("address_line1").isNull(), F.lit("address")),
        F.when(F.col("postcode").isNull(), F.lit("postcode")),
        F.when((F.col("customer_type") == "Individual") & F.col("date_of_birth").isNull(), F.lit("date_of_birth")),
        F.when((F.col("customer_type") == "Company") & F.col("company_reg_no").isNull(), F.lit("company_reg_no")),
        F.when((F.col("customer_type") == "Company") & (F.col("owner_count") == 0), F.lit("beneficial_owner")))))
    .withColumn("mdr_gap_count", F.size("gaps"))
    .withColumn("mdr_gaps", F.concat_ws(", ", "gaps")).drop("gaps"))
mdr.select("customer_id", "customer_type", "owner_count", "mdr_gap_count", "mdr_gaps") \
   .write.mode("overwrite").option("overwriteSchema", True).saveAsTable("gold_mdr_gaps")
display(mdr.groupBy("customer_type").agg(F.count("*").alias("customers"),
        F.sum((F.col("mdr_gap_count") > 0).cast("int")).alias("with_mdr_gaps")))

# COMMAND ----------

# MAGIC %md ## 4. Transaction analysis
# MAGIC - **Structuring-like:** 4 or more incoming payments between £9,000 and £9,999.99 within 7 days
# MAGIC - **High-risk country:** any payment involving a high-risk counterparty country
# MAGIC - **Large vs normal:** a payment over £10,000 and over 5× the customer's average

# COMMAND ----------

t = txn.withColumn("day_num", F.datediff("txn_date", F.lit("1970-01-01")))
band = ((F.col("direction") == "IN") & (F.col("amount_gbp") >= 9000) & (F.col("amount_gbp") < 10000)).cast("int")
w7 = Window.partitionBy("customer_id").orderBy("day_num").rangeBetween(-6, 0)
wc = Window.partitionBy("customer_id")
t = (t.withColumn("band", band)
      .withColumn("band_7d", F.sum("band").over(w7))
      .withColumn("avg_amt", F.avg("amount_gbp").over(wc))
      .withColumn("flag_structuring", (F.col("band") == 1) & (F.col("band_7d") >= 4))
      .withColumn("flag_high_risk_country", F.col("counterparty_country").isin(HIGH_RISK))
      .withColumn("flag_large", (F.col("amount_gbp") > 10000) & (F.col("amount_gbp") > 5 * F.col("avg_amt"))))
txn_flags = t.groupBy("customer_id").agg(
    F.max(F.col("flag_structuring").cast("int")).alias("flag_structuring"),
    F.sum(F.col("flag_high_risk_country").cast("int")).alias("high_risk_country_txns"),
    F.sum(F.col("flag_large").cast("int")).alias("large_txns"),
    F.count("*").alias("txn_count"), F.sum("amount_gbp").alias("txn_value_gbp"))
txn_flags.write.mode("overwrite").option("overwriteSchema", True).saveAsTable("gold_txn_flags")
display(txn_flags.agg(F.sum("flag_structuring").alias("customers_structuring"),
                      F.sum((F.col("high_risk_country_txns") > 0).cast("int")).alias("customers_high_risk_country"),
                      F.sum((F.col("large_txns") > 0).cast("int")).alias("customers_large_txns")))

# COMMAND ----------

# MAGIC %md ## Gold: review priority per customer
# MAGIC Simple, explainable scoring so analysts can see *why* a customer is prioritised.

# COMMAND ----------

g = (spark.table("gold_population").select("customer_id", "customer_type", "name", "risk_rating", "last_review_date", "review_overdue")
     .join(spark.table("gold_mdr_gaps").select("customer_id", "mdr_gap_count", "mdr_gaps"), "customer_id")
     .join(spark.table("gold_txn_flags"), "customer_id", "left")
     .fillna({"flag_structuring": 0, "high_risk_country_txns": 0, "large_txns": 0, "txn_count": 0}))
score = (F.when(F.col("risk_rating") == "High", 3).when(F.col("risk_rating") == "Medium", 1).otherwise(0)
         + F.col("review_overdue").cast("int") * 2
         + F.least(F.col("mdr_gap_count"), F.lit(3))
         + F.col("flag_structuring") * 4
         + F.when(F.col("high_risk_country_txns") > 0, 2).otherwise(0)
         + F.when(F.col("large_txns") > 0, 1).otherwise(0))
g = (g.withColumn("priority_score", score)
      .withColumn("priority_tier", F.when(F.col("priority_score") >= 7, "1 - Urgent")
                                   .when(F.col("priority_score") >= 4, "2 - High")
                                   .when(F.col("priority_score") >= 2, "3 - Standard").otherwise("4 - Low")))
g.write.mode("overwrite").option("overwriteSchema", True).saveAsTable("gold_customer_review_priority")
display(g.groupBy("priority_tier").count().orderBy("priority_tier"))
