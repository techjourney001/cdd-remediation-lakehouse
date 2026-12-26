# Databricks notebook source
# MAGIC %md
# MAGIC # CDD Remediation – 04 Governance (Unity Catalog)
# MAGIC Applies governance metadata after every pipeline run, so it is never lost when tables are overwritten:
# MAGIC - **Descriptions** on the schema, every table and the key columns
# MAGIC - **Tags**: `layer` (bronze / silver / gold) and `contains_pii` on tables, and `pii` on each personal-data column
# MAGIC - **A masked view** of the review queue that hides customer names from anyone outside the `cdd_analysts` group
# MAGIC
# MAGIC Every statement is idempotent: running it again gives the same result.

# COMMAND ----------

# The job passes these in (databricks.yml): dev writes to cdd_dev, prod to cdd
dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "cdd_dev")
CATALOG, SCHEMA = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
spark.sql(f"USE {CATALOG}.{SCHEMA}")

SCHEMA_COMMENT = "CDD remediation lakehouse: simulated banking customer data, bronze -> silver -> gold. Contains PII."

TABLES = {
    # table: (layer, contains_pii, description)
    "bronze_customers": ("bronze", True, "Raw customer extracts loaded as-is, plus the source file, extract date and load time."),
    "bronze_beneficial_owners": ("bronze", True, "Raw beneficial owners of company customers."),
    "bronze_transactions": ("bronze", False, "Raw transactions."),
    "silver_customers": ("silver", True,
                         "Cleaned customers: blanks to nulls, typed dates, standardised address and postcode, "
                         "duplicate flag (is_duplicate) with the kept record id."),
    "silver_customers_history": ("silver", True,
                                 "Every version of each customer (SCD type 2): valid_from, valid_to and is_current."),
    "silver_loaded_files": ("silver", False, "Files already loaded into the silver tables, with the time."),
    "silver_beneficial_owners": ("silver", True, "Beneficial owners with ownership_pct as an integer."),
    "silver_transactions": ("silver", False, "Transactions with typed dates and amounts in GBP."),
    "gold_population": ("gold", True,
                        "One row per unique customer with review due date and overdue flag "
                        "(12/24/36 months for High/Medium/Low risk)."),
    "gold_dq_summary": ("gold", False, "Data quality checks on the customer extract: check name, failing rows, rate."),
    "gold_mdr_gaps": ("gold", False, "Missing mandatory data (MDR) per customer: gap count and list of gaps."),
    "gold_txn_flags": ("gold", False,
                       "Transaction flags per customer: structuring (7-day window), high-risk countries, large payments."),
    "gold_customer_review_priority": ("gold", True,
                                      "Review queue: explainable priority score and tier (1 - Urgent to 4 - Low) "
                                      "per customer. Main output for analysts."),
    "gold_entity_links": ("gold", True,
                          "Links between customers: shared address or beneficial owner who is also a customer. "
                          "The evidence column holds an address key or a name."),
    "gold_network_summary": ("gold", False, "How connected each customer is: link count and link types."),
}

# Personal data columns and their pii tag value
PII_COLUMNS = {
    "bronze_customers": {"name": "name", "date_of_birth": "date_of_birth", "address_line1": "address",
                         "town": "address", "postcode": "address"},
    "bronze_beneficial_owners": {"owner_name": "name"},
    "silver_customers": {"name": "name", "date_of_birth": "date_of_birth", "address_line1": "address",
                         "town": "address", "postcode": "address", "address_std": "address",
                         "postcode_std": "address", "address_key": "address"},
    "silver_customers_history": {"name": "name", "date_of_birth": "date_of_birth", "address_line1": "address",
                                 "town": "address", "postcode": "address"},
    "silver_beneficial_owners": {"owner_name": "name"},
    "gold_population": {"name": "name", "date_of_birth": "date_of_birth", "address_line1": "address",
                        "town": "address", "postcode": "address", "address_std": "address",
                        "postcode_std": "address", "address_key": "address"},
    "gold_customer_review_priority": {"name": "name"},
    "gold_entity_links": {"evidence": "name_or_address"},
}

COLUMN_COMMENTS = {
    "silver_customers": {
        "customer_id": "Unique id of the customer record in the source extract.",
        "risk_rating": "Customer risk rating: High, Medium or Low.",
        "last_review_date": "Date of the last CDD review.",
        "is_duplicate": "True if this record duplicates an earlier record (same type, name, DOB/reg no and address).",
        "kept_customer_id": "The customer_id kept when duplicates are removed.",
    },
    "silver_customers_history": {
        "valid_from": "Date of the extract that brought this version.",
        "valid_to": "Date the next version starts; null for the current version.",
        "is_current": "True for the latest version of the customer.",
    },
    "gold_customer_review_priority": {
        "priority_score": "Sum of explainable points: risk rating, overdue review, MDR gaps, transaction flags.",
        "priority_tier": "1 - Urgent (score >= 7), 2 - High (>= 4), 3 - Standard (>= 2), 4 - Low.",
        "review_overdue": "True if the review due date is before the as-of date.",
        "mdr_gap_count": "Number of missing mandatory data items.",
        "flag_structuring": "1 if the customer made several just-below-threshold payments within 7 days.",
    },
}


def q(text):
    """Escape a string for a SQL literal."""
    return "'" + text.replace("'", "\\'") + "'"


existing = {r.tableName for r in spark.sql(f"SHOW TABLES IN {CATALOG}.{SCHEMA}").collect()}

# COMMAND ----------

# MAGIC %md ## Descriptions and tags

# COMMAND ----------

spark.sql(f"COMMENT ON SCHEMA {CATALOG}.{SCHEMA} IS {q(SCHEMA_COMMENT)}")

applied = {"table_comments": 0, "table_tags": 0, "column_comments": 0, "pii_tags": 0}
for table, (layer, has_pii, desc) in TABLES.items():
    if table not in existing:
        print(f"skipped (not found): {table}")
        continue
    spark.sql(f"COMMENT ON TABLE {table} IS {q(desc)}")
    applied["table_comments"] += 1
    spark.sql(f"ALTER TABLE {table} SET TAGS ('layer' = '{layer}', 'domain' = 'cdd', "
              f"'contains_pii' = '{str(has_pii).lower()}')")
    applied["table_tags"] += 1
    for col, comment in COLUMN_COMMENTS.get(table, {}).items():
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN {col} COMMENT {q(comment)}")
        applied["column_comments"] += 1
    for col, pii_type in PII_COLUMNS.get(table, {}).items():
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN {col} SET TAGS ('pii' = '{pii_type}')")
        applied["pii_tags"] += 1

print(applied)

# COMMAND ----------

# MAGIC %md ## Masked view for analysts
# MAGIC Members of the `cdd_analysts` group see customer names; everyone else sees `*** masked ***`.
# MAGIC The other columns are the same as the review queue.

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE VIEW gold_review_queue_masked
COMMENT 'Review queue with customer names masked unless the reader is in the cdd_analysts group.'
AS SELECT
  customer_id,
  customer_type,
  CASE WHEN is_account_group_member('cdd_analysts') THEN name ELSE '*** masked ***' END AS name,
  risk_rating, review_overdue, mdr_gap_count, mdr_gaps,
  flag_structuring, high_risk_country_txns, large_txns,
  priority_score, priority_tier
FROM gold_customer_review_priority
""")

# COMMAND ----------

# MAGIC %md ## Check: what is tagged as PII

# COMMAND ----------

display(spark.sql(f"""
SELECT table_name, column_name, tag_value AS pii_type
FROM {CATALOG}.information_schema.column_tags
WHERE schema_name = '{SCHEMA}' AND tag_name = 'pii'
ORDER BY table_name, column_name
"""))
