"""
The pipeline's Spark transformations: each function takes DataFrames and returns a DataFrame.

The notebooks read the tables, call these functions and write the results, so the logic that runs in
Databricks is the same logic that tests/test_transforms.py checks on a local Spark session.
Thresholds come from cdd.rules, which holds the reference definition of each business rule.
"""
from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from cdd.rules import (
    AS_OF,
    HIGH_RISK_COUNTRIES,
    LARGE_MIN_GBP,
    LARGE_MULTIPLE,
    REVIEW_MONTHS,
    STRUCTURING_COUNT,
    STRUCTURING_MAX,
    STRUCTURING_MIN,
    STRUCTURING_WINDOW_DAYS,
)

CUSTOMER_COLUMNS = ["customer_id", "customer_type", "name", "date_of_birth", "company_reg_no", "address_line1", "town",
                    "postcode", "risk_rating", "last_review_date"]
AUDIT_COLUMNS = ("_source_file", "_extract_date", "_ingested_at", "_rescued_data")


# ---------- Bronze to silver ----------

def _blank_to_null(column: str) -> Column:
    return F.when(F.trim(F.col(column)) == "", None).otherwise(F.trim(F.col(column)))


def type_customers(bronze: DataFrame) -> DataFrame:
    """Blanks to nulls and typed dates."""
    c = bronze
    for column in ["date_of_birth", "last_review_date", "company_reg_no", "postcode", "address_line1"]:
        c = c.withColumn(column, _blank_to_null(column))
    return (c.withColumn("date_of_birth", F.to_date("date_of_birth"))
             .withColumn("last_review_date", F.to_date("last_review_date")))


def link_duplicates(customers: DataFrame) -> DataFrame:
    """Standardised address, and duplicates linked to the record kept."""
    address = F.upper(F.col("address_line1"))
    address = F.regexp_replace(address, r"\bRD\b", "ROAD")
    address = F.regexp_replace(address, r"\bST\b", "STREET")
    address = F.regexp_replace(address, r"\s+", " ")

    c = (customers.withColumn("address_std", address)
         .withColumn("postcode_std", F.upper(F.regexp_replace("postcode", r"\s+", "")))
         .withColumn("address_key", F.concat_ws("|", "address_std", F.coalesce("postcode_std", F.lit("")))))

    # Same type, name, date of birth / registration number and address = the same customer
    duplicate_key = F.concat_ws("|", "customer_type", F.upper("name"),
                                F.coalesce(F.col("date_of_birth").cast("string"), F.lit("")),
                                F.coalesce("company_reg_no", F.lit("")), "address_key")
    same_customer = Window.partitionBy("dup_key").orderBy("customer_id")
    return (c.withColumn("dup_key", duplicate_key)
             .withColumn("kept_customer_id", F.first("customer_id").over(same_customer))
             .withColumn("is_duplicate", F.col("customer_id") != F.col("kept_customer_id"))
             .drop("dup_key"))


def clean_beneficial_owners(bronze: DataFrame) -> DataFrame:
    """The owners in each company's latest extract.

    An extract lists all the owners of the companies it mentions. Owners cannot be merged by name, because a company
    can have two owners with the same name.
    """
    latest = Window.partitionBy("customer_id").orderBy(F.desc("_extract_date"))
    bronze = bronze.withColumn("_rank", F.rank().over(latest)).filter("_rank = 1").drop("_rank")
    return bronze.withColumn("ownership_pct", F.col("ownership_pct").cast("int")).drop(*AUDIT_COLUMNS)


def clean_transactions(bronze: DataFrame) -> DataFrame:
    return (bronze.withColumn("txn_date", F.to_date("txn_date"))
                  .withColumn("amount_gbp", F.col("amount_gbp").cast("decimal(18,2)"))
                  .drop(*AUDIT_COLUMNS))


# ---------- Silver to gold ----------

def unique_customers(customers: DataFrame) -> DataFrame:
    """The customers to analyse: duplicates removed."""
    return customers.filter(~F.col("is_duplicate"))


def population(unique: DataFrame) -> DataFrame:
    """Review due date from the risk rating, and whether it is overdue at the as-of date.

    No review date counts as overdue. Left null, it would make the priority score null and the tier "4 - Low".
    """
    months = (F.when(F.col("risk_rating") == "High", REVIEW_MONTHS["High"])
               .when(F.col("risk_rating") == "Medium", REVIEW_MONTHS["Medium"])
               .otherwise(REVIEW_MONTHS["Low"]))
    return (unique.withColumn("review_due_date", F.add_months("last_review_date", months))
                  .withColumn("review_overdue", F.coalesce(F.col("review_due_date") < F.lit(AS_OF), F.lit(True))))


def data_quality(customers: DataFrame) -> DataFrame:
    """Completeness and duplicate checks on every customer record, duplicates included."""
    individuals = customers.filter("customer_type = 'Individual'")
    companies = customers.filter("customer_type = 'Company'")
    checks = [
        ("Missing date of birth (individuals)", individuals.filter("date_of_birth IS NULL"), individuals),
        ("Missing registration number (companies)", companies.filter("company_reg_no IS NULL"), companies),
        ("Missing postcode", customers.filter("postcode IS NULL"), customers),
        ("Duplicate customer records", customers.filter("is_duplicate"), customers),
    ]
    rows = [(name, failing.count(), total.count()) for name, failing, total in checks]
    return (customers.sparkSession.createDataFrame(rows, ["check", "failing_records", "total_records"])
            .withColumn("fail_rate", F.round(F.col("failing_records") / F.col("total_records"), 4)))


def mdr_gaps(unique: DataFrame, owners: DataFrame) -> DataFrame:
    """Minimum data requirements each customer is missing."""
    is_individual, is_company = F.col("customer_type") == "Individual", F.col("customer_type") == "Company"
    owner_count = owners.groupBy("customer_id").agg(F.count("*").alias("owner_count"))
    return (unique.join(owner_count, "customer_id", "left").fillna({"owner_count": 0})
            .withColumn("gaps", F.array_compact(F.array(
                F.when(F.col("name").isNull(), F.lit("name")),
                F.when(F.col("address_line1").isNull(), F.lit("address")),
                F.when(F.col("postcode").isNull(), F.lit("postcode")),
                F.when(is_individual & F.col("date_of_birth").isNull(), F.lit("date_of_birth")),
                F.when(is_company & F.col("company_reg_no").isNull(), F.lit("company_reg_no")),
                F.when(is_company & (F.col("owner_count") == 0), F.lit("beneficial_owner")))))
            .withColumn("mdr_gap_count", F.size("gaps"))
            .withColumn("mdr_gaps", F.concat_ws(", ", "gaps"))
            .select("customer_id", "customer_type", "owner_count", "mdr_gap_count", "mdr_gaps"))


def transaction_flags(transactions: DataFrame) -> DataFrame:
    """Structuring-like activity, high-risk countries and unusually large payments, per customer."""
    in_band = ((F.col("direction") == "IN") & (F.col("amount_gbp") >= STRUCTURING_MIN)
               & (F.col("amount_gbp") < STRUCTURING_MAX)).cast("int")
    last_days = (Window.partitionBy("customer_id").orderBy("day_num")
                 .rangeBetween(-(STRUCTURING_WINDOW_DAYS - 1), 0))
    per_customer = Window.partitionBy("customer_id")
    t = (transactions
         .withColumn("day_num", F.datediff("txn_date", F.lit("1970-01-01")))
         .withColumn("band", in_band)
         .withColumn("band_in_window", F.sum("band").over(last_days))
         .withColumn("avg_amt", F.avg("amount_gbp").over(per_customer))
         .withColumn("structuring", (F.col("band") == 1) & (F.col("band_in_window") >= STRUCTURING_COUNT))
         .withColumn("high_risk_country", F.col("counterparty_country").isin(sorted(HIGH_RISK_COUNTRIES)))
         .withColumn("large", (F.col("amount_gbp") > LARGE_MIN_GBP)
                     & (F.col("amount_gbp") > LARGE_MULTIPLE * F.col("avg_amt"))))
    return t.groupBy("customer_id").agg(
        F.max(F.col("structuring").cast("int")).alias("flag_structuring"),
        F.sum(F.col("high_risk_country").cast("int")).alias("high_risk_country_txns"),
        F.sum(F.col("large").cast("int")).alias("large_txns"),
        F.count("*").alias("txn_count"),
        F.sum("amount_gbp").alias("txn_value_gbp"))


def review_priority(pop: DataFrame, gaps: DataFrame, flags: DataFrame) -> DataFrame:
    """One row per customer with an explainable score and a priority tier."""
    g = (pop.select("customer_id", "customer_type", "name", "risk_rating", "last_review_date", "review_overdue")
         .join(gaps.select("customer_id", "mdr_gap_count", "mdr_gaps"), "customer_id")
         .join(flags, "customer_id", "left")
         .fillna({"flag_structuring": 0, "high_risk_country_txns": 0, "large_txns": 0, "txn_count": 0}))
    score = (F.when(F.col("risk_rating") == "High", 3).when(F.col("risk_rating") == "Medium", 1).otherwise(0)
             + F.col("review_overdue").cast("int") * 2
             + F.least(F.col("mdr_gap_count"), F.lit(3))
             + F.col("flag_structuring") * 4
             + F.when(F.col("high_risk_country_txns") > 0, 2).otherwise(0)
             + F.when(F.col("large_txns") > 0, 1).otherwise(0))
    return (g.withColumn("priority_score", score)
             .withColumn("priority_tier", F.when(F.col("priority_score") >= 7, "1 - Urgent")
                                           .when(F.col("priority_score") >= 4, "2 - High")
                                           .when(F.col("priority_score") >= 2, "3 - Standard")
                                           .otherwise("4 - Low")))


# ---------- Entity links ----------

def entity_links(unique: DataFrame, owners: DataFrame) -> DataFrame:
    """Links between customers: a shared address, or a company owner who is also an individual customer."""
    columns = ["from_id", "to_id", "link_type", "evidence"]
    a = unique.select(F.col("customer_id").alias("from_id"), "address_key")
    b = unique.select(F.col("customer_id").alias("to_id"), "address_key")
    shared_address = (a.join(b, "address_key").filter("from_id < to_id")
                      .withColumn("link_type", F.lit("shared_address"))
                      .withColumnRenamed("address_key", "evidence"))

    individuals = (unique.filter("customer_type = 'Individual'")
                   .select(F.col("customer_id").alias("to_id"), F.upper("name").alias("evidence")))
    owner_names = owners.select(F.col("customer_id").alias("from_id"), F.upper("owner_name").alias("evidence"))
    owner_is_customer = (owner_names.join(individuals, "evidence")
                         .withColumn("link_type", F.lit("owner_is_customer")))
    return shared_address.select(columns).unionByName(owner_is_customer.select(columns))


def network_summary(links: DataFrame) -> DataFrame:
    """How connected each customer is."""
    ends = (links.select(F.col("from_id").alias("customer_id"), "link_type")
            .unionByName(links.select(F.col("to_id").alias("customer_id"), "link_type")))
    return (ends.groupBy("customer_id")
            .agg(F.count("*").alias("link_count"), F.collect_set("link_type").alias("link_types"))
            .withColumn("link_types", F.concat_ws(", ", "link_types")))
