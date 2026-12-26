"""
Tests of incremental loading (src/cdd/incremental.py) and the quality gate (src/cdd/quality.py) on real Delta tables.

Spark's own file stream stands in for Auto Loader, which only runs in Databricks. Both read each file once
and keep that memory in a checkpoint.
"""
import shutil
from datetime import date

import pytest
from conftest import ROOT, table
from pyspark.sql import functions as F

from cdd import incremental, quality, transforms

FIRST, SECOND, THIRD = date(2024, 12, 31), date(2025, 1, 6), date(2025, 1, 13)


def customers(spark, extract_date, *rows):
    """Typed customers in one extract. rows: (customer_id, risk_rating) or (customer_id, risk_rating, postcode)."""
    values = [(r[0], "Individual", "Ann Lee", date(1980, 1, 2), None, "12 High St", "Leeds",
               r[2] if len(r) > 2 else "LS1 1AA", r[1], date(2024, 1, 31), extract_date) for r in rows]
    return table(
        spark, values, "customer_id string, customer_type string, name string, date_of_birth date, "
                       "company_reg_no string, address_line1 string, town string, postcode string, "
                       "risk_rating string, last_review_date date, _extract_date date")


def history(spark, *columns):
    rows = spark.table(incremental.HISTORY).select("customer_id", *columns, "valid_from", "valid_to", "is_current")
    return [tuple(r) for r in rows.orderBy("customer_id", "valid_from").collect()]


# ---------- Customer history ----------

def test_history_keeps_every_version(spark, schema):
    incremental.merge_customers(spark, customers(spark, FIRST, ("C1", "Low"), ("C2", "Low")))
    second = customers(spark, SECOND, ("C1", "High"), ("C2", "Low"), ("C3", "Medium"))   # changed, unchanged, new
    incremental.merge_customers(spark, second)
    expected = [("C1", "Low", FIRST, SECOND, False), ("C1", "High", SECOND, None, True),
                ("C2", "Low", FIRST, None, True),
                ("C3", "Medium", SECOND, None, True)]
    assert history(spark, "risk_rating") == expected

    incremental.merge_customers(spark, second)                                           # the same extract again
    assert history(spark, "risk_rating") == expected

    incremental.merge_customers(spark, customers(spark, FIRST, ("C1", "Medium")))        # an old extract, late
    assert history(spark, "risk_rating") == expected
    assert incremental.current_customers(spark).count() == 3


def test_several_extracts_in_one_run_and_values_that_become_null(spark, schema):
    incremental.merge_customers(spark, customers(spark, THIRD, ("C1", "High", None))
                                .unionByName(customers(spark, FIRST, ("C1", "Low")))
                                .unionByName(customers(spark, SECOND, ("C1", "High"))))
    assert history(spark, "risk_rating", "postcode") == [
        ("C1", "Low", "LS1 1AA", FIRST, SECOND, False),
        ("C1", "High", "LS1 1AA", SECOND, THIRD, False),
        ("C1", "High", None, THIRD, None, True)]


# ---------- Quality gate ----------

def test_quality_gate_reports_each_problem(spark):
    typed = (customers(spark, FIRST, *((f"C{i}", "Low", f"LS{i} 1AA") for i in range(1, 40)))
             .unionByName(customers(spark, FIRST, ("C40", "Severe"), ("C40", "Low"))))
    silver = transforms.link_duplicates(typed.drop("_extract_date"))
    owners = table(spark, [("C1", "Ann Lee"), ("C99", "Bob Ray")], "customer_id string, owner_name string")
    transactions = table(spark, [("C1", FIRST, 10.0), ("C1", None, 0.0), ("C98", FIRST, None)],
                         "customer_id string, txn_date date, amount_gbp double")
    result = {c.rule: (c.failing, c.passed) for c in quality.run_checks(silver, owners, transactions)}
    assert result == {
        "The customer table is empty": (0, True),
        "Customer id missing or repeated": (1, False),
        "Unknown customer type": (0, True),
        "Unknown risk rating": (1, False),
        "Duplicate customers above 5%": (2, True),              # both C40 records match C1; 2 of 41 is below 5%
        "Beneficial owner of an unknown customer": (1, False),
        "Transaction of an unknown customer": (1, False),
        "Transaction amount missing or not above zero": (2, False),
        "Transaction date missing": (1, False),
    }
    empty = quality.run_checks(silver.limit(0), owners.limit(0), transactions.limit(0))
    assert [c.rule for c in empty if not c.passed] == ["The customer table is empty"]


# ---------- Files to silver, with the project's two extracts ----------

def load(spark, folder, checkpoints, fail_before_marking=False):
    """The steps of notebook 01. Returns the number of new files."""
    for name in incremental.RAW_COLUMNS:
        incremental.ingest(spark, name, folder.as_posix(), checkpoints.as_posix(), source="csv")
    new_rows = {name: incremental.pending(spark, name) for name in incremental.RAW_COLUMNS}
    new_files = {name: incremental.file_names(rows) for name, rows in new_rows.items()}

    incremental.merge_customers(spark, transforms.type_customers(new_rows["customers"]))
    incremental.merge_transactions(spark, transforms.clean_transactions(new_rows["transactions"]))
    if not fail_before_marking:
        for name, files in new_files.items():
            incremental.mark_loaded(spark, name, files)
    return sum(len(files) for files in new_files.values())


def counts(spark):
    owners = transforms.clean_beneficial_owners(spark.table("bronze_beneficial_owners"))
    return {"bronze customers": spark.table("bronze_customers").count(),
            "current customers": incremental.current_customers(spark).count(),
            "customer versions": spark.table(incremental.HISTORY).count(),
            "owners": owners.count(),
            "transactions": spark.table("silver_transactions").count()}


def test_two_extracts_are_loaded_once(spark, schema, tmp_path):
    raw, checkpoints = tmp_path / "raw", tmp_path / "checkpoints"
    shutil.copytree(ROOT / "data", raw, ignore=shutil.ignore_patterns("updates"))
    first = {"bronze customers": 3065, "current customers": 3065, "customer versions": 3065,
             "owners": 1646, "transactions": 41750}
    assert load(spark, raw, checkpoints) == 3
    assert counts(spark) == first

    assert load(spark, raw, checkpoints) == 0                                  # no new files: nothing changes
    assert counts(spark) == first

    for file in (ROOT / "data" / "updates").iterdir():
        shutil.copy(file, raw)
    # 25 changed, 10 new and 15 unchanged customers; 5 new owners; 200 new and 50 repeated transactions
    second = {"bronze customers": 3115, "current customers": 3075, "customer versions": 3100,
              "owners": 1651, "transactions": 41950}
    assert load(spark, raw, checkpoints, fail_before_marking=True) == 3        # the run stops halfway...
    assert load(spark, raw, checkpoints) == 3                                  # ...and the next one repeats the merges
    assert counts(spark) == second

    shutil.rmtree(checkpoints)                                                 # full reload: same result
    assert load(spark, raw, checkpoints) == 6
    assert counts(spark) == second


def test_a_file_with_unexpected_columns_stops_the_load(spark, schema):
    spark.sql(f"CREATE TABLE {incremental.LOADED_FILES} (dataset STRING, source_file STRING, loaded_at TIMESTAMP)")
    rows = spark.range(1).select(F.lit("customers_2025-01-06.csv").alias("_source_file"),
                                 F.lit('{"email": "x"}').alias("_rescued_data"))
    rows.write.saveAsTable("bronze_customers")
    with pytest.raises(ValueError, match="customers_2025-01-06.csv"):
        incremental.pending(spark, "customers")
