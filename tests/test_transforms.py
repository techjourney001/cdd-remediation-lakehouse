"""
Tests of the Spark transformations the notebooks run (src/cdd/transforms.py).

Small hand-made tables check the edge cases, mostly against the reference rules in cdd.rules.
The last test runs the whole pipeline on the data in data/ and compares it with EXPECTED_RESULTS.md.
"""
import json
from datetime import date, timedelta
from itertools import product

import pytest
from conftest import ROOT
from pyspark.sql import functions as F
from validate_results import recorded

from cdd import rules, transforms

CUSTOMER_COLUMNS = ["customer_id", "customer_type", "name", "date_of_birth", "company_reg_no", "address_line1",
                    "town", "postcode", "risk_rating", "last_review_date"]
CUSTOMER = {"customer_type": "Individual", "name": "Ann Lee", "date_of_birth": "1980-01-02", "company_reg_no": None,
            "address_line1": "12 High St", "town": "Leeds", "postcode": "LS1 1AA", "risk_rating": "Low",
            "last_review_date": "2024-01-31"}


def table(spark, rows, schema):
    """A small DataFrame. Passed as JSON because Spark starts a slow Python process to read Python rows on Windows."""
    columns = [column.split()[0] for column in schema.split(", ")]
    text = json.dumps([dict(zip(columns, row, strict=True)) for row in rows], default=str)
    parsed = F.from_json(F.lit(text), f"array<struct<{schema}>>", {"mode": "FAILFAST"})
    return spark.range(1).select(F.inline(parsed))


def bronze_customers(spark, *changes):
    """One text row per dict of changes to CUSTOMER, numbered C1, C2, ..."""
    rows = [{**CUSTOMER, "customer_id": f"C{i}", **change} for i, change in enumerate(changes, 1)]
    return table(spark, [[row[c] for c in CUSTOMER_COLUMNS] for row in rows],
                 ", ".join(f"{c} string" for c in CUSTOMER_COLUMNS))


def silver_customers(spark, *changes):
    return transforms.clean_customers(bronze_customers(spark, *changes))


def owners_table(spark, *rows):
    return table(spark, rows, "customer_id string, owner_name string")


def transactions_table(spark, rows):
    return table(spark, rows, "customer_id string, txn_date date, amount_gbp decimal(18,2), "
                              "direction string, counterparty_country string")


def by_customer(df, *columns):
    """{customer_id: value} for one column, or {customer_id: (values)} for several."""
    rows = df.select("customer_id", *columns).collect()
    return {r[0]: r[1] if len(columns) == 1 else tuple(r[1:]) for r in rows}


# ---------- Bronze to silver ----------

def test_addresses_and_postcodes_match_the_rules(spark):
    addresses = ["12 High St", "5 station rd", "  7   Church   Lane ", "1 Stanley Road", "   ", None]
    postcodes = ["ec1a 1bb", " LS1  1AA ", "", None, "M1 1AE", "m11ae"]
    changes = [{"address_line1": a, "postcode": p} for a, p in zip(addresses, postcodes)]
    result = by_customer(silver_customers(spark, *changes), "address_std", "postcode_std")

    for i, change in enumerate(changes, 1):
        address, postcode = result[f"C{i}"]
        assert address == rules.standardise_address(change["address_line1"])
        assert (postcode or "") == rules.standardise_postcode(change["postcode"])


def test_blank_values_become_null_and_dates_are_typed(spark):
    row = silver_customers(spark, {"date_of_birth": " ", "company_reg_no": "", "postcode": "  "}).first()
    assert (row.date_of_birth, row.company_reg_no, row.postcode) == (None, None, None)
    assert row.last_review_date == date(2024, 1, 31)


def test_duplicates_are_linked_to_the_first_record(spark):
    result = by_customer(silver_customers(
        spark,
        {},
        {"name": "ANN LEE", "address_line1": "12  high street", "postcode": "ls11aa"},   # the same person
        {"date_of_birth": "1980-01-03"},                                                 # another date of birth
        {"address_line1": "14 High St"},                                                 # another address
        {"date_of_birth": None},                                                         # date of birth missing
    ), "is_duplicate", "kept_customer_id")
    assert result == {"C1": (False, "C1"), "C2": (True, "C1"), "C3": (False, "C3"),
                      "C4": (False, "C4"), "C5": (False, "C5")}


# ---------- Population ----------

def test_overdue_reviews_match_the_rules(spark):
    # Around each due date at 31 Dec 2024, plus month ends in leap and ordinary years
    reviews = [date(2024 - years, 12, 31) + timedelta(days=d) for years in (1, 2, 3) for d in (-1, 0, 1)]
    reviews += [date(2024, 2, 29), date(2023, 2, 28), date(2022, 1, 31)]
    cases = list(product(rules.REVIEW_MONTHS, reviews))
    silver = silver_customers(spark, *({"risk_rating": r, "last_review_date": d.isoformat()} for r, d in cases))
    result = by_customer(transforms.population(silver), "review_due_date", "review_overdue")

    for i, (rating, reviewed) in enumerate(cases, 1):
        assert result[f"C{i}"] == (rules.add_months(reviewed, rules.REVIEW_MONTHS[rating]),
                                   rules.review_overdue(reviewed, rating))


def test_missing_review_date_is_overdue_and_still_scored(spark):
    silver = silver_customers(spark, {"risk_rating": "High", "last_review_date": None},
                              {"risk_rating": "High", "last_review_date": " "})
    queue = transforms.review_priority(transforms.population(silver),
                                       transforms.mdr_gaps(silver, owners_table(spark)),
                                       transforms.transaction_flags(transactions_table(spark, [])))
    assert by_customer(queue, "review_overdue", "priority_score", "priority_tier") == {
        "C1": (True, 5, "2 - High"), "C2": (True, 5, "2 - High")}


# ---------- MDR ----------

def test_mdr_gaps_match_the_rules(spark):
    company = {"customer_type": "Company", "name": "Acme Ltd", "date_of_birth": None, "company_reg_no": "01234567"}
    changes = [
        {},
        {"date_of_birth": None, "postcode": None},
        {"name": None, "address_line1": " "},
        company,
        {**company, "company_reg_no": None},
        {**company, "company_reg_no": "", "postcode": "", "address_line1": None, "name": None},
    ]
    owners = owners_table(spark, ("C4", "Ann Lee"), ("C4", "Bob Ray"), ("C5", "Ann Lee"))
    result = by_customer(transforms.mdr_gaps(silver_customers(spark, *changes), owners),
                         "owner_count", "mdr_gap_count", "mdr_gaps")

    for i, change in enumerate(changes, 1):
        customer = {**CUSTOMER, **change}
        owner_count = {4: 2, 5: 1}.get(i, 0)
        expected = rules.mdr_gaps(rules.Customer(
            customer_type=customer["customer_type"], name=customer["name"],
            address_line1=(customer["address_line1"] or "").strip(), postcode=customer["postcode"],
            date_of_birth=customer["date_of_birth"], company_reg_no=customer["company_reg_no"],
            owner_count=owner_count))
        assert result[f"C{i}"] == (owner_count, len(expected), ", ".join(expected))


# ---------- Transactions ----------

START = date(2024, 3, 1)
STRUCTURING_CASES = {
    "four in seven days": [(0, 9500, "IN"), (2, 9500, "IN"), (4, 9500, "IN"), (6, 9500, "IN")],
    "four in eight days": [(0, 9500, "IN"), (2, 9500, "IN"), (4, 9500, "IN"), (7, 9500, "IN")],
    "four on one day": [(0, 9000, "IN")] * 4,
    "only three": [(0, 9500, "IN"), (1, 9500, "IN"), (2, 9500, "IN")],
    "band edges inside": [(0, 9000, "IN"), (1, 9999.99, "IN"), (2, 9000, "IN"), (3, 9999.99, "IN")],
    "band edges outside": [(0, 8999.99, "IN"), (1, 10000, "IN"), (2, 9500, "IN"), (3, 9500, "IN"), (4, 9500, "IN")],
    "outgoing": [(0, 9500, "OUT"), (1, 9500, "OUT"), (2, 9500, "OUT"), (3, 9500, "OUT")],
    "late window": [(0, 9500, "IN"), (30, 9500, "IN"), (31, 9500, "IN"), (33, 9500, "IN"), (36, 9500, "IN")],
}


def test_structuring_matches_the_rules(spark):
    rows = [(name, START + timedelta(days=d), amount, direction, "UK")
            for name, payments in STRUCTURING_CASES.items() for d, amount, direction in payments]
    result = by_customer(transforms.transaction_flags(transactions_table(spark, rows)), "flag_structuring")

    expected = {name: int(rules.is_structuring([(START + timedelta(days=d), a, way) for d, a, way in payments]))
                for name, payments in STRUCTURING_CASES.items()}
    assert result == expected
    assert {name for name, flag in expected.items() if flag} == {
        "four in seven days", "four on one day", "band edges inside", "late window"}


def test_large_and_high_risk_payments(spark):
    amounts = {"one large": [100] * 9 + [20000], "exactly five times": [5000] * 8 + [10000, 50000],
               "at the minimum": [100] * 9 + [10000], "all large": [20000, 21000]}
    rows = [(name, START, amount, "OUT", "UK") for name, values in amounts.items() for amount in values]
    rows += [("high risk", START, 50, "IN", country) for country in ("Country A", "Country C", "UK")]
    result = by_customer(transforms.transaction_flags(transactions_table(spark, rows)),
                         "large_txns", "high_risk_country_txns")

    assert result == {**{name: (rules.large_payment_count(values), 0) for name, values in amounts.items()},
                      "high risk": (0, 2)}
    assert result["one large"] == (1, 0)


# ---------- Review priority ----------

def test_every_combination_of_points_matches_the_rules(spark):
    cases = list(product(["High", "Medium", "Low"], [True, False], [0, 1, 3, 5], [0, 1], [0, 2], [0, 1]))
    ids = [f"C{i}" for i in range(len(cases))]
    pop = table(
        spark, [(i, "Individual", "Ann Lee", c[0], START, c[1]) for i, c in zip(ids, cases)],
        "customer_id string, customer_type string, name string, risk_rating string, last_review_date date, "
        "review_overdue boolean")
    gaps = table(spark, [(i, c[2], "") for i, c in zip(ids, cases)],
                 "customer_id string, mdr_gap_count int, mdr_gaps string")
    flags = table(spark, [(i, *c[3:], 1) for i, c in zip(ids, cases)],
                  "customer_id string, flag_structuring int, high_risk_country_txns int, large_txns int, txn_count int")
    result = by_customer(transforms.review_priority(pop, gaps, flags), "priority_score", "priority_tier")

    for i, case in zip(ids, cases):
        score = rules.priority_score(*case)
        assert result[i] == (score, rules.priority_tier(score)), case


def test_customers_without_transactions_stay_in_the_queue(spark):
    silver = silver_customers(spark, {"risk_rating": "High", "last_review_date": "2020-01-01"})
    no_flags = transforms.transaction_flags(transactions_table(spark, []))
    queue = transforms.review_priority(transforms.population(silver),
                                       transforms.mdr_gaps(silver, owners_table(spark)), no_flags)
    assert by_customer(queue, "txn_count", "priority_score", "priority_tier") == {"C1": (0, 5, "2 - High")}


# ---------- Entity links ----------

def test_entity_links_and_network(spark):
    silver = silver_customers(
        spark,
        {},
        {"name": "Bob Ray"},                                                       # same address as C1
        {"name": "Cy Fox", "address_line1": "9 Mill Lane"},
        {"customer_type": "Company", "name": "Acme Ltd", "address_line1": "1 Dock Road"},
    )
    links = transforms.entity_links(silver, owners_table(spark, ("C4", "ann lee"), ("C4", "Not A Customer")))
    assert sorted(tuple(r) for r in links.select("from_id", "to_id", "link_type").collect()) == [
        ("C1", "C2", "shared_address"), ("C4", "C1", "owner_is_customer")]
    assert by_customer(transforms.network_summary(links), "link_count") == {"C1": 2, "C2": 1, "C4": 1}


# ---------- The whole pipeline on the project's data ----------

@pytest.fixture(scope="module")
def pipeline(spark):
    def bronze(name):
        return spark.read.option("header", True).csv((ROOT / "data" / f"{name}.csv").as_posix())

    t = {"customers": transforms.clean_customers(bronze("customers")).cache()}
    owners = transforms.clean_beneficial_owners(bronze("beneficial_owners")).cache()
    unique = transforms.unique_customers(t["customers"])
    t["quality"] = transforms.data_quality(t["customers"])
    t["population"] = transforms.population(unique).cache()
    t["gaps"] = transforms.mdr_gaps(unique, owners).cache()
    t["flags"] = transforms.transaction_flags(transforms.clean_transactions(bronze("transactions"))).cache()
    t["queue"] = transforms.review_priority(t["population"], t["gaps"], t["flags"]).cache()
    t["links"] = transforms.entity_links(unique, owners)
    return t


def test_pipeline_gives_the_expected_results(pipeline):
    quality = {r["check"]: r.failing_records for r in pipeline["quality"].collect()}
    types = dict(pipeline["population"].groupBy("customer_type").count().collect())
    tiers = dict(pipeline["queue"].groupBy("priority_tier").count().collect())
    flags = pipeline["flags"]
    assert {
        "Customer records loaded": pipeline["customers"].count(),
        "Duplicate customer records": quality["Duplicate customer records"],
        "Missing date of birth": quality["Missing date of birth (individuals)"],
        "Missing registration number": quality["Missing registration number (companies)"],
        "Missing postcode": quality["Missing postcode"],
        "Unique individuals": types["Individual"],
        "Unique companies": types["Company"],
        "Reviews overdue": pipeline["population"].filter("review_overdue").count(),
        "Customers with an MDR gap": pipeline["gaps"].filter("mdr_gap_count > 0").count(),
        "Companies with no beneficial owner": pipeline["gaps"].filter("mdr_gaps LIKE '%beneficial_owner%'").count(),
        "Customers with structuring-like activity": flags.filter("flag_structuring = 1").count(),
        "Customers with high-risk country payments": flags.filter("high_risk_country_txns > 0").count(),
        "Customers with unusually large payments": flags.filter("large_txns > 0").count(),
        **{f"Tier {tier}": count for tier, count in tiers.items()},
    } == recorded()


def test_pipeline_gives_the_recorded_entity_links(pipeline):
    assert dict(pipeline["links"].groupBy("link_type").count().collect()) == {
        "owner_is_customer": 6257, "shared_address": 6}
