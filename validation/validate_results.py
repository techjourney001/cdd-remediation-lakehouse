"""
Independent check of the pipeline results, in pandas.

Reads the raw CSV files, applies the business rules without using any project code, and compares the
figures with those recorded in EXPECTED_RESULTS.md. Exits with an error if any figure differs.

    python validation/validate_results.py
"""
import re
import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
AS_OF = pd.Timestamp("2024-12-31")


def load(name: str) -> pd.DataFrame:
    df = pd.read_csv(ROOT / "data" / f"{name}.csv", dtype=str, keep_default_na=False)
    return df.apply(lambda col: col.str.strip()).replace("", pd.NA)


def calculate() -> dict[str, int]:
    customers, owners, txns = load("customers"), load("beneficial_owners"), load("transactions")

    # Duplicates: same type, name, date of birth, registration number, address and postcode
    address = customers["address_line1"].str.upper()
    for short, full in {r"\bRD\b": "ROAD", r"\bST\b": "STREET", r"\s+": " "}.items():
        address = address.str.replace(short, full, regex=True)
    identity = customers.assign(name=customers["name"].str.upper(), address_line1=address,
                                postcode=customers["postcode"].str.replace(" ", "").str.upper())
    fields = ["customer_type", "name", "date_of_birth", "company_reg_no", "address_line1", "postcode"]
    order = customers["customer_id"].sort_values().index
    is_duplicate = identity.loc[order, fields].fillna("").duplicated().reindex(customers.index)

    individual, company = customers["customer_type"].eq("Individual"), customers["customer_type"].eq("Company")
    result = {
        "Customer records loaded": len(customers),
        "Duplicate customer records": is_duplicate.sum(),
        "Missing date of birth": (individual & customers["date_of_birth"].isna()).sum(),
        "Missing registration number": (company & customers["company_reg_no"].isna()).sum(),
        "Missing postcode": customers["postcode"].isna().sum(),
    }

    unique = customers[~is_duplicate].set_index("customer_id")
    individual, company = unique["customer_type"].eq("Individual"), unique["customer_type"].eq("Company")

    # Reviews: due 12, 24 or 36 months after the last review
    reviewed = pd.to_datetime(unique["last_review_date"])
    overdue = reviewed.isna()          # no review date counts as overdue
    for rating, months in {"High": 12, "Medium": 24, "Low": 36}.items():
        overdue |= unique["risk_rating"].eq(rating) & (reviewed + pd.DateOffset(months=months) < AS_OF)

    # Minimum data requirements
    no_owner = company & ~unique.index.isin(owners["customer_id"])
    gaps = (unique[["name", "address_line1", "postcode"]].isna().sum(axis=1)
            + (individual & unique["date_of_birth"].isna()).astype(int)
            + (company & unique["company_reg_no"].isna()).astype(int)
            + no_owner.astype(int))

    # Transactions
    txns["txn_date"], txns["amount"] = pd.to_datetime(txns["txn_date"]), txns["amount_gbp"].astype(float)
    band = txns[txns["direction"].eq("IN") & txns["amount"].ge(9000) & txns["amount"].lt(10000)]
    per_week = band.sort_values("txn_date").set_index("txn_date").groupby("customer_id")["amount"].rolling("7D").count()
    structuring = set(per_week[per_week >= 4].index.get_level_values("customer_id"))
    high_risk = set(txns.loc[txns["counterparty_country"].isin(["Country A", "Country B", "Country C"]), "customer_id"])
    average = txns.groupby("customer_id")["amount"].transform("mean")
    large = set(txns.loc[(txns["amount"] > 10000) & (txns["amount"] > 5 * average), "customer_id"])

    score = (unique["risk_rating"].map({"High": 3, "Medium": 1}).fillna(0) + 2 * overdue + gaps.clip(upper=3)
             + 4 * unique.index.isin(structuring) + 2 * unique.index.isin(high_risk) + 1 * unique.index.isin(large))

    return {name: int(value) for name, value in (result | {
        "Unique individuals": individual.sum(),
        "Unique companies": company.sum(),
        "Reviews overdue": overdue.sum(),
        "Customers with an MDR gap": (gaps > 0).sum(),
        "Companies with no beneficial owner": no_owner.sum(),
        "Customers with structuring-like activity": len(structuring),
        "Customers with high-risk country payments": len(high_risk),
        "Customers with unusually large payments": len(large),
        "Tier 1 - Urgent": (score >= 7).sum(),
        "Tier 2 - High": score.between(4, 6).sum(),
        "Tier 3 - Standard": score.between(2, 3).sum(),
        "Tier 4 - Low": (score < 2).sum(),
    }).items()}


def recorded() -> dict[str, int]:
    """Read the figures from the table in EXPECTED_RESULTS.md."""
    text = (ROOT / "EXPECTED_RESULTS.md").read_text(encoding="utf-8")
    rows = re.findall(r"^\| ([^|]+?) \| [^|]+ \| ([\d,]+) \|$", text, flags=re.MULTILINE)
    return {name: int(value.replace(",", "")) for name, value in rows}


def main() -> int:
    calculated, expected = calculate(), recorded()
    if calculated.keys() != expected.keys():
        print("The checks and EXPECTED_RESULTS.md do not list the same figures:", calculated.keys() ^ expected.keys())
        return 1
    for name, value in calculated.items():
        print(f"{'ok  ' if value == expected[name] else 'FAIL'}  {name:<44}{value:>7,}  (recorded {expected[name]:,})")
    return 0 if calculated == expected else 1


if __name__ == "__main__":
    sys.exit(main())
