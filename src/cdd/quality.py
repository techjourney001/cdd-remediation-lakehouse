"""Data quality rules the silver tables must pass before the gold tables are built."""
from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

MAX_DUPLICATE_RATE = 0.05


@dataclass
class Check:
    rule: str
    failing: int
    allowed: int = 0

    @property
    def passed(self) -> bool:
        return self.failing <= self.allowed


def run_checks(customers: DataFrame, owners: DataFrame, transactions: DataFrame) -> list[Check]:
    ids = customers.select("customer_id").distinct()
    total = customers.count()
    known = {"customer_type": ["Individual", "Company"], "risk_rating": ["High", "Medium", "Low"]}

    def unknown_values(column: str) -> int:
        return customers.filter(~F.coalesce(F.col(column).isin(known[column]), F.lit(False))).count()

    return [
        Check("The customer table is empty", int(total == 0)),
        Check("Customer id missing or repeated", total - ids.dropna().count()),
        Check("Unknown customer type", unknown_values("customer_type")),
        Check("Unknown risk rating", unknown_values("risk_rating")),
        Check("Duplicate customers above 5%", customers.filter("is_duplicate").count(),
              allowed=int(total * MAX_DUPLICATE_RATE)),
        Check("Beneficial owner of an unknown customer", owners.join(ids, "customer_id", "left_anti").count()),
        Check("Transaction of an unknown customer", transactions.join(ids, "customer_id", "left_anti").count()),
        Check("Transaction amount missing or not above zero",
              transactions.filter(~F.coalesce(F.col("amount_gbp") > 0, F.lit(False))).count()),
        Check("Transaction date missing", transactions.filter("txn_date IS NULL").count()),
    ]
