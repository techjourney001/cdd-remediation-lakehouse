"""
CDD business rules as plain, unit-tested Python.

These are the reference definitions of the rules. transforms.py (Spark) and the dbt models
implement the same rules at scale; tests/test_transforms.py, the dbt parity test and
validation/validate_results.py check that the implementations agree.
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date

AS_OF = date(2024, 12, 31)
REVIEW_MONTHS = {"High": 12, "Medium": 24, "Low": 36}
HIGH_RISK_COUNTRIES = {"Country A", "Country B", "Country C"}   # placeholders in the simulated data

STRUCTURING_MIN, STRUCTURING_MAX = 9000, 10000                 # £9,000 to £9,999.99
STRUCTURING_COUNT, STRUCTURING_WINDOW_DAYS = 4, 7
LARGE_MIN_GBP, LARGE_MULTIPLE = 10000, 5


# ---------- Cleaning ----------

def standardise_address(line: str | None) -> str | None:
    """Upper-case, expand RD/ST and collapse spaces, so the same address matches across records."""
    if line is None or not line.strip():
        return None
    s = line.upper().strip()
    s = re.sub(r"\bRD\b", "ROAD", s)
    s = re.sub(r"\bST\b", "STREET", s)
    return re.sub(r"\s+", " ", s)


def standardise_postcode(pc: str | None) -> str:
    """Upper-case and remove spaces; empty string if missing."""
    return re.sub(r"\s+", "", pc).upper() if pc else ""


# ---------- Population ----------

def add_months(d: date, months: int) -> date:
    """Add calendar months, clamping to the last valid day (like Spark's add_months)."""
    y, m = divmod(d.month - 1 + months, 12)
    year, month = d.year + y, m + 1
    for day in (d.day, 30, 29, 28):
        try:
            return date(year, month, min(d.day, day))
        except ValueError:
            continue
    raise ValueError(d)


def review_overdue(last_review: date | None, risk_rating: str, as_of: date = AS_OF) -> bool:
    """A review is overdue if last review + the risk-based cycle is before the as-of date.

    A customer with no review date has no evidence of a review, so it counts as overdue.
    """
    if last_review is None:
        return True
    return add_months(last_review, REVIEW_MONTHS.get(risk_rating, 36)) < as_of


# ---------- MDR ----------

@dataclass
class Customer:
    customer_type: str                 # "Individual" or "Company"
    name: str | None = None
    address_line1: str | None = None
    postcode: str | None = None
    date_of_birth: date | None = None
    company_reg_no: str | None = None
    owner_count: int = 0


def mdr_gaps(c: Customer) -> list[str]:
    """Minimum data requirements the customer is missing."""
    gaps = []
    if not c.name:
        gaps.append("name")
    if not c.address_line1:
        gaps.append("address")
    if not c.postcode:
        gaps.append("postcode")
    if c.customer_type == "Individual" and c.date_of_birth is None:
        gaps.append("date_of_birth")
    if c.customer_type == "Company" and not c.company_reg_no:
        gaps.append("company_reg_no")
    if c.customer_type == "Company" and c.owner_count == 0:
        gaps.append("beneficial_owner")
    return gaps


# ---------- Transactions ----------

def is_structuring(txns: list[tuple[date, float, str]]) -> bool:
    """True if 4+ incoming payments of £9,000–£9,999.99 fall within any 7-day window.

    txns: list of (txn_date, amount_gbp, direction).
    """
    days = sorted(d.toordinal() for d, amt, direction in txns
                  if direction == "IN" and STRUCTURING_MIN <= amt < STRUCTURING_MAX)
    for i, d in enumerate(days):
        in_window = sum(1 for x in days[: i + 1] if d - (STRUCTURING_WINDOW_DAYS - 1) <= x <= d)
        if in_window >= STRUCTURING_COUNT:
            return True
    return False


def large_payment_count(amounts: list[float]) -> int:
    """Payments over £10,000 and over 5x the customer's average payment."""
    if not amounts:
        return 0
    avg = sum(amounts) / len(amounts)
    return sum(1 for a in amounts if a > LARGE_MIN_GBP and a > LARGE_MULTIPLE * avg)


# ---------- Priority ----------

def priority_score(risk_rating: str, overdue: bool, mdr_gap_count: int,
                   structuring: bool, high_risk_country_txns: int, large_txns: int) -> int:
    """Explainable additive score: every point has a reason."""
    return ({"High": 3, "Medium": 1}.get(risk_rating, 0)
            + (2 if overdue else 0)
            + min(mdr_gap_count, 3)
            + (4 if structuring else 0)
            + (2 if high_risk_country_txns > 0 else 0)
            + (1 if large_txns > 0 else 0))


def priority_tier(score: int) -> str:
    if score >= 7:
        return "1 - Urgent"
    if score >= 4:
        return "2 - High"
    if score >= 2:
        return "3 - Standard"
    return "4 - Low"
